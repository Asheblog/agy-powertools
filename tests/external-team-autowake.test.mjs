import test from 'node:test';
import assert from 'node:assert/strict';
import { spawn } from 'node:child_process';
import { mkdtempSync, readFileSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import {
  claimTeamTask,
  completeTeamTask,
  createTeam,
  failTeamTask,
  getTeam,
  MAX_AUTO_WAKES_PER_MEMBER,
  recordTeamMemberAutoWake,
  registerTeamMember,
  reopenTeamTasks,
  sendTeamMessage,
  updateTeamMemberStatus
} from '../lib/external-team.mjs';

function makeTempDir(prefix = 'agy-team-autowake-') {
  const dir = mkdtempSync(join(tmpdir(), prefix));
  return { dir, clean: () => rmSync(dir, { recursive: true, force: true }) };
}

function seedStoppedMember({ dataDir, teamId = 'team_atomic', memberName = 'beta', sessionId = 'ext_beta', runId = 'run_old' }) {
  createTeam({
    dataDir,
    teamId,
    title: 'Atomic wake',
    tasks: [
      { id: 't-failed', title: 'Failed verification' },
      { id: 't-other', title: 'Peer work', assignedTo: 'peer' }
    ]
  });
  assert.equal(registerTeamMember({
    dataDir, teamId, memberName, sessionId, runId, role: 'Verifier'
  }).ok, true);
  assert.equal(claimTeamTask({ dataDir, teamId, memberName, sessionId, taskId: 't-failed' }).ok, true);
  assert.equal(failTeamTask({ dataDir, teamId, memberName, sessionId, taskId: 't-failed', error: 'Verification failed' }).ok, true);
  // The sender observed this finished run in the mailbox snapshot.
  assert.equal(updateTeamMemberStatus({
    dataDir, teamId, memberName, sessionId, runId, status: 'completed'
  }).ok, true);
}

test('registerTeamMember autoWake atomically charges the budget, reopens failed work, and pins the new run', t => {
  const tmp = makeTempDir();
  t.after(tmp.clean);
  const dataDir = join(tmp.dir, 'data');
  seedStoppedMember({ dataDir });

  const woken = registerTeamMember({
    dataDir,
    teamId: 'team_atomic',
    memberName: 'beta',
    sessionId: 'ext_beta',
    runId: 'run_new',
    role: 'Verifier',
    autoWake: { previousRunId: 'run_old' }
  });
  assert.equal(woken.ok, true, woken.error);
  assert.equal(woken.autoWakeCount, 1);
  assert.deepEqual(woken.reopenedTaskIds, ['t-failed']);

  const { team } = getTeam({ dataDir, teamId: 'team_atomic' });
  const member = team.members.find(entry => entry.name === 'beta');
  assert.equal(member.status, 'running');
  assert.equal(member.autoWakeCount, 1);
  assert.equal(team.tasks.find(task => task.id === 't-failed').status, 'pending');
  assert.equal(team.tasks.find(task => task.id === 't-failed').owner, null);
  assert.equal(team.status, 'active');

  // The reopened task is immediately claimable by the woken run.
  assert.equal(claimTeamTask({
    dataDir, teamId: 'team_atomic', memberName: 'beta', sessionId: 'ext_beta', taskId: 't-failed'
  }).ok, true);
});

test('a second sender whose snapshot predates the winner is rejected without a budget charge', t => {
  const tmp = makeTempDir();
  t.after(tmp.clean);
  const dataDir = join(tmp.dir, 'data');
  seedStoppedMember({ dataDir });

  const winner = registerTeamMember({
    dataDir, teamId: 'team_atomic', memberName: 'beta', sessionId: 'ext_beta',
    runId: 'run_winner', autoWake: { previousRunId: 'run_old' }
  });
  assert.equal(winner.ok, true, winner.error);

  // The winner has now finished; a loser that still carries run_old must not wake again.
  assert.equal(updateTeamMemberStatus({
    dataDir, teamId: 'team_atomic', memberName: 'beta', sessionId: 'ext_beta',
    runId: 'run_winner', status: 'completed'
  }).ok, true);
  const loser = registerTeamMember({
    dataDir, teamId: 'team_atomic', memberName: 'beta', sessionId: 'ext_beta',
    runId: 'run_loser', autoWake: { previousRunId: 'run_old' }
  });
  assert.equal(loser.ok, false);
  assert.equal(loser.code, 'team-member-run-mismatch');
  assert.equal(loser.expectedRunId, 'run_old');
  assert.equal(loser.runId, 'run_winner');

  const { team } = getTeam({ dataDir, teamId: 'team_atomic' });
  assert.equal(team.members.find(entry => entry.name === 'beta').autoWakeCount, 1);
  assert.equal(team.members.find(entry => entry.name === 'beta').status, 'completed');
});

test('registerTeamMember autoWake rejects a running member, an aborted member, a foreign session, and an exhausted budget', t => {
  const tmp = makeTempDir();
  t.after(tmp.clean);
  const dataDir = join(tmp.dir, 'data');
  seedStoppedMember({ dataDir });

  // A live worker already reads its inbox; waking it would fork the run.
  assert.equal(registerTeamMember({
    dataDir, teamId: 'team_atomic', memberName: 'beta', sessionId: 'ext_beta', runId: 'run_live'
  }).ok, true);
  const busy = registerTeamMember({
    dataDir, teamId: 'team_atomic', memberName: 'beta', sessionId: 'ext_beta',
    runId: 'run_new', autoWake: { previousRunId: 'run_live' }
  });
  assert.equal(busy.code, 'team-member-busy');
  assert.equal(getTeam({ dataDir, teamId: 'team_atomic' }).team.members[0].autoWakeCount, 0);

  // A user abort is a deliberate stop and must never be resurrected.
  assert.equal(updateTeamMemberStatus({
    dataDir, teamId: 'team_atomic', memberName: 'beta', sessionId: 'ext_beta', runId: 'run_live', status: 'aborted'
  }).ok, true);
  const aborted = registerTeamMember({
    dataDir, teamId: 'team_atomic', memberName: 'beta', sessionId: 'ext_beta',
    runId: 'run_new', autoWake: { previousRunId: 'run_live' }
  });
  assert.equal(aborted.code, 'auto-wake-aborted');

  // A message addressed from a stale roster entry must not overwrite the member's session.
  assert.equal(updateTeamMemberStatus({
    dataDir, teamId: 'team_atomic', memberName: 'beta', sessionId: 'ext_beta', runId: 'run_live', status: 'completed'
  }).ok, true);
  const foreign = registerTeamMember({
    dataDir, teamId: 'team_atomic', memberName: 'beta', sessionId: 'ext_other',
    runId: 'run_new', autoWake: { previousRunId: 'run_live' }
  });
  assert.equal(foreign.code, 'team-member-run-mismatch');
  assert.equal(getTeam({ dataDir, teamId: 'team_atomic' }).team.members[0].sessionId, 'ext_beta');

  // Exhausting the cap is still reported before anything is mutated.
  assert.equal(registerTeamMember({
    dataDir, teamId: 'team_atomic', memberName: 'beta', sessionId: 'ext_beta',
    runId: 'run_cap', autoWake: { previousRunId: 'run_live' }
  }).ok, true);
  assert.equal(updateTeamMemberStatus({
    dataDir, teamId: 'team_atomic', memberName: 'beta', sessionId: 'ext_beta', runId: 'run_cap', status: 'completed'
  }).ok, true);
  let current = getTeam({ dataDir, teamId: 'team_atomic' }).team.members[0];
  for (let i = current.autoWakeCount; i < MAX_AUTO_WAKES_PER_MEMBER; i++) {
    const charged = recordTeamMemberAutoWake({
      dataDir, teamId: 'team_atomic', memberName: 'beta', sessionId: 'ext_beta'
    });
    assert.equal(charged.ok, true, charged.error);
  }
  current = getTeam({ dataDir, teamId: 'team_atomic' }).team.members[0];
  const exhausted = registerTeamMember({
    dataDir, teamId: 'team_atomic', memberName: 'beta', sessionId: 'ext_beta',
    runId: 'run_again', autoWake: { previousRunId: 'run_cap' }
  });
  assert.equal(exhausted.code, 'auto-wake-limit');
  assert.equal(exhausted.autoWakeCount, MAX_AUTO_WAKES_PER_MEMBER);

  assert.equal(registerTeamMember({
    dataDir, teamId: 'team_atomic', memberName: 'ghost', sessionId: 'ext_ghost',
    runId: 'run_ghost', autoWake: { previousRunId: '' }
  }).code, 'member-not-found');
});

test('autoWake honors includeInProgress only for genuinely interrupted runs', t => {
  const tmp = makeTempDir();
  t.after(tmp.clean);
  const dataDir = join(tmp.dir, 'data');
  createTeam({
    dataDir, teamId: 'team_interrupted', title: 'Interrupted',
    tasks: [{ id: 't-live', title: 'Interrupted work' }, { id: 't-peer', title: 'Peer' }]
  });
  assert.equal(registerTeamMember({
    dataDir, teamId: 'team_interrupted', memberName: 'beta', sessionId: 'ext_beta', runId: 'run_live', role: 'Worker'
  }).ok, true);
  assert.equal(claimTeamTask({
    dataDir, teamId: 'team_interrupted', memberName: 'beta', sessionId: 'ext_beta', taskId: 't-live'
  }).ok, true);
  // A crash leaves the claim live but the member stopped; recovery then sees it.
  assert.equal(updateTeamMemberStatus({
    dataDir, teamId: 'team_interrupted', memberName: 'beta', sessionId: 'ext_beta',
    runId: 'run_live', status: 'failed'
  }).ok, true);

  // A clean hand-off leaves the interrupted claim alone.
  const clean = registerTeamMember({
    dataDir, teamId: 'team_interrupted', memberName: 'beta', sessionId: 'ext_beta',
    runId: 'run_clean', autoWake: { previousRunId: 'run_live', includeInProgress: false }
  });
  assert.equal(clean.ok, true, clean.error);
  assert.deepEqual(clean.reopenedTaskIds, []);
  assert.equal(getTeam({ dataDir, teamId: 'team_interrupted' }).team.tasks.find(task => task.id === 't-live').status, 'in_progress');

  // A stale/failed run reuses crash recovery and reopens its in-progress claim.
  assert.equal(updateTeamMemberStatus({
    dataDir, teamId: 'team_interrupted', memberName: 'beta', sessionId: 'ext_beta',
    runId: 'run_clean', status: 'stale'
  }).ok, true);
  const interrupted = registerTeamMember({
    dataDir, teamId: 'team_interrupted', memberName: 'beta', sessionId: 'ext_beta',
    runId: 'run_recovered', autoWake: { previousRunId: 'run_clean', includeInProgress: true }
  });
  assert.equal(interrupted.ok, true, interrupted.error);
  assert.deepEqual(interrupted.reopenedTaskIds, ['t-live']);
  assert.equal(getTeam({ dataDir, teamId: 'team_interrupted' }).team.tasks.find(task => task.id === 't-live').status, 'pending');
});

test('recordTeamMemberAutoWake never rewrites the member session or charges a live worker', t => {
  const tmp = makeTempDir();
  t.after(tmp.clean);
  const dataDir = join(tmp.dir, 'data');
  seedStoppedMember({ dataDir });

  const foreign = recordTeamMemberAutoWake({
    dataDir, teamId: 'team_atomic', memberName: 'beta', sessionId: 'ext_other'
  });
  assert.equal(foreign.code, 'team-member-run-mismatch');
  assert.equal(getTeam({ dataDir, teamId: 'team_atomic' }).team.members.find(entry => entry.name === 'beta').sessionId, 'ext_beta');

  assert.equal(registerTeamMember({
    dataDir, teamId: 'team_atomic', memberName: 'beta', sessionId: 'ext_beta', runId: 'run_live'
  }).ok, true);
  const busy = recordTeamMemberAutoWake({
    dataDir, teamId: 'team_atomic', memberName: 'beta', sessionId: 'ext_beta'
  });
  assert.equal(busy.code, 'team-member-busy');
  assert.equal(getTeam({ dataDir, teamId: 'team_atomic' }).team.members.find(entry => entry.name === 'beta').autoWakeCount, 0);
});

test('two processes racing the same wake snapshot produce exactly one winner and one charge', async t => {
  const tmp = makeTempDir();
  t.after(tmp.clean);
  const dataDir = join(tmp.dir, 'data');
  seedStoppedMember({ dataDir });
  const moduleUrl = new URL('../lib/external-team.mjs', import.meta.url).href;
  const script = [
    'import { registerTeamMember } from ' + JSON.stringify(moduleUrl) + ';',
    'const [dataDir, runId] = process.argv.slice(1);',
    'const result = registerTeamMember({',
    '  dataDir, teamId: "team_atomic", memberName: "beta", sessionId: "ext_beta",',
    '  runId, autoWake: { previousRunId: "run_old" }',
    '});',
    'process.stdout.write(JSON.stringify(result));'
  ].join('\n');

  const runChild = runId => new Promise(resolvePromise => {
    const child = spawn(process.execPath, ['--input-type=module', '-e', script, dataDir, runId], { encoding: 'utf8' });
    let stdout = '';
    let stderr = '';
    child.stdout.on('data', chunk => { stdout += chunk; });
    child.stderr.on('data', chunk => { stderr += chunk; });
    child.on('close', code => {
      assert.equal(code, 0, stderr);
      resolvePromise(JSON.parse(stdout));
    });
  });

  const results = await Promise.all([runChild('run_first'), runChild('run_second')]);
  const winners = results.filter(result => result.ok === true);
  const losers = results.filter(result => result.ok === false);
  assert.equal(winners.length, 1, JSON.stringify(results));
  assert.equal(losers.length, 1, JSON.stringify(results));
  assert.equal(losers[0].code, 'team-member-run-mismatch');
  assert.equal(winners[0].autoWakeCount, 1);

  const { team } = getTeam({ dataDir, teamId: 'team_atomic' });
  const member = team.members.find(entry => entry.name === 'beta');
  assert.equal(member.autoWakeCount, 1);
  assert.equal(member.sessionId, 'ext_beta');
  const stored = JSON.parse(readFileSync(join(dataDir, 'external-team', 'teams', 'team_atomic.json'), 'utf8'));
  assert.equal(stored.members.find(entry => entry.name === 'beta').runId, winners[0].member.runId);
});

test('a crash-recovery reopen still uses the same ownership sweep after the extraction', t => {
  const tmp = makeTempDir();
  t.after(tmp.clean);
  const dataDir = join(tmp.dir, 'data');
  createTeam({
    dataDir, teamId: 'team_sweep', title: 'Sweep',
    tasks: [{ id: 'owned', title: 'Owned' }, { id: 'peer', title: 'Peer' }]
  });
  assert.equal(registerTeamMember({
    dataDir, teamId: 'team_sweep', memberName: 'alpha', sessionId: 'ext_alpha', runId: 'run_a'
  }).ok, true);
  assert.equal(registerTeamMember({
    dataDir, teamId: 'team_sweep', memberName: 'peer', sessionId: 'ext_peer', runId: 'run_p'
  }).ok, true);
  assert.equal(claimTeamTask({ dataDir, teamId: 'team_sweep', memberName: 'alpha', sessionId: 'ext_alpha', taskId: 'owned' }).ok, true);
  assert.equal(claimTeamTask({ dataDir, teamId: 'team_sweep', memberName: 'peer', sessionId: 'ext_peer', taskId: 'peer' }).ok, true);

  const partial = reopenTeamTasks({
    dataDir, teamId: 'team_sweep', ownedByMember: 'alpha', ownedBySessionId: 'ext_alpha',
    includeInProgress: true, allFailed: false
  });
  assert.equal(partial.ok, true, partial.error);
  assert.deepEqual(partial.reopenedTaskIds, ['owned']);
  assert.deepEqual(
    partial.team.tasks.map(task => [task.id, task.status]),
    [['owned', 'pending'], ['peer', 'in_progress']]
  );
  assert.equal(completeTeamTask({
    dataDir, teamId: 'team_sweep', memberName: 'peer', sessionId: 'ext_peer', taskId: 'peer', resultSummary: 'done'
  }).ok, true);
});

test('sendTeamMessage exposes the recipient runId the wake CAS needs, and a legacy member without one still wakes', t => {
  const tmp = makeTempDir();
  t.after(tmp.clean);
  const dataDir = join(tmp.dir, 'data');
  createTeam({ dataDir, teamId: 'team_legacy', title: 'Legacy', tasks: [{ id: 't1', title: 'Work' }] });
  assert.equal(registerTeamMember({
    dataDir, teamId: 'team_legacy', memberName: 'beta', sessionId: 'ext_beta', status: 'completed'
  }).ok, true);

  const sent = sendTeamMessage({
    dataDir, teamId: 'team_legacy', from: 'alpha', to: 'beta', body: 'Please look at t1 again.'
  });
  assert.equal(sent.ok, true, sent.error);
  assert.equal(sent.recipient.runId, undefined);

  // A member that never recorded a run is still wakeable: the CAS compares '' to ''.
  const woken = registerTeamMember({
    dataDir, teamId: 'team_legacy', memberName: 'beta', sessionId: 'ext_beta',
    runId: 'run_first', autoWake: { previousRunId: sent.recipient.runId || '' }
  });
  assert.equal(woken.ok, true, woken.error);
  assert.equal(woken.autoWakeCount, 1);

  assert.equal(updateTeamMemberStatus({
    dataDir, teamId: 'team_legacy', memberName: 'beta', sessionId: 'ext_beta', runId: 'run_first', status: 'completed'
  }).ok, true);
  const second = sendTeamMessage({
    dataDir, teamId: 'team_legacy', from: 'alpha', to: 'beta', body: 'One more concrete defect in t1.'
  });
  assert.equal(second.recipient.runId, 'run_first');
  const wokenAgain = registerTeamMember({
    dataDir, teamId: 'team_legacy', memberName: 'beta', sessionId: 'ext_beta',
    runId: 'run_second', autoWake: { previousRunId: second.recipient.runId }
  });
  assert.equal(wokenAgain.ok, true, wokenAgain.error);
  assert.equal(wokenAgain.autoWakeCount, 2);
});

test('a non-object autoWake is rejected before it is treated as the atomic path', t => {
  const tmp = makeTempDir();
  t.after(tmp.clean);
  const dataDir = join(tmp.dir, 'data');
  seedStoppedMember({ dataDir });

  // A boolean `true` would otherwise look like a wake with no previous run and
  // silently skip the CAS; both wrong shapes must fail loudly and leave the board
  // untouched.
  for (const autoWake of [true, 'yes', ['run_old']]) {
    const result = registerTeamMember({
      dataDir, teamId: 'team_atomic', memberName: 'beta', sessionId: 'ext_beta',
      runId: 'run_new', autoWake
    });
    assert.equal(result.ok, false);
    assert.equal(result.code, 'invalid-auto-wake');
  }
  const { team } = getTeam({ dataDir, teamId: 'team_atomic' });
  assert.equal(team.members.find(entry => entry.name === 'beta').autoWakeCount, 0);
  assert.equal(team.tasks.find(task => task.id === 't-failed').status, 'failed');
});
