import test from 'node:test';
import assert from 'node:assert/strict';
import { spawnSync } from 'node:child_process';
import { mkdirSync, mkdtempSync, readFileSync, rmSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import {
  annotateTaskReadiness,
  claimTeamTask,
  completeTeamTask,
  countUnreadMessages,
  createTeam,
  deleteTeam,
  failTeamTask,
  getTeam,
  listTeams,
  MAX_AUTO_WAKES_PER_MEMBER,
  MAX_MESSAGE_BODY_CHARS,
  MAX_MESSAGES_PER_MEMBER,
  MAX_TEAM_MESSAGES,
  MAX_TEAM_TASKS,
  normalizeSafeMemberName,
  normalizeSafeTaskId,
  normalizeSafeTeamId,
  readTeamInbox,
  recordTeamMemberAutoWake,
  registerTeamMember,
  reopenTeamTasks,
  sendTeamMessage,
  summarizeTeam,
  teamFilePath,
  teamLockPath,
  updateTeamMemberStatus,
  waitForTeamUpdate
} from '../lib/external-team.mjs';
import {
  createExternalAgentService,
  getTeamToolDefinitions,
  getWorkspaceToolDefinitions,
  reconcileDeadRunningWorkers
} from '../lib/external-agent.mjs';
import { createWorkerQuestion, getWorkerCommsState } from '../lib/external-steering.mjs';

function makeTempDir(prefix = 'agy-team-') {
  const dir = mkdtempSync(join(tmpdir(), prefix));
  return { dir, clean: () => rmSync(dir, { recursive: true, force: true }) };
}

function makeClock(start = 1_700_000_000_000) {
  let value = start;
  return {
    now: () => { value += 10; return value; },
    peek: () => value
  };
}

function makeProviderStore() {
  const provider = { id: 'prov_team', name: 'Team API', protocol: 'openai', baseUrl: 'https://api.example.invalid/v1', apiKey: 'sk-team', models: ['gpt-team'] };
  return {
    list: () => [provider],
    get: id => (id === provider.id ? provider : null),
    resolveModel: ref => {
      const [id, model] = String(ref).split('::');
      if (id !== provider.id) return { ok: false, code: 'provider-not-found', error: 'Not found' };
      return { ok: true, provider: { id, name: provider.name, protocol: 'openai' }, protocol: 'openai', baseUrl: provider.baseUrl, apiKey: provider.apiKey, model };
    },
    resolveModelAsync: async ref => makeProviderStore().resolveModel(ref)
  };
}

test('safe id normalization rejects path traversal and unsafe characters', () => {
  assert.equal(normalizeSafeTeamId('team_abc-123'), 'team_abc-123');
  assert.equal(normalizeSafeTeamId('  sp ace  '), '');
  assert.equal(normalizeSafeTeamId('../escape'), '');
  assert.equal(normalizeSafeTeamId('..'), '');
  assert.equal(normalizeSafeTeamId('a/b'), '');
  assert.equal(normalizeSafeTeamId('a\\b'), '');
  assert.equal(normalizeSafeTeamId('.hidden'), '');
  assert.equal(normalizeSafeTeamId('-leading'), '');
  assert.equal(normalizeSafeTeamId('a'.repeat(65)), '');
  assert.equal(normalizeSafeTeamId('a'.repeat(64)), 'a'.repeat(64));
  assert.equal(normalizeSafeTeamId(42), '');
  assert.equal(normalizeSafeTeamId('NuL'), '');
  assert.equal(normalizeSafeTaskId('t1'), 't1');
  assert.equal(normalizeSafeTaskId('../t1'), '');
  assert.equal(normalizeSafeMemberName('alpha'), 'alpha');
  assert.equal(normalizeSafeMemberName('alpha worker'), '');
  assert.equal(normalizeSafeMemberName('C:\\Windows'), '');
});

test('contended board lock leaves the existing task and lock unchanged', t => {
  const { dir: dataDir, clean } = makeTempDir();
  t.after(clean);
  const teamId = 'contended';
  createTeam({ dataDir, teamId, title: 'Board', tasks: [{ id: 'first', title: 'First' }] });
  const lockPath = teamLockPath(dataDir, teamId);
  writeFileSync(lockPath, 'another writer', { flag: 'wx' });
  assert.equal(claimTeamTask({ dataDir, teamId, memberName: 'member' }).code, 'team-lock-busy');
  assert.equal(getTeam({ dataDir, teamId }).team.tasks[0].status, 'pending');
  assert.equal(readFileSync(lockPath, 'utf8'), 'another writer');
});

test('a failed dependency blocks the whole downstream chain', t => {
  const { dir: dataDir, clean } = makeTempDir();
  t.after(clean);
  const teamId = 'chain';
  createTeam({ dataDir, teamId, title: 'Board', tasks: [
    { id: 'first', title: 'First' },
    { id: 'second', title: 'Second', blockedBy: ['first'] },
    { id: 'third', title: 'Third', blockedBy: ['second'] }
  ] });
  const memberName = 'member';
  claimTeamTask({ dataDir, teamId, memberName, taskId: 'first' });
  const failed = failTeamTask({ dataDir, teamId, memberName, taskId: 'first', error: 'Blocked' });
  assert.equal(failed.teamStatus, 'failed');
  assert.equal(getTeam({ dataDir, teamId }).team.tasks[2].blockedByFailed, true);
});

test('an explicit claim respects assignment just like automatic selection', t => {
  const { dir: dataDir, clean } = makeTempDir();
  t.after(clean);
  const teamId = 'assignment';
  createTeam({ dataDir, teamId, title: 'Board', tasks: [{ id: 'first', title: 'First', assignedTo: 'peer' }] });
  assert.equal(claimTeamTask({ dataDir, teamId, memberName: 'member', taskId: 'first' }).code, 'task-assigned-to-peer');
  assert.equal(claimTeamTask({ dataDir, teamId, memberName: 'peer', taskId: 'first' }).ok, true);
});

test('a finished host process cannot leave a claimed task in progress', async t => {
  const { dir: dataDir, clean } = makeTempDir();
  t.after(clean);
  const teamId = 'exited';
  createTeam({ dataDir, teamId, title: 'Board', tasks: [{ id: 'first', title: 'First' }] });
  const script = [
    'import { registerTeamMember, claimTeamTask } from ' + JSON.stringify(new URL('../lib/external-team.mjs', import.meta.url).href),
    'const options = { dataDir: process.argv[1], teamId: "exited", memberName: "runner", sessionId: "ext_runner" };',
    'if (!registerTeamMember({ ...options, runId: "run_original" }).ok || !claimTeamTask(options).ok) process.exitCode = 1;'
  ].join('\n');
  const child = spawnSync(process.execPath, ['--input-type=module', '-e', script, dataDir], { encoding: 'utf8' });
  assert.equal(child.status, 0, child.stderr);
  const result = await waitForTeamUpdate({ dataDir, teamId, memberName: 'peer', waitMs: 500 });
  assert.equal(result.reason, 'terminal');
  assert.equal(result.teamStatus, 'failed');
  assert.equal(getTeam({ dataDir, teamId }).team.tasks[0].status, 'failed');
});

test('DAG validation rejects duplicate ids, unknown dependencies, and cycles', () => {
  const tmp = makeTempDir();
  try {
    const dataDir = join(tmp.dir, 'data');
    const clock = makeClock();

    const duplicate = createTeam({
      dataDir,
      title: 'Dup',
      tasks: [{ id: 'a', title: 'A' }, { id: 'a', title: 'A again' }],
      now: clock.now
    });
    assert.equal(duplicate.ok, false);
    assert.equal(duplicate.code, 'duplicate-task-id');

    const unknown = createTeam({
      dataDir,
      title: 'Unknown',
      tasks: [{ id: 'a', title: 'A', blockedBy: ['ghost'] }],
      now: clock.now
    });
    assert.equal(unknown.ok, false);
    assert.equal(unknown.code, 'unknown-dependency');

    const cyclic = createTeam({
      dataDir,
      title: 'Cycle',
      tasks: [
        { id: 'a', title: 'A', blockedBy: ['c'] },
        { id: 'b', title: 'B', blockedBy: ['a'] },
        { id: 'c', title: 'C', blockedBy: ['b'] }
      ],
      now: clock.now
    });
    assert.equal(cyclic.ok, false);
    assert.equal(cyclic.code, 'cyclic-dependency');

    const selfCycle = createTeam({
      dataDir,
      title: 'Self',
      tasks: [{ id: 'a', title: 'A', blockedBy: ['a'] }],
      now: clock.now
    });
    assert.equal(selfCycle.ok, false);
    assert.equal(selfCycle.code, 'cyclic-dependency');

    const tooMany = createTeam({
      dataDir,
      title: 'Huge',
      tasks: Array.from({ length: MAX_TEAM_TASKS + 1 }, (_, i) => ({ id: `t${i}`, title: `T${i}` })),
      now: clock.now
    });
    assert.equal(tooMany.ok, false);
    assert.equal(tooMany.code, 'too-many-tasks');

    const missingTitle = createTeam({ dataDir, title: '   ', tasks: [{ id: 'a', title: 'A' }], now: clock.now });
    assert.equal(missingTitle.ok, false);
    assert.equal(missingTitle.code, 'title-required');

    const noTasks = createTeam({ dataDir, title: 'Empty', tasks: [], now: clock.now });
    assert.equal(noTasks.ok, false);
    assert.equal(noTasks.code, 'tasks-required');

    // Nothing was written for any rejected team.
    assert.deepEqual(listTeams({ dataDir }).teams, []);
  } finally {
    tmp.clean();
  }
});

test('team records persist with the exact UI contract shape and compact summaries', () => {
  const tmp = makeTempDir();
  try {
    const dataDir = join(tmp.dir, 'data');
    const clock = makeClock();
    const created = createTeam({
      dataDir,
      teamId: 'team_shape1',
      title: '  Shape team  ',
      goal: 'Ship the feature',
      conversationId: 'conv-shape',
      cwd: '/workspace/app',
      tasks: [
        { id: 't1', title: 'First', description: 'Do the first thing', writeScopes: ['lib/a.mjs', 'lib/a.mjs'] },
        { id: 't2', title: 'Second', blockedBy: ['t1'], assignedTo: 'beta' }
      ],
      limits: { maxMessagesPerMember: 5, maxMessageChars: 120 },
      now: clock.now
    });
    assert.equal(created.ok, true, created.error);
    assert.equal(created.teamId, 'team_shape1');
    assert.equal(created.team.title, 'Shape team');
    assert.equal(created.team.version, 1);
    assert.equal(created.team.status, 'active');
    assert.deepEqual(created.team.limits, { maxMessagesPerMember: 5, maxMessageChars: 120 });
    assert.equal(created.team.nextMessageSeq, 1);

    const task = created.team.tasks[0];
    assert.deepEqual(Object.keys(task).sort(), [
      'assignedTo', 'blockedBy', 'completedAt', 'createdAt', 'description', 'error', 'id',
      'owner', 'ownerSessionId', 'resultSummary', 'startedAt', 'status', 'title', 'updatedAt',
      'version', 'writeScopes'
    ]);
    assert.equal(task.status, 'pending');
    assert.equal(task.owner, null);
    assert.equal(task.ownerSessionId, null);
    assert.equal(task.version, 0);
    assert.equal(task.startedAt, null);
    assert.equal(task.completedAt, null);
    assert.deepEqual(task.writeScopes, ['lib/a.mjs']);

    // Stored JSON keeps the same wire shape (pretty:false single line).
    const raw = readFileSync(teamFilePath(dataDir, 'team_shape1'), 'utf8');
    assert.equal(raw.includes('\n'), true);
    assert.equal(raw.trim().split('\n').length, 1);
    assert.equal(raw.includes('  '), false);
    const parsed = JSON.parse(raw);
    assert.equal(parsed.version, 1);
    assert.equal(parsed.teamId, 'team_shape1');
    assert.deepEqual(Object.keys(parsed).sort(), [
      'conversationId', 'createdAt', 'cwd', 'goal', 'limits', 'members', 'messages',
      'nextMessageSeq', 'status', 'tasks', 'teamId', 'title', 'updatedAt', 'version'
    ]);

    const annotated = annotateTaskReadiness(created.team.tasks);
    assert.deepEqual(annotated.map(t => [t.id, t.ready, t.blockedByFailed]), [['t1', true, false], ['t2', false, false]]);

    const summary = summarizeTeam(created.team);
    assert.deepEqual(summary, {
      totalTasks: 2,
      pending: 2,
      ready: 1,
      blocked: 1,
      inProgress: 0,
      completed: 0,
      failed: 0,
      memberCount: 0,
      runningMembers: 0,
      messageCount: 0,
      unreadCount: 0
    });

    // getTeam returns annotated tasks.
    const fetched = getTeam({ dataDir, teamId: 'team_shape1' });
    assert.equal(fetched.ok, true);
    assert.equal(fetched.team.tasks[0].ready, true);
    assert.equal(fetched.team.tasks[1].blockedByFailed, false);
    assert.equal(getTeam({ dataDir, teamId: 'missing' }).code, 'team-not-found');
    assert.equal(getTeam({ dataDir, teamId: '../escape' }).code, 'invalid-team-id');

    // Duplicate creation is refused.
    const dup = createTeam({ dataDir, teamId: 'team_shape1', title: 'Again', tasks: [{ id: 'a', title: 'A' }], now: clock.now });
    assert.equal(dup.code, 'team-exists');
  } finally {
    tmp.clean();
  }
});

test('claimTeamTask is atomic CAS: unique winners, version conflicts, and writeScopes preservation', () => {
  const tmp = makeTempDir();
  try {
    const dataDir = join(tmp.dir, 'data');
    const clock = makeClock();
    const created = createTeam({
      dataDir,
      teamId: 'team_claim1',
      title: 'Claims',
      tasks: [
        { id: 't1', title: 'A', writeScopes: ['lib/a.mjs'] },
        { id: 't2', title: 'B', writeScopes: ['lib/b.mjs'] },
        { id: 't3', title: 'C', blockedBy: ['t1'] }
      ],
      now: clock.now
    });
    assert.equal(created.ok, true, created.error);

    assert.equal(claimTeamTask({ dataDir, teamId: 'team_claim1', memberName: 'alpha', sessionId: 'ext_alpha', taskId: 't3', now: clock.now }).code, 'task-not-ready');
    assert.equal(claimTeamTask({ dataDir, teamId: 'team_claim1', memberName: 'alpha', sessionId: 'ext_alpha', taskId: 'nope', now: clock.now }).code, 'task-not-found');
    assert.equal(
      claimTeamTask({ dataDir, teamId: 'team_claim1', memberName: 'alpha', sessionId: 'ext_alpha', taskId: 't1', expectedVersion: 7, now: clock.now }).code,
      'version-conflict'
    );

    const first = claimTeamTask({ dataDir, teamId: 'team_claim1', memberName: 'alpha', sessionId: 'ext_alpha', now: clock.now });
    assert.equal(first.ok, true, first.error);
    assert.equal(first.task.id, 't1');
    assert.equal(first.task.status, 'in_progress');
    assert.equal(first.task.owner, 'alpha');
    assert.equal(first.task.ownerSessionId, 'ext_alpha');
    assert.equal(first.task.version, 1);
    assert.deepEqual(first.task.writeScopes, ['lib/a.mjs']);

    // A second claimer can never take the same task.
    const stolen = claimTeamTask({ dataDir, teamId: 'team_claim1', memberName: 'beta', sessionId: 'ext_beta', taskId: 't1', now: clock.now });
    assert.equal(stolen.ok, false);
    assert.equal(stolen.code, 'task-already-claimed');

    const second = claimTeamTask({ dataDir, teamId: 'team_claim1', memberName: 'beta', sessionId: 'ext_beta', now: clock.now });
    assert.equal(second.ok, true, second.error);
    assert.equal(second.task.id, 't2');
    assert.deepEqual(second.task.writeScopes, ['lib/b.mjs']);

    const exhausted = claimTeamTask({ dataDir, teamId: 'team_claim1', memberName: 'gamma', sessionId: 'ext_gamma', now: clock.now });
    assert.equal(exhausted.ok, false);
    assert.equal(exhausted.code, 'no-ready-tasks');

    // Concurrent claims of one explicit task produce exactly one winner.
    const raceTeam = createTeam({
      dataDir,
      teamId: 'team_race1',
      title: 'Race',
      tasks: [{ id: 'only', title: 'Only' }],
      now: clock.now
    });
    assert.equal(raceTeam.ok, true, raceTeam.error);
    const racers = ['r1', 'r2', 'r3', 'r4'].map(name => claimTeamTask({
      dataDir, teamId: 'team_race1', memberName: name, sessionId: `ext_${name}`, taskId: 'only', now: clock.now
    }));
    assert.equal(racers.filter(result => result.ok).length, 1);
    assert.equal(racers.filter(result => result.code === 'task-already-claimed').length, 3);
    assert.equal(getTeam({ dataDir, teamId: 'team_race1' }).team.tasks[0].ownerSessionId.startsWith('ext_r'), true);
  } finally {
    tmp.clean();
  }
});

test('completed tasks unlock blockedBy dependents and drive team status to completed', () => {
  const tmp = makeTempDir();
  try {
    const dataDir = join(tmp.dir, 'data');
    const clock = makeClock();
    const created = createTeam({
      dataDir,
      teamId: 'team_unlock',
      title: 'Chain',
      tasks: [
        { id: 't1', title: 'One' },
        { id: 't2', title: 'Two', blockedBy: ['t1'], assignedTo: 'beta' },
        { id: 't3', title: 'Three', blockedBy: ['t2'] }
      ],
      now: clock.now
    });
    assert.equal(created.ok, true, created.error);

    assert.equal(completeTeamTask({ dataDir, teamId: 'team_unlock', taskId: 't1', memberName: 'alpha', sessionId: 'ext_alpha', now: clock.now }).code, 'task-not-owned');
    assert.equal(completeTeamTask({ dataDir, teamId: 'team_unlock', taskId: 'ghost', memberName: 'alpha', sessionId: 'ext_alpha', now: clock.now }).code, 'task-not-found');

    const claimed = claimTeamTask({ dataDir, teamId: 'team_unlock', memberName: 'alpha', sessionId: 'ext_alpha', taskId: 't1', now: clock.now });
    assert.equal(claimed.ok, true, claimed.error);

    const done = completeTeamTask({
      dataDir,
      teamId: 'team_unlock',
      taskId: 't1',
      memberName: 'alpha',
      sessionId: 'ext_alpha',
      resultSummary: 'Edited lib/a.mjs and ran node --test (pass)',
      now: clock.now
    });
    assert.equal(done.ok, true, done.error);
    assert.equal(done.task.status, 'completed');
    assert.equal(done.task.resultSummary, 'Edited lib/a.mjs and ran node --test (pass)');
    assert.deepEqual(done.unlockedTaskIds, ['t2']);
    assert.equal(done.teamStatus, 'active');
    assert.deepEqual(done.summary, {
      totalTasks: 3,
      pending: 2,
      ready: 1,
      blocked: 1,
      inProgress: 0,
      completed: 1,
      failed: 0,
      memberCount: 1,
      runningMembers: 1,
      messageCount: 0,
      unreadCount: 0
    });

    // Repeating the completion is idempotent.
    const repeat = completeTeamTask({ dataDir, teamId: 'team_unlock', taskId: 't1', memberName: 'alpha', sessionId: 'ext_alpha', now: clock.now });
    assert.equal(repeat.ok, true);
    assert.equal(repeat.alreadyCompleted, true);
    assert.deepEqual(repeat.unlockedTaskIds, []);

    // Owner mismatch by session also rejects.
    assert.equal(claimTeamTask({ dataDir, teamId: 'team_unlock', memberName: 'beta', sessionId: 'ext_beta', taskId: 't2', now: clock.now }).ok, true);
    assert.equal(
      completeTeamTask({ dataDir, teamId: 'team_unlock', taskId: 't2', memberName: 'gamma', sessionId: 'ext_gamma', now: clock.now }).code,
      'task-not-owned'
    );

    assert.equal(completeTeamTask({ dataDir, teamId: 'team_unlock', taskId: 't2', memberName: 'beta', sessionId: 'ext_beta', now: clock.now }).unlockedTaskIds.join(','), 't3');
    assert.equal(claimTeamTask({ dataDir, teamId: 'team_unlock', memberName: 'gamma', sessionId: 'ext_gamma', now: clock.now }).task.id, 't3');
    const final = completeTeamTask({ dataDir, teamId: 'team_unlock', taskId: 't3', memberName: 'gamma', sessionId: 'ext_gamma', now: clock.now });
    assert.equal(final.teamStatus, 'completed');
    assert.equal(getTeam({ dataDir, teamId: 'team_unlock' }).team.status, 'completed');
  } finally {
    tmp.clean();
  }
});

test('failTeamTask marks dependents blockedByFailed and stops the team from waiting', async () => {
  const tmp = makeTempDir();
  try {
    const dataDir = join(tmp.dir, 'data');
    const clock = makeClock();
    createTeam({
      dataDir,
      teamId: 'team_fail',
      title: 'Failure',
      tasks: [
        { id: 't1', title: 'One' },
        { id: 't2', title: 'Two', blockedBy: ['t1'] }
      ],
      now: clock.now
    });
    assert.equal(claimTeamTask({ dataDir, teamId: 'team_fail', memberName: 'alpha', sessionId: 'ext_alpha', now: clock.now }).ok, true);
    const failed = failTeamTask({
      dataDir,
      teamId: 'team_fail',
      taskId: 't1',
      memberName: 'alpha',
      sessionId: 'ext_alpha',
      error: 'Compile error in lib/a.mjs',
      now: clock.now
    });
    assert.equal(failed.ok, true, failed.error);
    assert.equal(failed.task.status, 'failed');
    assert.equal(failed.task.error, 'Compile error in lib/a.mjs');
    assert.deepEqual(failed.deadlockedTaskIds, ['t2']);
    assert.equal(failed.teamStatus, 'failed');

    const team = getTeam({ dataDir, teamId: 'team_fail' }).team;
    assert.equal(team.tasks[1].blockedByFailed, true);
    assert.equal(team.tasks[1].ready, false);
    assert.equal(team.status, 'failed');

    const waiter = await waitForTeamUpdate({
      dataDir, teamId: 'team_fail', memberName: 'beta', waitMs: 5_000, pollMs: 40, now: clock.now
    });
    assert.equal(waiter.ok, true);
    assert.equal(waiter.reason, 'terminal');
    assert.deepEqual(waiter.readyTaskIds, []);
  } finally {
    tmp.clean();
  }
});

test('point-to-point mailbox delivers, marks unread, and rejects broadcast, self-send, and limits', () => {
  const tmp = makeTempDir();
  try {
    const dataDir = join(tmp.dir, 'data');
    const clock = makeClock();
    createTeam({
      dataDir,
      teamId: 'team_mail',
      title: 'Mail',
      tasks: [{ id: 't1', title: 'One' }, { id: 't2', title: 'Two' }],
      limits: { maxMessagesPerMember: 2, maxMessageChars: 80 },
      now: clock.now
    });

    for (const target of ['*', 'all', 'everyone', 'broadcast', 'team', 'ALL']) {
      const rejected = sendTeamMessage({
        dataDir, teamId: 'team_mail', from: 'alpha', to: target, body: 'hello', now: clock.now
      });
      assert.equal(rejected.ok, false);
      assert.equal(rejected.code, 'broadcast-not-allowed', `broadcast target ${target} must be rejected`);
    }

    const self = sendTeamMessage({ dataDir, teamId: 'team_mail', from: 'alpha', to: 'alpha', body: 'hi', now: clock.now });
    assert.equal(self.code, 'self-send-not-allowed');
    assert.equal(sendTeamMessage({ dataDir, teamId: 'team_mail', from: 'alpha', to: 'beta', body: '   ', now: clock.now }).code, 'message-body-required');
    assert.equal(sendTeamMessage({ dataDir, teamId: 'team_mail', from: 'bad name', to: 'beta', body: 'x', now: clock.now }).code, 'invalid-member-name');
    assert.equal(
      sendTeamMessage({ dataDir, teamId: 'team_mail', from: 'alpha', to: 'beta', body: 'x'.repeat(81), now: clock.now }).code,
      'message-too-long'
    );

    const delivered = sendTeamMessage({
      dataDir, teamId: 'team_mail', from: 'alpha', to: 'beta', taskId: 't1', body: 't1 interface ready in lib/a.mjs', now: clock.now
    });
    assert.equal(delivered.ok, true, delivered.error);
    assert.equal(delivered.message.from, 'alpha');
    assert.equal(delivered.message.to, 'beta');
    assert.equal(delivered.message.taskId, 't1');
    assert.equal(delivered.message.readAt, null);
    assert.match(delivered.message.id, /^msg_\d+$/);
    assert.equal(delivered.unreadCount, 1);

    // The recipient sees it exactly once when unreadOnly markRead is used.
    const firstRead = readTeamInbox({ dataDir, teamId: 'team_mail', memberName: 'beta', now: clock.now });
    assert.equal(firstRead.ok, true);
    assert.equal(firstRead.messages.length, 1);
    assert.equal(firstRead.messages[0].body, 't1 interface ready in lib/a.mjs');
    assert.equal(typeof firstRead.messages[0].readAt, 'number');
    assert.equal(firstRead.unreadCount, 0);

    const secondRead = readTeamInbox({ dataDir, teamId: 'team_mail', memberName: 'beta', now: clock.now });
    assert.equal(secondRead.messages.length, 0);
    assert.equal(secondRead.unreadCount, 0);

    // markRead: false peeks without consuming.
    sendTeamMessage({ dataDir, teamId: 'team_mail', from: 'alpha', to: 'beta', body: 'second note', now: clock.now });
    const peek = readTeamInbox({ dataDir, teamId: 'team_mail', memberName: 'beta', markRead: false, now: clock.now });
    assert.equal(peek.messages.length, 1);
    assert.equal(peek.unreadCount, 1);

    // Messages for someone else never leak into another member's inbox.
    const gammaInbox = readTeamInbox({ dataDir, teamId: 'team_mail', memberName: 'gamma', now: clock.now });
    assert.deepEqual(gammaInbox.messages, []);

    // alpha already sent two messages (limit 2), so the third is refused.
    const limited = sendTeamMessage({ dataDir, teamId: 'team_mail', from: 'alpha', to: 'gamma', body: 'third', now: clock.now });
    assert.equal(limited.ok, false);
    assert.equal(limited.code, 'member-message-limit');

    // A different sender still has its own budget.
    const fresh = sendTeamMessage({ dataDir, teamId: 'team_mail', from: 'beta', to: 'alpha', body: 'ack', now: clock.now });
    assert.equal(fresh.ok, true, fresh.error);

    const team = getTeam({ dataDir, teamId: 'team_mail' }).team;
    assert.equal(countUnreadMessages(team, 'beta'), 1);
    assert.equal(team.members.find(m => m.name === 'alpha').sentCount, 2);
    assert.equal(team.messages.length, 3);
    assert.ok(team.messages.length <= MAX_TEAM_MESSAGES);
    // Custom tighter overrides stay clamped to the documented ceilings.
    assert.deepEqual(team.limits, { maxMessagesPerMember: 2, maxMessageChars: 80 });
    assert.ok(MAX_MESSAGE_BODY_CHARS >= team.limits.maxMessageChars);
    assert.ok(MAX_MESSAGES_PER_MEMBER >= team.limits.maxMessagesPerMember);
  } finally {
    tmp.clean();
  }
});

test('sendTeamMessage reports the recipient record and recordTeamMemberAutoWake caps the budget', t => {
  const { dir: dataDir, clean } = makeTempDir('agy-team-autowake-');
  t.after(clean);
  const teamId = 'team_autowake';
  const clock = makeClock();
  createTeam({ dataDir, teamId, title: 'Auto wake', tasks: [{ id: 't1', title: 'One' }], now: clock.now });

  // An unknown recipient is a plain null: nothing to wake.
  const unknown = sendTeamMessage({ dataDir, teamId, from: 'alpha', to: 'ghost', body: 'note', now: clock.now });
  assert.equal(unknown.ok, true, unknown.error);
  assert.equal(unknown.recipient, null);

  // A registered recipient travels back with the message so the host can resume it.
  registerTeamMember({
    dataDir, teamId, memberName: 'beta', sessionId: 'ext_beta', role: 'Verifier', status: 'completed', now: clock.now
  });
  const sent = sendTeamMessage({ dataDir, teamId, from: 'alpha', to: 'beta', body: 'Bug found', now: clock.now });
  assert.equal(sent.ok, true, sent.error);
  assert.deepEqual(sent.recipient, {
    name: 'beta', sessionId: 'ext_beta', status: 'completed', role: 'Verifier', autoWakeCount: 0
  });

  // The wake budget is charged atomically and caps at MAX_AUTO_WAKES_PER_MEMBER.
  assert.equal(MAX_AUTO_WAKES_PER_MEMBER, 4);
  for (let i = 1; i <= MAX_AUTO_WAKES_PER_MEMBER; i++) {
    const charged = recordTeamMemberAutoWake({ dataDir, teamId, memberName: 'beta', sessionId: 'ext_beta', now: clock.now });
    assert.equal(charged.ok, true, charged.error);
    assert.equal(charged.autoWakeCount, i);
    assert.equal(charged.maxAutoWakes, MAX_AUTO_WAKES_PER_MEMBER);
  }
  const capped = recordTeamMemberAutoWake({ dataDir, teamId, memberName: 'beta', sessionId: 'ext_beta', now: clock.now });
  assert.equal(capped.ok, false);
  assert.equal(capped.code, 'auto-wake-limit');
  assert.equal(capped.autoWakeCount, MAX_AUTO_WAKES_PER_MEMBER);
  assert.equal(capped.maxAutoWakes, MAX_AUTO_WAKES_PER_MEMBER);

  // The counter survives a re-registration, a status update, and a team read.
  registerTeamMember({ dataDir, teamId, memberName: 'beta', sessionId: 'ext_beta', status: 'running', now: clock.now });
  updateTeamMemberStatus({ dataDir, teamId, memberName: 'beta', sessionId: 'ext_beta', status: 'idle', now: clock.now });
  assert.equal(getTeam({ dataDir, teamId }).team.members.find(m => m.name === 'beta').autoWakeCount, MAX_AUTO_WAKES_PER_MEMBER);
  assert.equal(listTeams({ dataDir }).teams[0].members.find(m => m.name === 'beta').autoWakeCount, MAX_AUTO_WAKES_PER_MEMBER);
  const afterCap = sendTeamMessage({ dataDir, teamId, from: 'alpha', to: 'beta', body: 'still capped', now: clock.now });
  assert.equal(afterCap.recipient.autoWakeCount, MAX_AUTO_WAKES_PER_MEMBER);

  // An explicit lower ceiling is honored, and a missing member is reported cleanly.
  assert.equal(
    recordTeamMemberAutoWake({ dataDir, teamId, memberName: 'beta', maxAutoWakes: 2, now: clock.now }).code,
    'auto-wake-limit'
  );
  assert.equal(
    recordTeamMemberAutoWake({ dataDir, teamId, memberName: 'ghost', now: clock.now }).code,
    'member-not-found'
  );
  assert.equal(recordTeamMemberAutoWake({ dataDir, teamId, memberName: '../bad', now: clock.now }).code, 'invalid-member-name');
});

test('default mailbox caps allow full technical handoffs while still bounding runaway loops', () => {
  const tmp = makeTempDir();
  try {
    const dataDir = join(tmp.dir, 'data');
    const clock = makeClock();
    // The published defaults are the DeepSeek Harness scale: 8000 / 64 / 512.
    assert.equal(MAX_MESSAGE_BODY_CHARS, 8000);
    assert.equal(MAX_MESSAGES_PER_MEMBER, 64);
    assert.equal(MAX_TEAM_MESSAGES, 512);

    const created = createTeam({
      dataDir,
      teamId: 'team_defaults',
      title: 'Defaults',
      tasks: [{ id: 't1', title: 'One' }],
      now: clock.now
    });
    assert.equal(created.ok, true, created.error);
    assert.deepEqual(created.team.limits, {
      maxMessagesPerMember: MAX_MESSAGES_PER_MEMBER,
      maxMessageChars: MAX_MESSAGE_BODY_CHARS
    });

    // A realistic JSON schema handoff must fit without any manual tuning.
    const schemaHandoff = JSON.stringify({
      type: 'object',
      required: ['id', 'status'],
      properties: {
        id: { type: 'string', pattern: '^[A-Za-z0-9_-]{1,64}$' },
        status: { enum: ['pending', 'ready', 'in_progress', 'completed', 'failed'] },
        notes: { type: 'array', items: { type: 'string', maxLength: 400 } }
      }
    }, null, 2);
    assert.ok(schemaHandoff.length > 200 && schemaHandoff.length < MAX_MESSAGE_BODY_CHARS);
    const schemaSent = sendTeamMessage({
      dataDir, teamId: 'team_defaults', from: 'alpha', to: 'beta', body: schemaHandoff, now: clock.now
    });
    assert.equal(schemaSent.ok, true, schemaSent.error);
    assert.equal(schemaSent.message.body, schemaHandoff);

    // A multi-file contract plus stack trace fits as well, right up to the cap.
    const bigHandoff = `${'x'.repeat(MAX_MESSAGE_BODY_CHARS - 1)}y`;
    assert.equal(bigHandoff.length, MAX_MESSAGE_BODY_CHARS);
    assert.equal(
      sendTeamMessage({ dataDir, teamId: 'team_defaults', from: 'alpha', to: 'beta', body: bigHandoff, now: clock.now }).ok,
      true
    );
    const tooLong = sendTeamMessage({
      dataDir, teamId: 'team_defaults', from: 'alpha', to: 'beta', body: 'z'.repeat(MAX_MESSAGE_BODY_CHARS + 1), now: clock.now
    });
    assert.equal(tooLong.ok, false);
    assert.equal(tooLong.code, 'message-too-long');
    assert.match(tooLong.error, new RegExp(String(MAX_MESSAGE_BODY_CHARS)));

    // Explicit overrides stay clamped into the documented range instead of raising the ceiling.
    const clamped = createTeam({
      dataDir,
      teamId: 'team_clamped',
      title: 'Clamped',
      tasks: [{ id: 't1', title: 'One' }],
      limits: { maxMessagesPerMember: 999, maxMessageChars: 999_999 },
      now: clock.now
    });
    assert.deepEqual(clamped.team.limits, {
      maxMessagesPerMember: MAX_MESSAGES_PER_MEMBER,
      maxMessageChars: MAX_MESSAGE_BODY_CHARS
    });
    const floored = createTeam({
      dataDir,
      teamId: 'team_floored',
      title: 'Floored',
      tasks: [{ id: 't1', title: 'One' }],
      limits: { maxMessagesPerMember: 0, maxMessageChars: 1 },
      now: clock.now
    });
    assert.deepEqual(floored.team.limits, { maxMessagesPerMember: 1, maxMessageChars: 40 });

    // The per-team ceiling still bounds a runaway mailbox at exactly MAX_TEAM_MESSAGES.
    const teamFile = teamFilePath(dataDir, 'team_clamped');
    const seeded = JSON.parse(readFileSync(teamFile, 'utf8'));
    seeded.messages = Array.from({ length: MAX_TEAM_MESSAGES - 1 }, (_, i) => ({
      id: `msg_${i + 1}`, from: 'alpha', to: 'beta', taskId: '', body: `note ${i}`, createdAt: 1, readAt: null
    }));
    seeded.nextMessageSeq = MAX_TEAM_MESSAGES;
    writeFileSync(teamFile, JSON.stringify(seeded), 'utf8');
    const lastAllowed = sendTeamMessage({
      dataDir, teamId: 'team_clamped', from: 'alpha', to: 'beta', body: 'still allowed', now: clock.now
    });
    assert.equal(lastAllowed.ok, true, lastAllowed.error);
    assert.equal(lastAllowed.summary.messageCount, MAX_TEAM_MESSAGES);
    const capped = sendTeamMessage({
      dataDir, teamId: 'team_clamped', from: 'alpha', to: 'beta', body: 'over the team cap', now: clock.now
    });
    assert.equal(capped.ok, false);
    assert.equal(capped.code, 'team-message-limit');
    assert.match(capped.error, new RegExp(String(MAX_TEAM_MESSAGES)));
  } finally {
    tmp.clean();
  }
});

test('waitForTeamUpdate wakes on inbox, on task-ready, on terminal, and aborts cleanly', async () => {
  const tmp = makeTempDir();
  try {
    const dataDir = join(tmp.dir, 'data');
    const clock = makeClock();
    // t1 is reserved for alpha, so beta sees no ready task until the handoff.
    createTeam({
      dataDir,
      teamId: 'team_wait',
      title: 'Waiters',
      tasks: [
        { id: 't1', title: 'One', assignedTo: 'alpha' },
        { id: 't2', title: 'Two', blockedBy: ['t1'], assignedTo: 'beta' }
      ],
      now: clock.now
    });

    // Wakes immediately when a peer sends a message while we wait.
    const inboxWait = waitForTeamUpdate({ dataDir, teamId: 'team_wait', memberName: 'beta', waitMs: 5_000, pollMs: 40, now: clock.now });
    setTimeout(() => {
      sendTeamMessage({ dataDir, teamId: 'team_wait', from: 'alpha', to: 'beta', body: 'handoff ready', now: clock.now });
    }, 60);
    const inboxResult = await inboxWait;
    assert.equal(inboxResult.ok, true);
    assert.equal(inboxResult.reason, 'inbox');
    assert.equal(inboxResult.unreadCount, 1);
    assert.equal(readTeamInbox({ dataDir, teamId: 'team_wait', memberName: 'beta', now: clock.now }).messages.length, 1);

    // Wakes when a blocked dependant becomes ready.
    assert.equal(claimTeamTask({ dataDir, teamId: 'team_wait', memberName: 'alpha', sessionId: 'ext_alpha', taskId: 't1', now: clock.now }).ok, true);
    const readyWait = waitForTeamUpdate({ dataDir, teamId: 'team_wait', memberName: 'beta', waitMs: 5_000, pollMs: 40, now: clock.now });
    setTimeout(() => {
      completeTeamTask({ dataDir, teamId: 'team_wait', taskId: 't1', memberName: 'alpha', sessionId: 'ext_alpha', now: clock.now });
    }, 60);
    const readyResult = await readyWait;
    assert.equal(readyResult.reason, 'task-ready');
    assert.deepEqual(readyResult.readyTaskIds, ['t2']);

    // Times out when no state is actionable for this member.
    const timedOut = await waitForTeamUpdate({ dataDir, teamId: 'team_wait', memberName: 'beta', waitMs: 600, pollMs: 40, now: clock.now });
    assert.equal(timedOut.ok, true);
    // t2 is already claimed-ready for beta, so the wait reports it immediately.
    assert.ok(['task-ready', 'timeout'].includes(timedOut.reason), timedOut.reason);
    assert.deepEqual(timedOut.readyTaskIds, ['t2']);

    // AbortSignal exits promptly without throwing.
    const controller = new AbortController();
    createTeam({
      dataDir,
      teamId: 'team_abort',
      title: 'Abort',
      tasks: [{ id: 't1', title: 'One' }, { id: 't2', title: 'Blocked', blockedBy: ['t1'] }],
      now: clock.now
    });
    assert.equal(claimTeamTask({ dataDir, teamId: 'team_abort', memberName: 'alpha', sessionId: 'ext_alpha', taskId: 't1', now: clock.now }).ok, true);
    const startedAt = Date.now();
    setTimeout(() => controller.abort(), 80);
    const aborted = await waitForTeamUpdate({
      dataDir, teamId: 'team_abort', memberName: 'beta', waitMs: 30_000, pollMs: 50, signal: controller.signal, now: clock.now
    });
    assert.equal(aborted.ok, true);
    assert.equal(aborted.reason, 'aborted');
    assert.ok(Date.now() - startedAt < 5_000, 'abort must not wait for the full budget');

    // waitMs is clamped into the documented 500..120000 range.
    assert.equal(
      (await waitForTeamUpdate({ dataDir, teamId: 'team_wait', memberName: 'beta', waitMs: 1, pollMs: 40, now: clock.now })).ok,
      true
    );

    // Missing team surfaces the not-found code.
    assert.equal((await waitForTeamUpdate({ dataDir, teamId: 'team_ghost', memberName: 'beta', waitMs: 500, pollMs: 40, now: clock.now })).code, 'team-not-found');
    assert.equal((await waitForTeamUpdate({ dataDir, teamId: 'team_wait', memberName: '../x', waitMs: 500, pollMs: 40, now: clock.now })).code, 'invalid-member-name');
  } finally {
    tmp.clean();
  }
});

test('member registration, team listing, and deletion behave like the UI expects', () => {
  const tmp = makeTempDir();
  try {
    const dataDir = join(tmp.dir, 'data');
    const clock = makeClock();
    createTeam({
      dataDir, teamId: 'team_one', title: 'One', conversationId: 'conv-a', cwd: '/ws', tasks: [{ id: 't1', title: 'A' }], now: clock.now
    });
    createTeam({
      dataDir, teamId: 'team_two', title: 'Two', conversationId: 'conv-b', cwd: '/ws', tasks: [{ id: 't1', title: 'A' }], now: clock.now
    });
    createTeam({
      dataDir, teamId: 'team_three', title: 'Three', tasks: [{ id: 't1', title: 'A' }], now: clock.now
    });

    const registered = registerTeamMember({
      dataDir, teamId: 'team_one', memberName: 'alpha', sessionId: 'ext_alpha', role: 'Alpha Worker', status: 'running', now: clock.now
    });
    assert.equal(registered.ok, true, registered.error);
    assert.deepEqual(registered.member, {
      name: 'alpha',
      sessionId: 'ext_alpha',
      role: 'Alpha Worker',
      status: 'running',
      sentCount: 0,
      autoWakeCount: 0,
      joinedAt: registered.member.joinedAt,
      updatedAt: registered.member.updatedAt
    });
    assert.equal(registered.summary.memberCount, 1);
    assert.equal(registered.summary.runningMembers, 1);

    const idle = registerTeamMember({ dataDir, teamId: 'team_one', memberName: 'alpha', status: 'idle', now: clock.now });
    assert.equal(idle.member.status, 'idle');
    assert.equal(idle.summary.runningMembers, 0);

    const sent = sendTeamMessage({ dataDir, teamId: 'team_one', from: 'alpha', to: 'beta', body: 'Handoff', now: clock.now });
    assert.equal(sent.ok, true, sent.error);
    assert.equal(sent.summary.runningMembers, 0);

    // updateTeamMemberStatus can fail the tasks the crashed worker still owns.
    assert.equal(claimTeamTask({ dataDir, teamId: 'team_one', memberName: 'alpha', sessionId: 'ext_alpha', now: clock.now }).ok, true);
    const updated = updateTeamMemberStatus({
      dataDir,
      teamId: 'team_one',
      memberName: 'alpha',
      sessionId: 'ext_alpha',
      status: 'failed',
      failOwnedInProgressTasks: true,
      errorMessage: 'worker crashed',
      now: clock.now
    });
    assert.equal(updated.ok, true, updated.error);
    assert.deepEqual(updated.failedTaskIds, ['t1']);
    assert.equal(updated.member.status, 'failed');
    const afterCrash = getTeam({ dataDir, teamId: 'team_one' }).team.tasks[0];
    assert.equal(afterCrash.status, 'failed');
    assert.equal(afterCrash.error, 'worker crashed');

    // Listing is scoped by conversation and sorted by updatedAt desc.
    const all = listTeams({ dataDir });
    assert.equal(all.teams.length, 3);
    for (let i = 1; i < all.teams.length; i++) {
      assert.ok(all.teams[i - 1].updatedAt >= all.teams[i].updatedAt);
    }
    const entry = all.teams[0];
    for (const key of ['teamId', 'title', 'goal', 'conversationId', 'cwd', 'status', 'createdAt', 'updatedAt', 'limits', 'summary', 'members', 'tasks', 'recentMessages']) {
      assert.ok(Object.hasOwn(entry, key), `list entry must expose ${key}`);
    }
    assert.deepEqual(listTeams({ dataDir, conversationId: 'conv-a' }).teams.map(t => t.teamId), ['team_one']);
    assert.deepEqual(listTeams({ dataDir, conversationId: 'conv-a', includeUnscoped: true }).teams.length, 2);
    assert.deepEqual(listTeams({ dataDir, conversationId: 'conv-zzz' }).teams, []);
    assert.equal(listTeams({ dataDir, limit: 1 }).teams.length, 1);

    // The default per-member budget is MAX_MESSAGES_PER_MEMBER messages per sender.
    for (let i = 0; i < MAX_MESSAGES_PER_MEMBER; i++) {
      const sent = sendTeamMessage({
        dataDir, teamId: 'team_two', from: 'alpha', to: 'beta', body: `note ${i}`, now: clock.now
      });
      assert.equal(sent.ok, true, sent.error);
    }
    const overMemberBudget = sendTeamMessage({
      dataDir, teamId: 'team_two', from: 'alpha', to: 'beta', body: 'one too many', now: clock.now
    });
    assert.equal(overMemberBudget.ok, false);
    assert.equal(overMemberBudget.code, 'member-message-limit');
    // A different sender still has its own budget, so recentMessages stays bounded.
    for (let i = 0; i < MAX_MESSAGES_PER_MEMBER; i++) {
      const sent = sendTeamMessage({
        dataDir, teamId: 'team_two', from: 'gamma', to: 'beta', body: `more ${i}`, now: clock.now
      });
      assert.equal(sent.ok, true, sent.error);
    }
    const scoped = listTeams({ dataDir, conversationId: 'conv-b' }).teams[0];
    assert.equal(scoped.summary.messageCount, MAX_MESSAGES_PER_MEMBER * 2);
    assert.ok(scoped.summary.messageCount <= MAX_TEAM_MESSAGES);
    assert.equal(scoped.recentMessages.length, 20);
    assert.equal(scoped.recentMessages.at(-1).body, `more ${MAX_MESSAGES_PER_MEMBER - 1}`);

    const removed = deleteTeam({ dataDir, teamId: 'team_three' });
    assert.equal(removed.ok, true);
    assert.equal(removed.deleted, true);
    assert.equal(getTeam({ dataDir, teamId: 'team_three' }).code, 'team-not-found');
    assert.equal(deleteTeam({ dataDir, teamId: 'team_three' }).deleted, false);
    assert.equal(deleteTeam({ dataDir, teamId: '../bad' }).code, 'invalid-team-id');
  } finally {
    tmp.clean();
  }
});

test('two Direct-API workers collaborate end to end through the board and mailbox', { timeout: 120_000 }, async t => {
  const tmp = makeTempDir('agy-team-e2e-');
  t.after(() => tmp.clean());
  const dataDir = join(tmp.dir, 'data');
  const ws = join(tmp.dir, 'ws');
  mkdirSync(dataDir, { recursive: true });
  mkdirSync(ws, { recursive: true });
  writeFileSync(join(ws, 'a.mjs'), 'export const a = 1;\n', 'utf8');
  writeFileSync(join(ws, 'b.mjs'), 'export const b = 1;\n', 'utf8');
  writeFileSync(join(dataDir, 'settings.json'), JSON.stringify({
    enabled: true,
    externalSubagents: true,
    externalWorkerTarget: 'prov_team::gpt-team',
    externalPermission: 'workspace-write'
  }), 'utf8');

  const providerStore = makeProviderStore();
  const created = createTeam({
    dataDir,
    teamId: 'team_e2e',
    title: 'Two worker collaboration',
    goal: 'Worker A finishes t1, then worker B finishes t2',
    conversationId: 'conv-e2e',
    cwd: ws,
    tasks: [
      // Explicit assignments keep beta from ever seeing t1 as its own ready task,
      // so the only thing that can wake beta is the point-to-point handoff.
      { id: 't1', title: 'Write module A', writeScopes: ['a.mjs'], assignedTo: 'alpha' },
      { id: 't2', title: 'Write module B', blockedBy: ['t1'], writeScopes: ['b.mjs'], assignedTo: 'beta' }
    ]
  });
  assert.equal(created.ok, true, created.error);

  const turnLog = [];
  const betaInboxTurns = [];
  let betaWaitReason = '';
  const handoff = 'a.mjs exports name; you own b.mjs now\n'.padEnd(7999, 'x') + '!';

  const service = createExternalAgentService({
    dataDir,
    providerStore,
    completeAgentTurnFn: async callOpts => {
      const system = String(callOpts.system || '');
      const isAlpha = system.includes('as member alpha');
      const isBeta = system.includes('as member beta');
      assert.equal(isAlpha || isBeta, true, 'every worker must receive the team protocol system prompt');
      const toolNames = callOpts.tools.map(tool => tool.name);
      assert.ok(toolNames.includes('team_claim_task'), 'team tools must be appended when teamId is set');
      assert.ok(toolNames.includes('team_wait_for_update'));
      assert.ok(toolNames.includes('list_dir'));

      const turn = callOpts.messages.filter(message => message.role === 'assistant').length;
      turnLog.push({ member: isAlpha ? 'alpha' : 'beta', turn });

      if (isAlpha) {
        if (turn === 0) {
          return { ok: true, text: 'Claiming t1.', toolCalls: [{ id: 'a1', name: 'team_claim_task', arguments: {} }] };
        }
        if (turn === 1) {
          const claim = callOpts.messages.filter(message => message.role === 'tool').at(-1);
          assert.equal(JSON.parse(claim.content).task.id, 't1', 'alpha must claim its assigned task');
          return {
            ok: true,
            text: 'Finishing t1 and handing off.',
            toolCalls: [
              { id: 'a2', name: 'team_complete_task', arguments: { taskId: 't1', resultSummary: 'Wrote a.mjs; node --test a (pass)' } },
              { id: 'a3', name: 'team_send_message', arguments: { to: 'beta', taskId: 't1', body: handoff } }
            ]
          };
        }
        return { ok: true, text: 'Alpha finished its task.', toolCalls: [] };
      }

      if (turn === 0) {
        return { ok: true, text: 'Waiting for a handoff.', toolCalls: [{ id: 'b1', name: 'team_wait_for_update', arguments: { waitMs: 60_000 } }] };
      }
      if (turn === 1) {
        const inboxTurn = callOpts.messages.find(message => message.role === 'user' && String(message.content).startsWith('[Team Inbox for beta]'));
        betaInboxTurns.push(inboxTurn ? String(inboxTurn.content) : '');
        const waitResult = callOpts.messages.filter(message => message.role === 'tool').at(-1);
        if (waitResult) betaWaitReason = JSON.parse(waitResult.content).reason;
        return { ok: true, text: 'Inbox received, claiming t2.', toolCalls: [{ id: 'b2', name: 'team_claim_task', arguments: { taskId: 't2' } }] };
      }
      if (turn === 2) {
        return { ok: true, text: 'Finishing t2.', toolCalls: [{ id: 'b3', name: 'team_complete_task', arguments: { taskId: 't2', resultSummary: 'Wrote b.mjs; node --test b (pass)' } }] };
      }
      return { ok: true, text: 'Beta finished its task.', toolCalls: [] };
    }
  });

  const [alpha, beta] = await Promise.all([
    service.runWorker({
      prompt: 'Own the first task.',
      role: 'Alpha Worker',
      cwd: ws,
      permission: 'workspace-write',
      teamId: 'team_e2e',
      memberName: 'alpha'
    }),
    service.runWorker({
      prompt: 'Own the second task after the handoff.',
      role: 'Beta Worker',
      cwd: ws,
      permission: 'workspace-write',
      teamId: 'team_e2e',
      memberName: 'beta'
    })
  ]);

  assert.equal(alpha.ok, true, alpha.error);
  assert.equal(beta.ok, true, beta.error);
  assert.equal(alpha.teamId, 'team_e2e');
  assert.equal(alpha.memberName, 'alpha');
  assert.equal(beta.memberName, 'beta');

  // Worker session records and live-status records carry the team linkage.
  const alphaDetail = service.getSessionDetail({ sessionId: alpha.sessionId });
  assert.equal(alphaDetail.session.teamId, 'team_e2e');
  assert.equal(alphaDetail.session.memberName, 'alpha');
  const alphaLive = service.getWorkerStatus({ sessionId: alpha.sessionId });
  assert.equal(alphaLive.worker.teamId, 'team_e2e');
  assert.equal(alphaLive.worker.memberName, 'alpha');

  assert.equal(betaWaitReason, 'inbox');
  assert.equal(betaInboxTurns.length, 1);
  assert.equal(betaInboxTurns[0], '[Team Inbox for beta]\n- from alpha [t1]: ' + handoff);

  const team = getTeam({ dataDir, teamId: 'team_e2e' });
  assert.equal(team.ok, true);
  assert.equal(team.team.status, 'completed');
  assert.deepEqual(team.team.tasks.map(task => [task.id, task.status, task.owner]), [
    ['t1', 'completed', 'alpha'],
    ['t2', 'completed', 'beta']
  ]);
  assert.equal(team.team.tasks[0].resultSummary, 'Wrote a.mjs; node --test a (pass)');
  assert.equal(team.team.tasks[1].blockedBy[0], 't1');
  assert.deepEqual(team.team.tasks.map(task => task.writeScopes), [['a.mjs'], ['b.mjs']]);
  assert.equal(team.summary.completed, 2);
  assert.equal(team.summary.messageCount, 1);
  assert.equal(team.team.messages[0].from, 'alpha');
  assert.equal(team.team.messages[0].to, 'beta');
  assert.equal(typeof team.team.messages[0].readAt, 'number');

  const members = team.team.members;
  assert.deepEqual(members.map(member => [member.name, member.status]).sort(), [['alpha', 'completed'], ['beta', 'completed']]);
  assert.equal(members.find(member => member.name === 'alpha').sentCount, 1);
  assert.equal(members.find(member => member.name === 'alpha').sessionId, alpha.sessionId);

  // No broadcasts and no chatter: exactly one point-to-point message exists.
  assert.equal(team.team.messages.length, 1);
});

test('a crashing worker fails the task it held so teammates never wait forever', { timeout: 120_000 }, async t => {
  const tmp = makeTempDir('agy-team-crash-');
  t.after(() => tmp.clean());
  const dataDir = join(tmp.dir, 'data');
  const ws = join(tmp.dir, 'ws');
  mkdirSync(dataDir, { recursive: true });
  mkdirSync(ws, { recursive: true });
  writeFileSync(join(ws, 'a.mjs'), 'export const a = 1;\n', 'utf8');
  writeFileSync(join(dataDir, 'settings.json'), JSON.stringify({
    enabled: true,
    externalSubagents: true,
    externalWorkerTarget: 'prov_team::gpt-team',
    externalPermission: 'workspace-write'
  }), 'utf8');

  createTeam({
    dataDir,
    teamId: 'team_crash',
    title: 'Crash safety',
    tasks: [
      { id: 't1', title: 'Owned by a crashing worker' },
      { id: 't2', title: 'Downstream dependant', blockedBy: ['t1'] }
    ]
  });

  const service = createExternalAgentService({
    dataDir,
    providerStore: makeProviderStore(),
    completeAgentTurnFn: async callOpts => {
      const turn = callOpts.messages.filter(message => message.role === 'assistant').length;
      if (turn === 0) {
        return { ok: true, text: 'Claiming t1.', toolCalls: [{ id: 'c1', name: 'team_claim_task', arguments: { taskId: 't1' } }] };
      }
      throw new Error('provider exploded');
    }
  });

  const crashed = await service.runWorker({
    prompt: 'Take t1 then explode',
    role: 'Crashy Worker',
    cwd: ws,
    permission: 'workspace-write',
    teamId: 'team_crash',
    memberName: 'crashy'
  });
  assert.equal(crashed.ok, false);
  assert.equal(crashed.status, 'failed');

  const team = getTeam({ dataDir, teamId: 'team_crash' }).team;
  const t1 = team.tasks.find(task => task.id === 't1');
  const t2 = team.tasks.find(task => task.id === 't2');
  assert.equal(t1.status, 'failed');
  assert.match(t1.error, /crashy/i);
  assert.equal(t2.blockedByFailed, true);
  assert.equal(team.status, 'failed');
  assert.equal(team.members.find(member => member.name === 'crashy').status, 'failed');

  // A peer waiting on the board exits immediately instead of blocking forever.
  const peerWait = await waitForTeamUpdate({ dataDir, teamId: 'team_crash', memberName: 'peer', waitMs: 30_000, pollMs: 40 });
  assert.equal(peerWait.reason, 'terminal');
  assert.deepEqual(peerWait.readyTaskIds, []);
});

test('reopenTeamTasks reopens every failed task, resets failed members, and flips the team back to active', t => {
  const { dir: dataDir, clean } = makeTempDir('agy-team-reopen-');
  t.after(clean);
  const teamId = 'team_reopen';
  createTeam({ dataDir, teamId, title: 'Recovery', tasks: [
    { id: 't1', title: 'Interrupted work' },
    { id: 't2', title: 'Downstream work', blockedBy: ['t1'] }
  ] });

  claimTeamTask({ dataDir, teamId, memberName: 'alpha', sessionId: 'ext_alpha', taskId: 't1' });
  const failed = updateTeamMemberStatus({
    dataDir, teamId, memberName: 'alpha', sessionId: 'ext_alpha',
    status: 'failed', failOwnedInProgressTasks: true, errorMessage: 'host crashed'
  });
  assert.equal(failed.ok, true, failed.error);
  assert.deepEqual(failed.failedTaskIds, ['t1']);
  assert.equal(failed.teamStatus, 'failed');

  const before = getTeam({ dataDir, teamId }).team;
  assert.equal(before.status, 'failed');
  assert.equal(before.tasks[0].status, 'failed');
  assert.equal(before.tasks[0].owner, 'alpha');
  assert.equal(before.tasks[1].blockedByFailed, true);
  assert.equal(before.members.find(member => member.name === 'alpha').status, 'failed');
  assert.deepEqual(reopenTeamTasks({ dataDir, teamId, allFailed: false }).reopenedTaskIds, []);

  const reopened = reopenTeamTasks({ dataDir, teamId });
  assert.equal(reopened.ok, true, reopened.error);
  assert.equal(reopened.teamId, teamId);
  assert.deepEqual(reopened.reopenedTaskIds, ['t1']);
  assert.equal(reopened.team.status, 'active');
  const t1 = reopened.team.tasks.find(task => task.id === 't1');
  assert.equal(t1.status, 'pending');
  assert.equal(t1.owner, null);
  assert.equal(t1.ownerSessionId, null);
  assert.equal(t1.error, '');
  assert.equal(t1.startedAt, null);
  assert.equal(t1.completedAt, null);
  assert.equal(t1.ready, true);
  // The downstream task is no longer deadlocked by the reopened failure.
  assert.equal(reopened.team.tasks.find(task => task.id === 't2').blockedByFailed, false);
  assert.equal(reopened.team.members.find(member => member.name === 'alpha').status, 'idle');
  assert.equal(reopened.summary.failed, 0);
  assert.equal(reopened.summary.ready, 1);

  // Persisted state matches the returned payload.
  const persisted = getTeam({ dataDir, teamId }).team;
  assert.equal(persisted.status, 'active');
  assert.equal(persisted.tasks[0].status, 'pending');
  // claim (0 -> 1), fail (1 -> 2), reopen (2 -> 3): every transition bumps the version.
  assert.equal(persisted.tasks[0].version, 3);

  // The reopened task is claimable again by the same member name.
  const reclaim = claimTeamTask({ dataDir, teamId, memberName: 'alpha', sessionId: 'ext_alpha', taskId: 't1',
    expectedVersion: persisted.tasks[0].version });
  assert.equal(reclaim.ok, true, reclaim.error);
  assert.equal(reclaim.task.status, 'in_progress');

  // Reopening with nothing failed is a clean no-op.
  const noop = reopenTeamTasks({ dataDir, teamId });
  assert.equal(noop.ok, true);
  assert.deepEqual(noop.reopenedTaskIds, []);
});

test('reopenTeamTasks honors explicit taskIds and reports unknown ids', t => {
  const { dir: dataDir, clean } = makeTempDir('agy-team-reopen-ids-');
  t.after(clean);
  const teamId = 'team_reopen_ids';
  createTeam({ dataDir, teamId, title: 'Selective recovery', tasks: [
    { id: 'a', title: 'A' },
    { id: 'b', title: 'B' },
    { id: 'c', title: 'C' }
  ] });
  for (const taskId of ['a', 'b', 'c']) {
    claimTeamTask({ dataDir, teamId, memberName: `member_${taskId}`, sessionId: `ext_${'abc'.indexOf(taskId)}`, taskId });
    failTeamTask({ dataDir, teamId, memberName: `member_${taskId}`, sessionId: `ext_${'abc'.indexOf(taskId)}`,
      taskId, error: `${taskId} broke` });
  }
  assert.equal(getTeam({ dataDir, teamId }).team.status, 'failed');

  const partial = reopenTeamTasks({ dataDir, teamId, taskIds: ['b'] });
  assert.equal(partial.ok, true, partial.error);
  assert.deepEqual(partial.reopenedTaskIds, ['b']);
  assert.deepEqual(
    partial.team.tasks.map(task => [task.id, task.status]),
    [['a', 'failed'], ['b', 'pending'], ['c', 'failed']]
  );

  // An unknown id fails the whole call instead of half-reopening the board.
  const unknown = reopenTeamTasks({ dataDir, teamId, taskIds: ['ghost'] });
  assert.equal(unknown.ok, false);
  assert.equal(unknown.code, 'task-not-found');

  const invalidTaskId = reopenTeamTasks({ dataDir, teamId, taskIds: ['../escape'] });
  assert.equal(invalidTaskId.code, 'invalid-task-id');

  assert.equal(reopenTeamTasks({ dataDir, teamId: '../escape' }).code, 'invalid-team-id');
  assert.equal(reopenTeamTasks({ dataDir, teamId: 'team_missing' }).code, 'team-not-found');
});

test('reopenTeamTasks reopens an in-progress claim only when includeInProgress is set and ownership matches', t => {
  const { dir: dataDir, clean } = makeTempDir('agy-team-reopen-progress-');
  t.after(clean);
  const teamId = 'team_reopen_progress';
  createTeam({ dataDir, teamId, title: 'In progress', tasks: [
    { id: 'a', title: 'A' },
    { id: 'b', title: 'B' }
  ] });
  const claim = claimTeamTask({ dataDir, teamId, memberName: 'alpha', sessionId: 'ext_alpha', taskId: 'a' });
  assert.equal(claim.ok, true, claim.error);
  claimTeamTask({ dataDir, teamId, memberName: 'beta', sessionId: 'ext_beta', taskId: 'b' });

  // Plain reopen never touches a live claim: the worker still owns it.
  assert.deepEqual(reopenTeamTasks({ dataDir, teamId }).reopenedTaskIds, []);

  // Ownership narrows the sweep to one member's interrupted work.
  const alphaOnly = reopenTeamTasks({ dataDir, teamId, includeInProgress: true, ownedByMember: 'alpha', ownedBySessionId: 'ext_alpha' });
  assert.deepEqual(alphaOnly.reopenedTaskIds, ['a']);
  assert.deepEqual(
    alphaOnly.team.tasks.map(task => [task.id, task.status, task.owner]),
    [['a', 'pending', null], ['b', 'in_progress', 'beta']]
  );

  const betaOnly = reopenTeamTasks({ dataDir, teamId, includeInProgress: true, ownedBySessionId: 'ext_beta' });
  assert.deepEqual(betaOnly.reopenedTaskIds, ['b']);
  assert.equal(betaOnly.team.tasks.find(task => task.id === 'b').status, 'pending');
});

test('continueWorker auto-reopens the interrupted task of a stale team worker before it restarts', { timeout: 120_000 }, async t => {
  const tmp = makeTempDir('agy-team-resume-');
  t.after(() => tmp.clean());
  const dataDir = join(tmp.dir, 'data');
  const ws = join(tmp.dir, 'ws');
  mkdirSync(dataDir, { recursive: true });
  mkdirSync(ws, { recursive: true });
  writeFileSync(join(ws, 'a.mjs'), 'export const a = 1;\n', 'utf8');
  writeFileSync(join(dataDir, 'settings.json'), JSON.stringify({
    enabled: true,
    externalSubagents: true,
    externalWorkerTarget: 'prov_team::gpt-team',
    externalPermission: 'workspace-write'
  }), 'utf8');

  createTeam({
    dataDir,
    teamId: 'team_resume',
    title: 'Crash resume',
    tasks: [
      { id: 't1', title: 'Interrupted task' },
      { id: 't2', title: 'Downstream task', blockedBy: ['t1'] }
    ]
  });

  let crashingRun = true;
  let resumeTurns = 0;
  let reclaimResult = null;
  const service = createExternalAgentService({
    dataDir,
    providerStore: makeProviderStore(),
    completeAgentTurnFn: async callOpts => {
      const turn = callOpts.messages.filter(message => message.role === 'assistant').length;
      if (crashingRun) {
        // The first run claims t1 and then dies with the task still in progress.
        if (turn === 0) {
          return { ok: true, text: 'Claiming t1.', toolCalls: [{ id: 'r1', name: 'team_claim_task', arguments: { taskId: 't1' } }] };
        }
        throw new Error('provider exploded');
      }
      resumeTurns += 1;
      if (resumeTurns === 1) {
        // Without the automatic reopen this claim would fail with task-already-claimed.
        return { ok: true, text: 'Reclaiming the interrupted task.', toolCalls: [{ id: 'r2', name: 'team_claim_task', arguments: { taskId: 't1' } }] };
      }
      if (resumeTurns === 2) {
        const claimMessage = callOpts.messages.filter(message => message.role === 'tool').at(-1);
        reclaimResult = claimMessage ? JSON.parse(claimMessage.content) : null;
        return { ok: true, text: 'Finishing recovered work.', toolCalls: [{ id: 'r3', name: 'team_complete_task', arguments: { taskId: 't1', resultSummary: 'Recovered after a host crash' } }] };
      }
      return { ok: true, text: 'Recovered.', toolCalls: [] };
    }
  });

  const crashed = await service.runWorker({
    prompt: 'Own t1 then crash',
    role: 'Crashy Worker',
    cwd: ws,
    permission: 'workspace-write',
    teamId: 'team_resume',
    memberName: 'crashy'
  });
  assert.equal(crashed.ok, false);
  const crashedTeam = getTeam({ dataDir, teamId: 'team_resume' }).team;
  assert.equal(crashedTeam.status, 'failed');
  assert.equal(crashedTeam.tasks.find(task => task.id === 't1').status, 'failed');
  assert.equal(crashedTeam.members.find(member => member.name === 'crashy').status, 'failed');

  crashingRun = false;
  const resumed = await service.continueWorker({
    sessionId: crashed.sessionId,
    prompt: 'Resume the interrupted task.',
    cwd: ws,
    permission: 'workspace-write'
  });
  assert.equal(resumed.ok, true, resumed.error);
  assert.equal(resumed.status, 'completed');
  assert.equal(resumeTurns > 0, true, 'the resumed worker must actually run turns');
  assert.equal(resumed.memberName, 'crashy');
  // The resumed worker reclaimed the exact task it lost before the crash.
  assert.equal(reclaimResult?.ok, true, reclaimResult?.error);
  assert.equal(reclaimResult?.task?.id, 't1');

  const recovered = getTeam({ dataDir, teamId: 'team_resume' }).team;
  assert.equal(recovered.tasks.find(task => task.id === 't1').status, 'completed');
  assert.equal(recovered.tasks.find(task => task.id === 't1').resultSummary, 'Recovered after a host crash');
  assert.equal(recovered.tasks.find(task => task.id === 't2').blockedByFailed, false);
  assert.equal(recovered.status, 'active');
});

test('reconcileDeadRunningWorkers sweeps a dead host, fails its task, and resolves its pending question', async t => {
  const { dir: dataDir, clean } = makeTempDir('agy-team-dead-sweep-');
  t.after(clean);
  const deadPid = 999_992;
  const sessionId = 'ext_swept';
  const runId = 'run_swept';
  const liveDir = join(dataDir, 'external-workers', 'live-status');
  const sessionsDir = join(dataDir, 'external-workers', 'sessions');
  mkdirSync(liveDir, { recursive: true });
  mkdirSync(sessionsDir, { recursive: true });

  createTeam({ dataDir, teamId: 'team_sweep', title: 'Sweep', tasks: [{ id: 't1', title: 'Held task' }] });
  claimTeamTask({ dataDir, teamId: 'team_sweep', memberName: 'alpha', sessionId, taskId: 't1' });

  writeFileSync(join(liveDir, `${sessionId}.json`), JSON.stringify({
    updatedAt: 2_000,
    record: {
      sessionId, runId, hostPid: deadPid, teamId: 'team_sweep', memberName: 'alpha',
      role: 'Swept Worker', status: 'running', phase: 'running',
      startedAt: 1_000, updatedAt: 2_000, finishedAt: null, durationMs: 0, error: ''
    }
  }), 'utf8');
  writeFileSync(join(sessionsDir, `${sessionId}.json`), JSON.stringify({
    version: 2, backend: 'api', sessionId, runId, teamId: 'team_sweep', memberName: 'alpha',
    role: 'Swept Worker', status: 'running', phase: 'running',
    startedAt: 1_000, updatedAt: 2_000, finishedAt: null, durationMs: 0,
    turns: [{ status: 'running', startedAt: 1_000, updatedAt: 2_000, finishedAt: null, durationMs: 0 }]
  }), 'utf8');

  // A worker that died while blocked on ask_parent must not leave a live question.
  const asked = createWorkerQuestion({ dataDir, sessionId, runId, question: 'Which module should I refactor?' });
  assert.equal(asked.ok, true, asked.error);
  const questionId = asked.question.id;
  assert.equal(getWorkerCommsState({ dataDir, sessionId, runId }).pendingQuestion?.id, questionId);

  const swept = reconcileDeadRunningWorkers({ dataDir });
  assert.equal(swept.ok, true);
  assert.equal(swept.reconciled.length, 1);
  assert.equal(swept.reconciled[0].sessionId, sessionId);
  assert.equal(swept.reconciled[0].runId, runId);
  assert.equal(swept.reconciled[0].status, 'stale');
  assert.equal(swept.reconciled[0].role, 'Swept Worker');

  const commsAfter = getWorkerCommsState({ dataDir, sessionId, runId });
  assert.equal(commsAfter.pendingQuestion, null, 'a dead host must never leave a pending question behind');
  assert.equal(commsAfter.questions.find(entry => entry.id === questionId)?.status, 'failed');

  const liveAfter = JSON.parse(readFileSync(join(liveDir, `${sessionId}.json`), 'utf8')).record;
  assert.equal(liveAfter.status, 'stale');
  assert.match(liveAfter.error, /host process exited/);
  const sessionAfter = JSON.parse(readFileSync(join(sessionsDir, `${sessionId}.json`), 'utf8'));
  assert.equal(sessionAfter.status, 'stale');
  assert.equal(sessionAfter.turns[0].status, 'stale');

  // The team can never stay `running` behind a dead host.
  const teamAfter = getTeam({ dataDir, teamId: 'team_sweep' }).team;
  assert.equal(teamAfter.members.find(member => member.name === 'alpha').status, 'failed');
  assert.equal(teamAfter.tasks.find(task => task.id === 't1').status, 'failed');
  assert.equal(teamAfter.status, 'failed');

  // The repaired board is reopenable immediately.
  const reopened = reopenTeamTasks({ dataDir, teamId: 'team_sweep' });
  assert.deepEqual(reopened.reopenedTaskIds, ['t1']);
  assert.equal(reopened.team.status, 'active');

  // A live pid must never be swept, and a missing host pid must never be blamed.
  const liveId = 'ext_still_alive';
  writeFileSync(join(liveDir, `${liveId}.json`), JSON.stringify({
    updatedAt: 2_000,
    record: { sessionId: liveId, runId: 'run_alive', hostPid: 4321, status: 'running', startedAt: 1_000, updatedAt: 2_000, error: '' }
  }), 'utf8');
  const pidlessId = 'ext_no_pid';
  writeFileSync(join(liveDir, `${pidlessId}.json`), JSON.stringify({
    updatedAt: 2_000,
    record: { sessionId: pidlessId, runId: 'run_nopid', status: 'running', startedAt: 1_000, updatedAt: 2_000, error: '' }
  }), 'utf8');
  const secondSweep = reconcileDeadRunningWorkers({ dataDir, isPidAlive: pid => pid === 4321 });
  assert.deepEqual(secondSweep.reconciled, []);
  assert.equal(JSON.parse(readFileSync(join(liveDir, `${liveId}.json`), 'utf8')).record.status, 'running');
  assert.equal(JSON.parse(readFileSync(join(liveDir, `${pidlessId}.json`), 'utf8')).record.status, 'running');
});

test('dead-host sweep does not fail a replacement team member', t => {
  const { dir: dataDir, clean } = makeTempDir('agy-team-replacement-');
  t.after(clean);
  const teamId = 'team_replacement';
  createTeam({ dataDir, teamId, title: 'Replacement', tasks: [{ id: 't1', title: 'Work' }] });
  const identity = { dataDir, teamId, memberName: 'alpha', sessionId: 'ext_new', runId: 'run_new' };
  assert.equal(registerTeamMember({ ...identity, pid: process.pid }).ok, true);
  assert.equal(claimTeamTask({ ...identity, taskId: 't1' }).ok, true);
  const liveDir = join(dataDir, 'external-workers', 'live-status');
  mkdirSync(liveDir, { recursive: true });
  writeFileSync(join(liveDir, 'ext_old.json'), JSON.stringify({ updatedAt: 2000, record: {
    teamId, memberName: 'alpha', sessionId: 'ext_old', runId: 'run_old', hostPid: 999_992,
    status: 'running', startedAt: 1000, updatedAt: 2000
  } }));
  assert.equal(reconcileDeadRunningWorkers({ dataDir, isPidAlive: () => false }).reconciled.length, 1);
  const { team } = getTeam({ dataDir, teamId });
  assert.equal(team.members[0].status, 'running');
  assert.equal(team.tasks[0].status, 'in_progress');
});

test('the service exposes reopenTeamTasks behind the external subagent setting', async t => {
  const { dir: dataDir, clean } = makeTempDir('agy-team-service-reopen-');
  t.after(clean);
  const ws = join(dataDir, 'ws');
  mkdirSync(ws, { recursive: true });
  writeFileSync(join(dataDir, 'settings.json'), JSON.stringify({
    enabled: true,
    externalSubagents: true,
    externalWorkerTarget: 'prov_team::gpt-team',
    externalPermission: 'workspace-write'
  }), 'utf8');
  createTeam({ dataDir, teamId: 'team_service', title: 'Service reopen', tasks: [{ id: 't1', title: 'Only task' }] });
  claimTeamTask({ dataDir, teamId: 'team_service', memberName: 'alpha', sessionId: 'ext_alpha', taskId: 't1' });
  updateTeamMemberStatus({
    dataDir, teamId: 'team_service', memberName: 'alpha', sessionId: 'ext_alpha',
    status: 'failed', failOwnedInProgressTasks: true, errorMessage: 'host crashed'
  });

  const service = createExternalAgentService({ dataDir, providerStore: makeProviderStore() });
  const result = service.reopenTeamTasks({ teamId: 'team_service', allFailed: true });
  assert.equal(result.ok, true, result.error);
  assert.deepEqual(result.reopenedTaskIds, ['t1']);
  assert.equal(result.team.status, 'active');
  assert.equal(typeof result.summary.totalTasks, 'number');

  writeFileSync(join(dataDir, 'settings.json'), JSON.stringify({ enabled: true, externalSubagents: false }), 'utf8');
  const disabledService = createExternalAgentService({ dataDir, providerStore: makeProviderStore() });
  assert.equal(disabledService.reopenTeamTasks({ teamId: 'team_service' }).code, 'disabled');
});

test('getWorkspaceToolDefinitions stays byte-identical while team tools are additive', () => {
  assert.deepEqual(getWorkspaceToolDefinitions('read-only').map(tool => tool.name), ['list_dir', 'glob_files', 'search_files', 'read_file']);
  assert.deepEqual(
    getWorkspaceToolDefinitions('workspace-write').map(tool => tool.name),
    ['list_dir', 'glob_files', 'search_files', 'read_file', 'edit_file', 'write_file']
  );
  assert.deepEqual(
    getWorkspaceToolDefinitions('workspace-exec').map(tool => tool.name),
    ['list_dir', 'glob_files', 'search_files', 'read_file', 'edit_file', 'write_file', 'run_command']
  );
  const teamTools = getTeamToolDefinitions();
  assert.deepEqual(teamTools.map(tool => tool.name), [
    'team_list_tasks',
    'team_claim_task',
    'team_complete_task',
    'team_fail_task',
    'team_send_message',
    'team_read_inbox',
    'team_wait_for_update'
  ]);
  for (const tool of teamTools) {
    assert.equal(tool.parameters.type, 'object');
    assert.ok(tool.description.length > 0);
  }
  // A fresh array each call so callers can never mutate the shared list.
  assert.notEqual(getTeamToolDefinitions(), teamTools);
});

test('team_send_message exposes the optional wakeIfStopped flag and the protocol documents auto-wake', () => {
  const sendDef = getTeamToolDefinitions().find(tool => tool.name === 'team_send_message');
  assert.equal(sendDef.parameters.properties.wakeIfStopped.type, 'boolean');
  assert.match(sendDef.parameters.properties.wakeIfStopped.description, /automatically resume the recipient teammate in-place/);
  assert.match(sendDef.parameters.properties.wakeIfStopped.description, /FYI/);
  assert.deepEqual(sendDef.parameters.required, ['to', 'body']);
});

test('a stopped backend-eng is auto-woken by team_send_message, reads [Team Inbox], and applies the fix', { timeout: 120_000 }, async t => {
  const tmp = makeTempDir('agy-team-autowake-e2e-');
  t.after(() => tmp.clean());
  const dataDir = join(tmp.dir, 'data');
  const ws = join(tmp.dir, 'ws');
  mkdirSync(dataDir, { recursive: true });
  mkdirSync(ws, { recursive: true });
  writeFileSync(join(ws, 'a.mjs'), 'export const a = 1;\n', 'utf8');
  writeFileSync(join(ws, 'b.mjs'), 'export const b = 1;\n', 'utf8');
  writeFileSync(join(dataDir, 'settings.json'), JSON.stringify({
    enabled: true,
    externalSubagents: true,
    externalWorkerTarget: 'prov_team::gpt-team',
    externalPermission: 'workspace-write'
  }), 'utf8');

  const bugReport = 'Bug found in a.mjs: it exports `a` but the contract needs `name`. Fix it now.';
  createTeam({
    dataDir,
    teamId: 'team_wake',
    title: 'Auto wake',
    goal: 'backend-eng ships t-backend, verifier finds a defect and hands it back',
    conversationId: 'conv-wake',
    cwd: ws,
    tasks: [
      { id: 't-backend', title: 'Write module A', writeScopes: ['a.mjs'], assignedTo: 'backend-eng' },
      { id: 't-verify-e2e', title: 'Verify module A', blockedBy: ['t-backend'], writeScopes: ['b.mjs'], assignedTo: 'verifier' }
    ]
  });

  const backendInboxTurns = [];
  const verifierSendResults = [];
  // The first backend run is a claim+complete; the auto-woken run keeps its own
  // turn counter because a cold resume replays the whole persisted transcript.
  let backendWoken = false;
  let backendWakeTurns = 0;
  const autoWakeEvents = [];
  const service = createExternalAgentService({
    dataDir,
    providerStore: makeProviderStore(),
    onAutoWokenWorker: event => autoWakeEvents.push(event),
    completeAgentTurnFn: async callOpts => {
      const system = String(callOpts.system || '');
      const isBackend = system.includes('as member backend-eng');
      const isVerifier = system.includes('as member verifier');
      assert.equal(isBackend || isVerifier, true, 'every worker must receive the team protocol system prompt');
      const turn = callOpts.messages.filter(message => message.role === 'assistant').length;

      if (isBackend) {
        // The injected inbox turn stays in the transcript, so record it once.
        const inboxTurn = callOpts.messages.find(
          message => message.role === 'user' && String(message.content).startsWith('[Team Inbox for backend-eng]')
        );
        if (inboxTurn && !backendWoken) {
          backendInboxTurns.push(String(inboxTurn.content));
          backendWoken = true;
        }
        if (!backendWoken) {
          if (turn === 0) {
            return { ok: true, text: 'Claiming t-backend.', toolCalls: [{ id: 'w1', name: 'team_claim_task', arguments: { taskId: 't-backend' } }] };
          }
          if (turn === 1) {
            return { ok: true, text: 'Completing t-backend.', toolCalls: [{ id: 'w2', name: 'team_complete_task', arguments: { taskId: 't-backend', resultSummary: 'Wrote a.mjs' } }] };
          }
          return { ok: true, text: 'Backend work is done.', toolCalls: [] };
        }
        // Woken run: anchor on its own turn counter, never on the replayed history.
        backendWakeTurns += 1;
        assert.equal(callOpts.tools.some(tool => tool.function?.name === 'ask_parent' || tool.name === 'ask_parent'), false,
          'the recipient must not get a parent callback from another conversation');
        if (backendWakeTurns === 1) {
          return { ok: true, text: 'Applying the reported fix.', toolCalls: [{ id: 'w3', name: 'write_file', arguments: { path: 'a.mjs', content: 'export const name = 1;\n' } }] };
        }
        return { ok: true, text: 'Fix applied and verified against the contract.', toolCalls: [] };
      }

      if (turn === 0) {
        return { ok: true, text: 'Claiming t-verify-e2e.', toolCalls: [{ id: 'v1', name: 'team_claim_task', arguments: { taskId: 't-verify-e2e' } }] };
      }
      if (turn === 1) {
        return {
          ok: true,
          text: 'Verification failed; handing the defect back.',
          toolCalls: [
            { id: 'v2', name: 'team_fail_task', arguments: { taskId: 't-verify-e2e', error: 'a.mjs does not export name' } },
            { id: 'v3', name: 'team_send_message', arguments: { to: 'backend-eng', taskId: 't-backend', body: bugReport } }
          ]
        };
      }
      if (turn === 2) {
        for (const message of callOpts.messages.filter(entry => entry.role === 'tool')) {
          try {
            const payload = JSON.parse(message.content);
            if (payload?.message?.to === 'backend-eng') verifierSendResults.push(payload);
          } catch {}
        }
        return { ok: true, text: 'Defect handed back.', toolCalls: [] };
      }
      return { ok: true, text: 'Verifier finished.', toolCalls: [] };
    }
  });

  const backend = await service.runWorker({
    prompt: 'Own t-backend.',
    role: 'Backend Engineer',
    cwd: ws,
    permission: 'workspace-write',
    teamId: 'team_wake',
    memberName: 'backend-eng',
    parentConversationId: 'conv-backend'
  });
  assert.equal(backend.ok, true, backend.error);
  assert.equal(backend.memberName, 'backend-eng');

  // The backend worker is finished (completed) before the defect is reported.
  const afterBackend = getTeam({ dataDir, teamId: 'team_wake' }).team;
  assert.equal(afterBackend.members.find(member => member.name === 'backend-eng').status, 'completed');
  assert.equal(afterBackend.tasks.find(task => task.id === 't-backend').status, 'completed');

  const verifier = await service.runWorker({
    prompt: 'Own t-verify-e2e.',
    role: 'Verifier',
    cwd: ws,
    permission: 'workspace-write',
    teamId: 'team_wake',
    memberName: 'verifier',
    parentConversationId: 'conv-verifier',
    onParentQuestion: () => assert.fail('the verifier parent must not receive backend questions')
  });
  assert.equal(verifier.ok, true, verifier.error);
  assert.equal(verifier.memberName, 'verifier');

  // team_send_message reported the automatic wake on the tool result.
  assert.equal(verifierSendResults.length, 1);
  const sendResult = verifierSendResults[0];
  assert.equal(sendResult.recipientWoken, true, 'team_send_message must report recipientWoken: true');
  assert.equal(sendResult.recipientWakeReason, 'woken');
  assert.equal(sendResult.recipientSessionId, backend.sessionId);
  assert.equal(typeof sendResult.recipientRunId, 'string');
  assert.ok(sendResult.recipientRunId.length > 0);
  assert.equal(sendResult.message.body, bugReport);
  assert.equal(sendResult.recipient.status, 'completed');

  // The tool-call log records that the send woke a stopped teammate.
  const verifierDetail = service.getSessionDetail({ sessionId: verifier.sessionId });
  const sendCall = verifierDetail.session.turns
    .flatMap(turn => turn.steps || [])
    .flatMap(step => step.toolCalls || [])
    .find(call => call.name === 'team_send_message');
  assert.equal(sendCall?.summary, 'message to backend-eng (woke teammate)');

  // The auto-woken worker was surfaced to the host for background tracking.
  assert.equal(autoWakeEvents.length, 1);
  const wakeEvent = autoWakeEvents[0];
  assert.equal(wakeEvent.sessionId, backend.sessionId);
  assert.equal(wakeEvent.teamId, 'team_wake');
  assert.equal(wakeEvent.memberName, 'backend-eng');
  assert.equal(wakeEvent.role, 'Backend Engineer');
  assert.equal(wakeEvent.runId, sendResult.recipientRunId);
  const wakeResult = await wakeEvent.promise;
  assert.equal(wakeResult.ok, true, wakeResult.error);
  assert.equal(wakeResult.runId, wakeEvent.runId);

  // The stopped teammate cold-resumed in place and saw the full message.
  assert.equal(backendWoken, true, 'backend-eng must be auto-woken for the defect report');
  assert.equal(backendInboxTurns.length, 1);
  assert.equal(backendInboxTurns[0], '[Team Inbox for backend-eng]\n- from verifier [t-backend]: ' + bugReport);

  // The fix actually landed in the workspace.
  assert.equal(readFileSync(join(ws, 'a.mjs'), 'utf8'), 'export const name = 1;\n');

  const finalTeam = getTeam({ dataDir, teamId: 'team_wake' }).team;
  assert.equal(finalTeam.members.find(member => member.name === 'backend-eng').autoWakeCount, 1);
  // The woken worker drained the inbox, so nothing is left unread forever.
  assert.equal(finalTeam.messages[0].readAt !== null, true);
  assert.equal(finalTeam.messages[0].body, bugReport);
});

test('an auto-woken verifier re-claims its failed t-verify-e2e task and drives the team to completed', { timeout: 120_000 }, async t => {
  const tmp = makeTempDir('agy-team-autowake-reverify-');
  t.after(() => tmp.clean());
  const dataDir = join(tmp.dir, 'data');
  const ws = join(tmp.dir, 'ws');
  mkdirSync(dataDir, { recursive: true });
  mkdirSync(ws, { recursive: true });
  writeFileSync(join(ws, 'a.mjs'), 'export const name = 1;\n', 'utf8');
  writeFileSync(join(dataDir, 'settings.json'), JSON.stringify({
    enabled: true,
    externalSubagents: true,
    externalWorkerTarget: 'prov_team::gpt-team',
    externalPermission: 'workspace-write'
  }), 'utf8');

  createTeam({
    dataDir,
    teamId: 'team_reverify',
    title: 'Re-verify',
    goal: 'backend-eng hands the fix back to the stopped verifier',
    conversationId: 'conv-reverify',
    cwd: ws,
    tasks: [
      { id: 't-backend', title: 'Write module A', writeScopes: ['a.mjs'], assignedTo: 'backend-eng' },
      { id: 't-verify-e2e', title: 'Verify module A', blockedBy: ['t-backend'], assignedTo: 'verifier' }
    ]
  });

  const verifierInboxTurns = [];
  const autoWakeEvents = [];
  // A cold resume replays history, so the raw assistant turn count cannot tell the
  // failed verification from the re-verification. Anchor on tool results instead.
  let backendStep = 0;
  const service = createExternalAgentService({
    dataDir,
    providerStore: makeProviderStore(),
    onAutoWokenWorker: event => autoWakeEvents.push(event),
    completeAgentTurnFn: async callOpts => {
      const system = String(callOpts.system || '');
      const isBackend = system.includes('as member backend-eng');
      const isVerifier = system.includes('as member verifier');
      const turn = callOpts.messages.filter(message => message.role === 'assistant').length;

      if (isVerifier) {
        const inboxTurn = callOpts.messages.find(
          message => message.role === 'user' && String(message.content).startsWith('[Team Inbox for verifier]')
        );
        const inboxText = inboxTurn ? String(inboxTurn.content) : '';
        if (inboxText && verifierInboxTurns.at(-1) !== inboxText) verifierInboxTurns.push(inboxText);
        // A cold resume replays the whole persisted transcript, so only the turns
        // produced after the newest wake prompt belong to this run.
        const wakeIndex = callOpts.messages.findLastIndex(
          message => message.role === 'user' && String(message.content).startsWith('You were automatically woken')
        );
        const wokenRun = wakeIndex >= 0;
        const runMessages = wokenRun ? callOpts.messages.slice(wakeIndex) : callOpts.messages;
        const runPayloads = runMessages
          .filter(message => message.role === 'tool')
          .map(message => { try { return JSON.parse(message.content); } catch { return null; } })
          .filter(Boolean);
        const claimedThisRun = runPayloads.find(payload => payload?.task?.id === 't-verify-e2e');
        const completedThisRun = runPayloads.find(
          payload => payload?.task?.id === 't-verify-e2e' && payload?.task?.status === 'completed'
        );

        if (!wokenRun) {
          if (!claimedThisRun) {
            return { ok: true, text: 'Claiming t-verify-e2e.', toolCalls: [{ id: 'r1a', name: 'team_claim_task', arguments: { taskId: 't-verify-e2e' } }] };
          }
          if (runPayloads.some(payload => payload?.task?.status === 'failed')) {
            return { ok: true, text: 'Verifier stopped after reporting the defect.', toolCalls: [] };
          }
          return { ok: true, text: 'Verification failed.', toolCalls: [{ id: 'r1b', name: 'team_fail_task', arguments: { taskId: 't-verify-e2e', error: 'a.mjs does not export name' } }] };
        }

        // The verifier failed t-verify-e2e in its first run, so the re-verify run
        // can only succeed if the auto-wake reopened the task back to pending.
        if (!claimedThisRun) {
          return { ok: true, text: 'Re-claiming t-verify-e2e.', toolCalls: [{ id: 'r2a', name: 'team_claim_task', arguments: { taskId: 't-verify-e2e' } }] };
        }
        assert.equal(claimedThisRun.ok, true, `re-claim must succeed after the auto-reopen: ${claimedThisRun.error || ''}`);
        if (completedThisRun) return { ok: true, text: 'Verifier finished.', toolCalls: [] };
        return { ok: true, text: 'Re-verification passed.', toolCalls: [{ id: 'r2b', name: 'team_complete_task', arguments: { taskId: 't-verify-e2e', resultSummary: 'Re-verified a.mjs exports name' } }] };
      }

      if (isBackend) {
        backendStep += 1;
        if (backendStep === 1) {
          return { ok: true, text: 'Claiming t-backend.', toolCalls: [{ id: 'b1', name: 'team_claim_task', arguments: { taskId: 't-backend' } }] };
        }
        if (backendStep === 2) {
          return { ok: true, text: 'Completing t-backend.', toolCalls: [{ id: 'b2', name: 'team_complete_task', arguments: { taskId: 't-backend', resultSummary: 'Wrote a.mjs' } }] };
        }
        // The fix notice is sent by the test through service.sendTeamMessage once the
        // verifier has actually failed and stopped.
        return { ok: true, text: 'Backend finished.', toolCalls: [] };
      }
      throw new Error('unknown member');
    }
  });

  const backend = await service.runWorker({
    prompt: 'Own t-backend.',
    role: 'Backend Engineer',
    cwd: ws,
    permission: 'workspace-write',
    teamId: 'team_reverify',
    memberName: 'backend-eng'
  });
  assert.equal(backend.ok, true, backend.error);
  assert.equal(autoWakeEvents.length, 0, 'a first run has no stopped recipient to wake');

  // The verifier now runs, fails its verification task, and exits stopped.
  const verifier = await service.runWorker({
    prompt: 'Own t-verify-e2e.',
    role: 'Verifier',
    cwd: ws,
    permission: 'workspace-write',
    teamId: 'team_reverify',
    memberName: 'verifier'
  });
  assert.equal(verifier.ok, true, verifier.error);
  const failedTeam = getTeam({ dataDir, teamId: 'team_reverify' }).team;
  assert.equal(failedTeam.tasks.find(task => task.id === 't-verify-e2e').status, 'failed');
  assert.equal(failedTeam.members.find(member => member.name === 'verifier').status, 'completed');
  assert.equal(verifierInboxTurns.length, 0, 'nothing was addressed to the verifier yet');

  // The stopped verifier now receives a fix notice and is auto-woken in place.
  const notice = service.sendTeamMessage({
    teamId: 'team_reverify',
    from: 'backend-eng',
    to: 'verifier',
    taskId: 't-verify-e2e',
    body: 'The defect is fixed. Re-claim t-verify-e2e and verify again.'
  });
  assert.equal(notice.ok, true, notice.error);
  assert.equal(notice.recipientWoken, true, notice.recipientWakeReason);
  assert.equal(notice.recipientWakeReason, 'woken');
  assert.equal(notice.recipientSessionId, verifier.sessionId);

  // The failed verification task was reopened to pending BEFORE the resume.
  const reopenedTeam = getTeam({ dataDir, teamId: 'team_reverify' }).team;
  assert.equal(reopenedTeam.tasks.find(task => task.id === 't-verify-e2e').status, 'pending');
  assert.equal(reopenedTeam.tasks.find(task => task.id === 't-verify-e2e').owner, null);
  assert.equal(reopenedTeam.status, 'active');

  assert.equal(autoWakeEvents.length, 1);
  const wakeEvent = autoWakeEvents[0];
  assert.equal(wakeEvent.sessionId, verifier.sessionId);
  assert.equal(wakeEvent.memberName, 'verifier');
  assert.equal(wakeEvent.role, 'Verifier');
  await wakeEvent.promise;

  assert.equal(verifierInboxTurns.length, 1);
  assert.equal(
    verifierInboxTurns[0],
    '[Team Inbox for verifier]\n- from backend-eng [t-verify-e2e]: The defect is fixed. Re-claim t-verify-e2e and verify again.'
  );

  const finalTeam = getTeam({ dataDir, teamId: 'team_reverify' }).team;
  assert.equal(finalTeam.tasks.find(task => task.id === 't-verify-e2e').status, 'completed');
  assert.equal(finalTeam.tasks.find(task => task.id === 't-verify-e2e').resultSummary, 'Re-verified a.mjs exports name');
  assert.equal(finalTeam.tasks.find(task => task.id === 't-backend').status, 'completed');
  assert.equal(finalTeam.status, 'completed');
  assert.equal(finalTeam.members.find(member => member.name === 'verifier').autoWakeCount, 1);
});

test('auto-wake guards: wakeIfStopped false, user aborts, and the per-member wake cap', { timeout: 120_000 }, async t => {
  const tmp = makeTempDir('agy-team-autowake-guards-');
  t.after(() => tmp.clean());
  const dataDir = join(tmp.dir, 'data');
  const ws = join(tmp.dir, 'ws');
  mkdirSync(dataDir, { recursive: true });
  mkdirSync(ws, { recursive: true });
  writeFileSync(join(dataDir, 'settings.json'), JSON.stringify({
    enabled: true,
    externalSubagents: true,
    externalWorkerTarget: 'prov_team::gpt-team',
    externalPermission: 'workspace-write'
  }), 'utf8');

  createTeam({
    dataDir,
    teamId: 'team_guards',
    title: 'Guards',
    conversationId: 'conv-guards',
    cwd: ws,
    tasks: [
      { id: 't-alpha', title: 'Alpha work', assignedTo: 'alpha' },
      { id: 't-beta', title: 'Beta work', assignedTo: 'beta' },
      { id: 't-gamma', title: 'Gamma work', assignedTo: 'gamma' }
    ]
  });

  const wakeEvents = [];
  let wakeTurns = 0;
  const service = createExternalAgentService({
    dataDir,
    providerStore: makeProviderStore(),
    onAutoWokenWorker: event => wakeEvents.push(event),
    completeAgentTurnFn: async () => {
      wakeTurns += 1;
      return { ok: true, text: 'Nothing to do.', toolCalls: [] };
    }
  });

  const startAndFinish = async memberName => {
    const run = await service.runWorker({
      prompt: `Own ${memberName} work.`,
      role: `${memberName} Worker`,
      cwd: ws,
      permission: 'workspace-write',
      teamId: 'team_guards',
      memberName
    });
    assert.equal(run.ok, true, run.error);
    return run;
  };

  const alpha = await startAndFinish('alpha');
  const beta = await startAndFinish('beta');
  const gamma = await startAndFinish('gamma');
  assert.equal(wakeEvents.length, 0);
  assert.equal(wakeTurns, 3, 'each first run executes exactly one turn');

  // 1. wakeIfStopped: false sends the message but never resumes the teammate.
  const fyi = service.sendTeamMessage({
    teamId: 'team_guards',
    from: 'alpha',
    to: 'beta',
    body: 'FYI only: no action needed, my work already matches yours.',
    wakeIfStopped: false
  });
  assert.equal(fyi.ok, true, fyi.error);
  assert.equal(fyi.recipientWoken, false);
  assert.equal(fyi.recipientWakeReason, 'wake-disabled');
  assert.equal(wakeEvents.length, 0, 'wakeIfStopped: false must not spawn a worker');
  assert.equal(wakeTurns, 3);

  // The same flag on the worker tool surface reaches the auto-wake decision.
  let toolCallIndex = 0;
  const toolService = createExternalAgentService({
    dataDir,
    providerStore: makeProviderStore(),
    onAutoWokenWorker: event => wakeEvents.push(event),
    completeAgentTurnFn: async callOpts => {
      toolCallIndex += 1;
      if (toolCallIndex === 1) {
        return {
          ok: true,
          text: 'Sending an FYI note.',
          toolCalls: [{
            id: 'f1',
            name: 'team_send_message',
            arguments: { to: 'beta', body: 'Informational only: no action needed from you.', wakeIfStopped: false }
          }]
        };
      }
      const sendPayload = callOpts.messages
        .filter(message => message.role === 'tool')
        .map(message => { try { return JSON.parse(message.content); } catch { return null; } })
        .find(payload => payload?.message?.to === 'beta');
      assert.equal(sendPayload?.recipientWoken, false);
      assert.equal(sendPayload?.recipientWakeReason, 'wake-disabled');
      return { ok: true, text: 'Noted.', toolCalls: [] };
    }
  });
  const toolFyi = await toolService.runWorker({
    prompt: 'Tell beta this is informational only.',
    role: 'Alpha Worker',
    cwd: ws,
    permission: 'workspace-write',
    teamId: 'team_guards',
    memberName: 'alpha'
  });
  assert.equal(toolFyi.ok, true, toolFyi.error);
  assert.equal(wakeEvents.length, 0, 'wakeIfStopped: false on the tool call must not spawn a worker');
  const afterFyi = getTeam({ dataDir, teamId: 'team_guards' }).team;
  assert.equal(afterFyi.messages.length, 2, 'both FYI notes were still delivered');
  assert.equal(afterFyi.members.find(member => member.name === 'beta').autoWakeCount, 0);
  assert.equal(afterFyi.messages[0].readAt, null, 'an FYI stays unread until the member runs again');

  // 2. A user-aborted worker is never auto-woken.
  const abortMarkerDir = join(dataDir, 'external-workers', 'abort');
  mkdirSync(abortMarkerDir, { recursive: true });
  writeFileSync(join(abortMarkerDir, gamma.sessionId), JSON.stringify({ sessionId: gamma.sessionId, abortedAt: Date.now() }), 'utf8');
  const abortedSend = service.sendTeamMessage({
    teamId: 'team_guards',
    from: 'alpha',
    to: 'gamma',
    body: 'Please fix the module you were working on before the abort.'
  });
  assert.equal(abortedSend.ok, true, abortedSend.error);
  assert.equal(abortedSend.recipientWoken, false);
  assert.equal(abortedSend.recipientWakeReason, 'aborted');
  assert.equal(wakeEvents.length, 0, 'an aborted worker must never be resurrected');
  assert.equal(wakeTurns, 3);
  assert.equal(getTeam({ dataDir, teamId: 'team_guards' }).team.members.find(m => m.name === 'gamma').autoWakeCount, 0);
  rmSync(join(abortMarkerDir, gamma.sessionId), { force: true });

  // An abort before the provider starts can leave the last transcript completed.
  const stopped = await service.continueWorker({
    sessionId: gamma.sessionId, prompt: 'Resume gamma.', signal: AbortSignal.abort()
  });
  assert.equal(stopped.status, 'aborted');
  const afterAbort = service.sendTeamMessage({
    teamId: 'team_guards', from: 'alpha', to: 'gamma', body: 'Please run again.'
  });
  assert.equal(afterAbort.recipientWakeReason, 'aborted');

  // 3. The 5th auto-wake hits the cap of MAX_AUTO_WAKES_PER_MEMBER (4).
  const wokenReasons = [];
  for (let i = 1; i <= MAX_AUTO_WAKES_PER_MEMBER + 1; i++) {
    const sent = service.sendTeamMessage({
      teamId: 'team_guards',
      from: 'alpha',
      to: 'beta',
      body: `Concrete defect report ${i}: the contract in t-beta is still wrong.`
    });
    assert.equal(sent.ok, true, sent.error);
    wokenReasons.push(sent.recipientWakeReason);
    if (i <= MAX_AUTO_WAKES_PER_MEMBER) {
      assert.equal(sent.recipientWoken, true, `wake ${i} must succeed: ${sent.recipientWakeReason}`);
      assert.equal(sent.recipientSessionId, beta.sessionId);
      if (i === 1) {
        const repeated = service.sendTeamMessage({
          teamId: 'team_guards', from: 'alpha', to: 'beta', body: 'More evidence for the same defect.'
        });
        assert.equal(repeated.ok, true);
        assert.equal(repeated.recipientWakeReason, 'already-running');
        assert.equal(wakeEvents.length, 1);
      }
      await wakeEvents.at(-1)?.promise;
    }
  }
  assert.deepEqual(wokenReasons, ['woken', 'woken', 'woken', 'woken', 'auto-wake-limit']);
  assert.equal(wakeEvents.length, MAX_AUTO_WAKES_PER_MEMBER, 'exactly 4 spawns, the 5th is refused');
  assert.equal(
    getTeam({ dataDir, teamId: 'team_guards' }).team.members.find(m => m.name === 'beta').autoWakeCount,
    MAX_AUTO_WAKES_PER_MEMBER
  );

  // 4. A recipient with no persisted session record cannot be resumed at all.
  createTeam({
    dataDir,
    teamId: 'team_guards_ghost',
    title: 'Ghost',
    conversationId: 'conv-ghost',
    tasks: [{ id: 't-ghost', title: 'Ghost work' }]
  });
  registerTeamMember({
    dataDir, teamId: 'team_guards_ghost', memberName: 'ghost', sessionId: 'ext_ghost_missing', status: 'idle'
  });
  const ghostSend = service.sendTeamMessage({
    teamId: 'team_guards_ghost',
    from: 'alpha',
    to: 'ghost',
    body: 'You have no persisted session, so nothing can be resumed here.'
  });
  assert.equal(ghostSend.ok, true, ghostSend.error);
  assert.equal(ghostSend.recipientWoken, false);
  assert.equal(ghostSend.recipientWakeReason, 'not-resumable');
  assert.equal(wakeEvents.length, MAX_AUTO_WAKES_PER_MEMBER);

  // 5. A recipient that never joined the board reports no session to wake.
  const unjoined = service.sendTeamMessage({
    teamId: 'team_guards',
    from: 'alpha',
    to: 'nobody',
    body: 'No such teammate exists on this board at all.'
  });
  assert.equal(unjoined.ok, true, unjoined.error);
  assert.equal(unjoined.recipient, null);
  assert.equal(unjoined.recipientWoken, false);
  assert.equal(unjoined.recipientWakeReason, 'no-recipient-session');
});

test('a rejected cold resume delivers the message without spending a wake or reopening tasks', async t => {
  const { dir: dataDir, clean } = makeTempDir('agy-team-autowake-rejected-');
  t.after(clean);
  writeFileSync(join(dataDir, 'settings.json'), JSON.stringify({
    enabled: true, externalSubagents: true, externalWorkerTarget: 'prov_team::gpt-team'
  }), 'utf8');
  createTeam({
    dataDir, teamId: 'original', title: 'Original team', cwd: dataDir,
    tasks: [{ id: 'work', title: 'Original work' }]
  });
  createTeam({
    dataDir, teamId: 'other', title: 'Other team', cwd: dataDir,
    tasks: [{ id: 'verify', title: 'Verify', assignedTo: 'recipient' }]
  });
  const wakeEvents = [];
  const service = createExternalAgentService({
    dataDir, providerStore: makeProviderStore(),
    onAutoWokenWorker: event => wakeEvents.push(event),
    completeAgentTurnFn: async () => ({ ok: true, text: 'Done.', toolCalls: [] })
  });
  const run = await service.runWorker({
    prompt: 'Check the original team.', cwd: dataDir, teamId: 'original', memberName: 'recipient'
  });
  assert.equal(run.ok, true, run.error);
  const member = { dataDir, teamId: 'other', memberName: 'recipient', sessionId: run.sessionId };
  assert.equal(registerTeamMember({ ...member, status: 'idle' }).ok, true);
  assert.equal(claimTeamTask({ ...member, taskId: 'verify' }).ok, true);
  assert.equal(failTeamTask({ ...member, taskId: 'verify', error: 'Verification failed' }).ok, true);

  const sent = service.sendTeamMessage({
    dataDir, teamId: 'other', from: 'sender', to: 'recipient', body: 'Please verify again.'
  });
  assert.equal(sent.ok, true);
  assert.equal(sent.recipientWoken, false);
  assert.equal(wakeEvents.length, 0);
  const { team } = getTeam({ dataDir, teamId: 'other' });
  assert.equal(team.messages.length, 1);
  assert.equal(team.members.find(entry => entry.name === 'recipient').autoWakeCount, 0);
  assert.equal(team.tasks[0].status, 'failed');
});
