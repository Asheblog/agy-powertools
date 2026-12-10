import test from 'node:test';
import assert from 'node:assert/strict';
import { fork } from 'node:child_process';
import { once } from 'node:events';
import { mkdirSync, mkdtempSync, readFileSync, rmSync, statSync, writeFileSync } from 'node:fs';
import { createServer } from 'node:http';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { createInterface } from 'node:readline';
import { fileURLToPath } from 'node:url';
import { createExternalAgentService } from '../lib/external-agent.mjs';
import { claimTeamTask, registerTeamMember, updateTeamMemberStatus } from '../lib/external-team.mjs';
import {
  createOrUpdateBatch,
  evaluateBatchWakeup,
  readBatch,
  recordBatchMemberResult
} from '../lib/external-wakeup.mjs';
import { appendMcpErrorLog, createExternalAgentMcpServer, MCP_ERROR_LOG_MAX_BYTES, TOOLS } from '../scripts/external-agent-mcp.mjs';

function makeDataDir(prefix = 'agy-team-mcp-') {
  const dir = mkdtempSync(join(tmpdir(), prefix));
  writeFileSync(join(dir, 'settings.json'), JSON.stringify({
    enabled: true,
    externalSubagents: true,
    externalWorkerTarget: 'prov_team::gpt-team',
    externalPermission: 'workspace-write'
  }), 'utf8');
  writeFileSync(join(dir, 'ai-providers.json'), JSON.stringify({
    providers: [{
      id: 'prov_team',
      name: 'Team Fixture',
      protocol: 'openai',
      baseUrl: 'https://api.example.invalid/v1',
      apiKey: 'sk-team',
      models: ['gpt-team']
    }]
  }), 'utf8');
  return dir;
}

function makeProviderStore() {
  const provider = { id: 'prov_team', name: 'Team Fixture', protocol: 'openai', baseUrl: 'https://api.example.invalid/v1', apiKey: 'sk-team', models: ['gpt-team'] };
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

async function callTool(mcp, name, args = {}) {
  const result = await mcp.handleToolCall({ name, arguments: args });
  return { isError: result.isError, payload: JSON.parse(result.content[0].text) };
}

test('MCP crash journal caps UTF-8 bytes and redacts credentials', t => {
  const dataDir = makeDataDir();
  t.after(() => rmSync(dataDir, { recursive: true, force: true }));
  const logPath = join(dataDir, 'external-workers', 'mcp-error.log');
  const credential = ['fake', 'journal', 'credential'].join('-');
  for (let i = 0; i < 32; i++) {
    assert.equal(appendMcpErrorLog(dataDir, 'stdout', `entry-${i} apiKey=${credential} ${'界'.repeat(3900)}`), true);
    assert.ok(statSync(logPath).size <= MCP_ERROR_LOG_MAX_BYTES);
  }
  const log = readFileSync(logPath, 'utf8');
  assert.ok(log.includes('entry-31 apiKey=[REDACTED]'));
  assert.ok(!log.includes(credential));
  assert.ok(!log.includes('�'), 'rotation must preserve valid UTF-8');
});

test('MCP stdio survives transport faults and preserves the completion batch on a fatal fault', { timeout: 5000 }, async t => {
  const dataDir = makeDataDir();
  const upstream = createServer(req => { req.resume(); });
  let child;
  let closed;
  t.after(async () => {
    if (child?.exitCode === null) child.kill();
    await closed;
    upstream.closeAllConnections();
    await new Promise(resolve => upstream.close(resolve));
    rmSync(dataDir, { recursive: true, force: true });
  });
  upstream.listen(0, '127.0.0.1');
  await once(upstream, 'listening');
  const providersPath = join(dataDir, 'ai-providers.json');
  const providers = JSON.parse(readFileSync(providersPath, 'utf8'));
  providers.providers[0].baseUrl = 'http://127.0.0.1:' + upstream.address().port + '/v1';
  writeFileSync(providersPath, JSON.stringify(providers));
  const entry = fileURLToPath(new URL('../scripts/external-agent-mcp.mjs', import.meta.url));
  const preload = 'data:text/javascript,' + encodeURIComponent(`
    process.on('message', kind => {
      if (kind === 'fatal') throw new Error('fatal host fault');
      process.stdout.emit('error', Object.assign(new Error('closed stdout'), { code: 'EPIPE' }));
      Promise.reject(new Error('background fault'));
      setImmediate(() => process.send('faults delivered'));
    });
  `);
  child = fork(entry, { execArgv: ['--import', preload], env: { ...process.env, PLUGIN_DATA: dataDir }, silent: true });
  closed = once(child, 'close');
  child.stderr.resume();
  const stdout = createInterface({ input: child.stdout });
  const ping = async id => {
    const output = once(stdout, 'line');
    child.stdin.write(JSON.stringify({ jsonrpc: '2.0', id, method: 'ping' }) + '\n');
    assert.deepEqual(JSON.parse((await output)[0]), { jsonrpc: '2.0', id, result: {} });
  };
  await ping(1);
  const recovered = once(child, 'message');
  child.send('recoverable');
  assert.equal((await recovered)[0], 'faults delivered');
  await ping(2);

  const upstreamRequest = once(upstream, 'request');
  child.stdin.write(JSON.stringify({
    jsonrpc: '2.0', id: 3, method: 'tools/call',
    params: { name: 'external_worker_run', arguments: { prompt: 'Wait for provider', cwd: dataDir, waitMs: 0 } }
  }) + '\n');
  await upstreamRequest;
  const [worker] = createExternalAgentService({ dataDir }).getWorkerStatus().active;
  assert.equal(worker.pid, child.pid);
  const batchId = 'batch_mcp_crash_test';
  const batch = createOrUpdateBatch({
    dataDir, batchId, members: [{ sessionId: worker.sessionId, runId: worker.runId }],
    ownerConversationId: 'conv-crash-test', ownerVerified: true, notifyOnComplete: true
  });
  assert.equal(batch.state, 'armed');
  child.send('fatal');
  assert.deepEqual(await closed, [1, null]);
  assert.equal(readBatch({ dataDir, batchId }).state, 'armed', 'the Sidecar can recover the completion wake after the crash');
  const log = readFileSync(join(dataDir, 'external-workers', 'mcp-error.log'), 'utf8');
  assert.match(log, /stdout \[EPIPE\] closed stdout/);
  assert.match(log, /unhandledRejection background fault/);
  assert.match(log, /uncaughtException fatal host fault/);
});

test('MCP exposes the two team tools with the documented schemas', () => {
  const names = TOOLS.map(tool => tool.name);
  assert.deepEqual(names, [
    'external_list_workers',
    'external_ask',
    'external_worker_run',
    'external_wait_workers',
    'external_stop_worker',
    'external_worktree_action',
    'external_team_create',
    'external_team_status',
    'external_steer_worker'
  ]);

  const create = TOOLS.find(tool => tool.name === 'external_team_create');
  assert.deepEqual(create.inputSchema.required, ['title', 'tasks']);
  assert.equal(create.inputSchema.properties.title.type, 'string');
  assert.equal(create.inputSchema.properties.goal.type, 'string');
  assert.equal(create.inputSchema.properties.cwd.type, 'string');
  assert.equal(create.inputSchema.properties.parentConversationId.type, 'string');
  assert.equal(create.inputSchema.properties.tasks.type, 'array');
  assert.equal(create.inputSchema.properties.tasks.minItems, 1);
  assert.equal(create.inputSchema.properties.tasks.maxItems, 64);
  assert.deepEqual(create.inputSchema.properties.tasks.items.required, ['id', 'title']);
  for (const key of ['id', 'title', 'description', 'blockedBy', 'writeScopes', 'assignedTo']) {
    assert.ok(create.inputSchema.properties.tasks.items.properties[key], `task schema must expose ${key}`);
  }
  assert.equal(create.inputSchema.properties.maxMessagesPerMember.type, 'integer');
  assert.equal(create.inputSchema.properties.maxMessageChars.type, 'integer');
  // The published ceilings must match the relaxed DeepSeek Harness scale caps.
  assert.equal(create.inputSchema.properties.maxMessagesPerMember.minimum, 1);
  assert.equal(create.inputSchema.properties.maxMessagesPerMember.maximum, 64);
  assert.equal(create.inputSchema.properties.maxMessageChars.minimum, 40);
  assert.equal(create.inputSchema.properties.maxMessageChars.maximum, 8000);
  assert.match(create.inputSchema.properties.maxMessagesPerMember.description, /default 64, max 64/);
  assert.match(create.inputSchema.properties.maxMessageChars.description, /default 8000, max 8000/);
  assert.equal(create.inputSchema.additionalProperties, false);

  const status = TOOLS.find(tool => tool.name === 'external_team_status');
  assert.deepEqual(status.inputSchema.properties.action.enum, ['status', 'reopen', 'delete']);
  for (const key of ['teamId', 'conversationId', 'includeUnscoped', 'taskIds']) {
    assert.ok(status.inputSchema.properties[key], `status schema must expose ${key}`);
  }
  assert.equal(status.inputSchema.properties.taskIds.type, 'array');
  assert.equal(status.inputSchema.properties.taskIds.items.type, 'string');
  assert.match(status.inputSchema.properties.taskIds.description, /reopen/);
  assert.equal(status.inputSchema.additionalProperties, false);

  const run = TOOLS.find(tool => tool.name === 'external_worker_run');
  assert.equal(run.inputSchema.properties.teamId.type, 'string');
  assert.equal(run.inputSchema.properties.memberName.type, 'string');
  assert.match(run.inputSchema.properties.teamId.description, /Direct-API/);
});

test('external_team_create builds a validated board, and external_team_status inspects, lists, and deletes', async t => {
  const dataDir = makeDataDir();
  t.after(() => rmSync(dataDir, { recursive: true, force: true }));
  const service = createExternalAgentService({ dataDir, providerStore: makeProviderStore() });
  const mcp = createExternalAgentMcpServer({ service, dataDir, env: {} });

  const created = await callTool(mcp, 'external_team_create', {
    title: 'Release train',
    goal: 'Land both modules',
    cwd: dataDir,
    parentConversationId: 'conv-team-mcp',
    tasks: [
      { id: 't1', title: 'Module A', writeScopes: ['lib/a.mjs'] },
      { id: 't2', title: 'Module B', blockedBy: ['t1'], writeScopes: ['lib/b.mjs'], assignedTo: 'beta' }
    ],
    maxMessagesPerMember: 4,
    maxMessageChars: 200
  });
  assert.equal(created.isError, false, created.payload.error);
  assert.equal(created.payload.ok, true);
  assert.match(created.payload.teamId, /^team_[A-Za-z0-9]+$/);
  assert.equal(created.payload.team.conversationId, 'conv-team-mcp');
  assert.equal(created.payload.team.cwd, dataDir);
  // Explicit tighter overrides are honored as-is.
  assert.deepEqual(created.payload.team.limits, { maxMessagesPerMember: 4, maxMessageChars: 200 });
  assert.equal(created.payload.summary.totalTasks, 2);
  assert.equal(created.payload.summary.ready, 1);
  assert.equal(created.payload.summary.blocked, 1);
  assert.match(created.payload.message, /external_worker_run/);
  const teamId = created.payload.teamId;

  const detail = await callTool(mcp, 'external_team_status', { teamId });
  assert.equal(detail.payload.ok, true);
  assert.equal(detail.payload.teamId, teamId);
  assert.deepEqual(detail.payload.team.tasks.map(task => [task.id, task.status, task.ready]), [
    ['t1', 'pending', true],
    ['t2', 'pending', false]
  ]);
  assert.equal(detail.payload.team.tasks[1].blockedByFailed, false);
  assert.deepEqual(detail.payload.summary, {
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

  // Listing returns the team with its owning conversation.
  const listed = await callTool(mcp, 'external_team_status', {});
  assert.equal(listed.payload.ok, true);
  assert.equal(listed.payload.teams.length, 1);
  assert.equal(listed.payload.teams[0].teamId, teamId);
  assert.equal(listed.payload.teams[0].summary.totalTasks, 2);
  assert.deepEqual(listed.payload.teams[0].tasks.map(task => task.id), ['t1', 't2']);

  const scoped = await callTool(mcp, 'external_team_status', { conversationId: 'conv-team-mcp' });
  assert.deepEqual(scoped.payload.teams.map(entry => entry.teamId), [teamId]);
  const otherScoped = await callTool(mcp, 'external_team_status', { conversationId: 'conv-other' });
  assert.deepEqual(otherScoped.payload.teams, []);

  // Unknown team and invalid ids are surfaced cleanly.
  const missing = await callTool(mcp, 'external_team_status', { teamId: 'team_missing' });
  assert.equal(missing.isError, true);
  assert.equal(missing.payload.code, 'team-not-found');
  const invalidTeam = await callTool(mcp, 'external_team_status', { teamId: '../escape' });
  assert.equal(invalidTeam.payload.code, 'invalid-team-id');

  const badAction = await callTool(mcp, 'external_team_status', { action: 'explode' });
  assert.equal(badAction.payload.code, 'invalid-action');
  const deleteWithoutId = await callTool(mcp, 'external_team_status', { action: 'delete' });
  assert.equal(deleteWithoutId.payload.code, 'team-id-required');

  const removed = await callTool(mcp, 'external_team_status', { teamId, action: 'delete' });
  assert.equal(removed.payload.ok, true);
  assert.equal(removed.payload.deleted, true);
  assert.equal((await callTool(mcp, 'external_team_status', { teamId })).payload.code, 'team-not-found');
  assert.deepEqual((await callTool(mcp, 'external_team_status', {})).payload.teams, []);
});

test('external_team_status({ action: "reopen" }) recovers a failed board over MCP', async t => {
  const dataDir = makeDataDir();
  t.after(() => rmSync(dataDir, { recursive: true, force: true }));
  const ws = join(dataDir, 'ws');
  mkdirSync(ws, { recursive: true });
  const service = createExternalAgentService({ dataDir, providerStore: makeProviderStore() });
  const mcp = createExternalAgentMcpServer({ service, dataDir, env: {} });

  const created = await callTool(mcp, 'external_team_create', {
    title: 'Crash recovery',
    cwd: ws,
    tasks: [
      { id: 't1', title: 'Interrupted work' },
      { id: 't2', title: 'Downstream work', blockedBy: ['t1'] }
    ]
  });
  const teamId = created.payload.teamId;

  // Simulate a crashed worker host: claim t1, then fail it as the host would.
  const claimed = service.getTeamStatus({ teamId });
  assert.equal(claimed.ok, true);
  claimTeamTask({ dataDir, teamId, memberName: 'alpha', sessionId: 'ext_alpha', taskId: 't1' });
  updateTeamMemberStatus({
    dataDir, teamId, memberName: 'alpha', sessionId: 'ext_alpha',
    status: 'failed', failOwnedInProgressTasks: true, errorMessage: 'host crashed'
  });
  const deadBoard = await callTool(mcp, 'external_team_status', { teamId });
  assert.equal(deadBoard.payload.team.status, 'failed');
  assert.equal(deadBoard.payload.team.tasks[0].blockedByFailed, false);
  assert.equal(deadBoard.payload.team.tasks[1].blockedByFailed, true);

  const malformed = await callTool(mcp, 'external_team_status', { teamId, action: 'reopen', taskIds: 't1' });
  assert.equal(malformed.payload.code, 'invalid-task-ids');

  // Reopen without taskIds reopens every failed task.
  const reopened = await callTool(mcp, 'external_team_status', { teamId, action: 'reopen' });
  assert.equal(reopened.isError, false, reopened.payload.error);
  assert.equal(reopened.payload.ok, true);
  assert.deepEqual(reopened.payload.reopenedTaskIds, ['t1']);
  assert.equal(reopened.payload.team.status, 'active');
  assert.equal(reopened.payload.team.tasks[0].status, 'pending');
  assert.equal(reopened.payload.team.tasks[0].owner, null);
  assert.equal(reopened.payload.team.tasks[1].blockedByFailed, false);
  assert.equal(reopened.payload.team.members.find(member => member.name === 'alpha').status, 'idle');
  assert.match(reopened.payload.message, /Reopened 1 task/);
  assert.match(reopened.payload.message, /external_worker_run/);

  // Reopening an empty board is a clean no-op instead of an error.
  const noop = await callTool(mcp, 'external_team_status', { teamId, action: 'reopen' });
  assert.equal(noop.payload.ok, true);
  assert.deepEqual(noop.payload.reopenedTaskIds, []);
  assert.match(noop.payload.message, /No failed task needed reopening/);

  const missingTeam = await callTool(mcp, 'external_team_status', { action: 'reopen' });
  assert.equal(missingTeam.payload.code, 'team-id-required');
  const unknownTeam = await callTool(mcp, 'external_team_status', { teamId: 'team_missing', action: 'reopen' });
  assert.equal(unknownTeam.payload.code, 'team-not-found');
  const unknownTask = await callTool(mcp, 'external_team_status', { teamId, action: 'reopen', taskIds: ['ghost'] });
  assert.equal(unknownTask.payload.code, 'task-not-found');
});

test('external_team_create defaults to the relaxed 8000 / 64 / 512 mailbox caps over MCP', async t => {
  const dataDir = makeDataDir();
  t.after(() => rmSync(dataDir, { recursive: true, force: true }));
  const service = createExternalAgentService({ dataDir, providerStore: makeProviderStore() });
  const mcp = createExternalAgentMcpServer({ service, dataDir, env: {} });

  const created = await callTool(mcp, 'external_team_create', {
    title: 'Default caps',
    tasks: [{ id: 't1', title: 'Only task' }]
  });
  assert.equal(created.isError, false, created.payload.error);
  assert.deepEqual(created.payload.team.limits, { maxMessagesPerMember: 64, maxMessageChars: 8000 });
  assert.equal(created.payload.summary.messageCount, 0);

  // A realistic JSON schema handoff survives the round trip untruncated.
  const schema = JSON.stringify({
    type: 'object',
    required: ['sessionId', 'status'],
    properties: {
      sessionId: { type: 'string' },
      status: { enum: ['pending', 'running', 'completed', 'failed'] },
      changedFiles: { type: 'array', items: { type: 'string' } }
    }
  }, null, 2);
  const sent = service.sendTeamMessage({
    teamId: created.payload.teamId, from: 'alpha', to: 'beta', body: schema
  });
  assert.equal(sent.ok, true, sent.error);
  assert.equal(sent.message.body, schema);

  const detail = await callTool(mcp, 'external_team_status', { teamId: created.payload.teamId });
  assert.equal(detail.payload.team.messages[0].body, schema);
  assert.equal(detail.payload.summary.messageCount, 1);

  // The service clamps out-of-range overrides to the new ceilings instead of failing.
  const clamped = await callTool(mcp, 'external_team_create', {
    title: 'Clamped caps',
    tasks: [{ id: 't1', title: 'Only task' }],
    maxMessagesPerMember: 500,
    maxMessageChars: 500_000
  });
  assert.equal(clamped.isError, false, clamped.payload.error);
  assert.deepEqual(clamped.payload.team.limits, { maxMessagesPerMember: 64, maxMessageChars: 8000 });
});

test('external_team_create rejects duplicate ids, unknown dependencies, and cycles over MCP', async t => {
  const dataDir = makeDataDir();
  t.after(() => rmSync(dataDir, { recursive: true, force: true }));
  const service = createExternalAgentService({ dataDir, providerStore: makeProviderStore() });
  const mcp = createExternalAgentMcpServer({ service, dataDir, env: {} });

  const duplicate = await callTool(mcp, 'external_team_create', {
    title: 'Dup', tasks: [{ id: 'a', title: 'A' }, { id: 'a', title: 'A2' }]
  });
  assert.equal(duplicate.isError, true);
  assert.equal(duplicate.payload.code, 'duplicate-task-id');

  const unknown = await callTool(mcp, 'external_team_create', {
    title: 'Unknown', tasks: [{ id: 'a', title: 'A', blockedBy: ['ghost'] }]
  });
  assert.equal(unknown.payload.code, 'unknown-dependency');

  const cyclic = await callTool(mcp, 'external_team_create', {
    title: 'Cycle',
    tasks: [{ id: 'a', title: 'A', blockedBy: ['b'] }, { id: 'b', title: 'B', blockedBy: ['a'] }]
  });
  assert.equal(cyclic.payload.code, 'cyclic-dependency');

  const missingTasks = await callTool(mcp, 'external_team_create', { title: 'Empty' });
  assert.equal(missingTasks.payload.code, 'tasks-required');

  assert.deepEqual((await callTool(mcp, 'external_team_status', {})).payload.teams, []);
});

test('external_team tools respect the disabled Settings state', async t => {
  const dataDir = makeDataDir();
  t.after(() => rmSync(dataDir, { recursive: true, force: true }));
  writeFileSync(join(dataDir, 'settings.json'), JSON.stringify({ enabled: true, externalSubagents: false }), 'utf8');
  const service = createExternalAgentService({ dataDir, providerStore: makeProviderStore() });
  const mcp = createExternalAgentMcpServer({ service, dataDir, env: {} });

  const disabledCreate = await callTool(mcp, 'external_team_create', {
    title: 'Nope', tasks: [{ id: 't1', title: 'A' }]
  });
  assert.equal(disabledCreate.isError, true);
  assert.equal(disabledCreate.payload.code, 'disabled');
  assert.match(disabledCreate.payload.error, /disabled in Settings/);

  // The service-level methods are gated too.
  assert.equal(service.createTeam({ title: 'Nope', tasks: [{ id: 't1', title: 'A' }] }).code, 'disabled');
  assert.equal(service.sendTeamMessage({ teamId: 'team_any', from: 'a', to: 'b', body: 'x' }).code, 'disabled');
  // Read paths stay available so the UI can still show existing teams.
  assert.deepEqual(service.listTeams(), { ok: true, teams: [] });
  assert.equal(service.getTeamStatus({ teamId: 'team_any' }).code, 'team-not-found');
});

test('external_worker_run forwards teamId and memberName and rejects non Direct-API targets', async t => {
  const dataDir = makeDataDir();
  t.after(() => rmSync(dataDir, { recursive: true, force: true }));

  const seen = [];
  const service = createExternalAgentService({
    dataDir,
    providerStore: makeProviderStore(),
    completeAgentTurnFn: async callOpts => {
      seen.push({
        tools: callOpts.tools.map(tool => tool.name),
        system: String(callOpts.system || '')
      });
      return { ok: true, text: 'Worker done.', toolCalls: [] };
    }
  });
  const mcp = createExternalAgentMcpServer({ service, dataDir, env: {} });

  const created = await callTool(mcp, 'external_team_create', {
    title: 'Forwarding', cwd: dataDir, tasks: [{ id: 't1', title: 'Only task' }]
  });
  const teamId = created.payload.teamId;

  const launched = await callTool(mcp, 'external_worker_run', {
    prompt: 'Do the only task',
    cwd: dataDir,
    teamId,
    memberName: 'delta',
    waitMs: 30_000
  });
  assert.equal(launched.payload.ok, true, launched.payload.error);
  assert.equal(launched.payload.teamId, teamId);
  assert.equal(launched.payload.memberName, 'delta');
  assert.equal(seen.length >= 1, true);
  assert.ok(seen[0].tools.includes('team_claim_task'));
  assert.ok(seen[0].tools.includes('team_wait_for_update'));
  assert.ok(seen[0].tools.includes('read_file'));
  assert.match(seen[0].system, new RegExp(`member delta`));
  assert.match(seen[0].system, /team_claim_task/);
  assert.match(seen[0].system, /team_wait_for_update/);

  const sessionDetail = service.getSessionDetail({ sessionId: launched.payload.sessionId });
  assert.equal(sessionDetail.session.teamId, teamId);
  assert.equal(sessionDetail.session.memberName, 'delta');
  const liveStatus = service.getWorkerStatus({ sessionId: launched.payload.sessionId });
  assert.equal(liveStatus.worker.teamId, teamId);
  assert.equal(liveStatus.worker.memberName, 'delta');

  // A follow-up keeps the team linkage from the persisted session record.
  const followUp = await callTool(mcp, 'external_worker_run', {
    sessionId: launched.payload.sessionId,
    prompt: 'Continue',
    cwd: dataDir,
    waitMs: 30_000
  });
  assert.equal(followUp.payload.ok, true, followUp.payload.error);
  assert.equal(followUp.payload.memberName, 'delta');

  // Unknown teams are rejected before a worker starts.
  const unknownTeam = await callTool(mcp, 'external_worker_run', {
    prompt: 'Do work', cwd: dataDir, teamId: 'team_missing', memberName: 'delta'
  });
  assert.equal(unknownTeam.isError, true);
  assert.equal(unknownTeam.payload.code, 'team-not-found');

  const invalidTeam = await callTool(mcp, 'external_worker_run', {
    prompt: 'Do work', cwd: dataDir, teamId: '../nope', memberName: 'delta'
  });
  assert.equal(invalidTeam.payload.code, 'invalid-team-id');

  // Native CLI targets cannot join a shared task team. Model override must be
  // enabled so the explicit codex:: target is not locked back to the Direct-API default.
  writeFileSync(join(dataDir, 'settings.json'), JSON.stringify({
    enabled: true,
    externalSubagents: true,
    externalWorkerTarget: 'prov_team::gpt-team',
    externalPermission: 'workspace-write',
    externalAllowModelOverride: true
  }), 'utf8');
  const nativeService = createExternalAgentService({ dataDir, providerStore: makeProviderStore() });
  const nativeMcp = createExternalAgentMcpServer({ service: nativeService, dataDir, env: {} });
  const nativeTeam = await callTool(nativeMcp, 'external_worker_run', {
    target: 'codex::default', prompt: 'Do work', cwd: dataDir, teamId, memberName: 'epsilon'
  });
  assert.equal(nativeTeam.isError, true);
  assert.equal(nativeTeam.payload.code, 'team-direct-api-only');
  assert.match(nativeTeam.payload.error, /Direct-API/);
  // The team was never mutated by the rejected launch.
  assert.deepEqual(
    nativeService.getTeamStatus({ teamId }).team.members.map(member => member.name),
    ['delta']
  );
  writeFileSync(join(dataDir, 'settings.json'), JSON.stringify({
    enabled: true,
    externalSubagents: true,
    externalWorkerTarget: 'prov_team::gpt-team',
    externalPermission: 'workspace-write'
  }), 'utf8');

  // Without teamId the worker keeps the plain workspace tool list.
  seen.length = 0;
  const plain = await callTool(mcp, 'external_worker_run', {
    prompt: 'Plain work', cwd: dataDir, waitMs: 30_000
  });
  assert.equal(plain.payload.ok, true, plain.payload.error);
  assert.equal(plain.payload.teamId, undefined);
  assert.deepEqual(seen[0].tools, ['list_dir', 'glob_files', 'search_files', 'read_file', 'edit_file', 'write_file']);
  assert.equal(/Shared Task Team protocol/.test(seen[0].system), false);
});

test('a member name defaults from the role slug when teamId is set but memberName is omitted', async t => {
  const dataDir = makeDataDir();
  t.after(() => rmSync(dataDir, { recursive: true, force: true }));
  const seen = [];
  const service = createExternalAgentService({
    dataDir,
    providerStore: makeProviderStore(),
    completeAgentTurnFn: async callOpts => {
      seen.push(String(callOpts.system || ''));
      return { ok: true, text: 'Done.', toolCalls: [] };
    }
  });
  const mcp = createExternalAgentMcpServer({ service, dataDir, env: {} });

  const created = await callTool(mcp, 'external_team_create', {
    title: 'Slug', cwd: dataDir, tasks: [{ id: 't1', title: 'Only task' }]
  });
  const launched = await callTool(mcp, 'external_worker_run', {
    prompt: 'Do it',
    cwd: dataDir,
    role: 'Interface Builder',
    teamId: created.payload.teamId,
    waitMs: 30_000
  });
  assert.equal(launched.payload.ok, true, launched.payload.error);
  assert.equal(launched.payload.memberName, 'Interface-Builder');
  assert.match(seen[0], /as member Interface-Builder/);
  const team = service.getTeamStatus({ teamId: created.payload.teamId });
  assert.deepEqual(team.team.members.map(member => member.name), ['Interface-Builder']);
});

test('the MCP server registers auto-woken workers in backgroundJobs and reopens armed batches', { timeout: 120_000 }, async t => {
  const dataDir = makeDataDir();
  t.after(() => rmSync(dataDir, { recursive: true, force: true }));
  const ws = join(dataDir, 'ws');
  mkdirSync(ws, { recursive: true });

  const created = createExternalAgentService({ dataDir, providerStore: makeProviderStore() })
    .createTeam({
      title: 'Auto wake batch',
      cwd: ws,
      conversationId: 'conv-autowake',
      tasks: [{ id: 't-work', title: 'Work' }]
    });
  const teamId = created.teamId;

  // One stopped teammate whose persisted session the service can cold-resume.
  const wakeTurns = [];
  const service = createExternalAgentService({
    dataDir,
    providerStore: makeProviderStore(),
    completeAgentTurnFn: async callOpts => {
      wakeTurns.push(callOpts.messages.filter(message => message.role === 'assistant').length);
      return { ok: true, text: 'Handled the mailbox message.', toolCalls: [] };
    }
  });
  const worker = await service.runWorker({
    prompt: 'Own t-work.',
    role: 'Backend Engineer',
    cwd: ws,
    permission: 'workspace-write',
    teamId,
    memberName: 'backend-eng'
  });
  assert.equal(worker.ok, true, worker.error);
  assert.equal(wakeTurns.length, 1);

  const mcp = createExternalAgentMcpServer({ service, dataDir, env: {} });
  assert.equal(mcp.backgroundJobs.size, 0, 'the MCP server tracks no job before an auto-wake');

  // Arm a parent `until: "all"` batch that already recorded this teammate as ready.
  createOrUpdateBatch({
    dataDir,
    batchId: 'batch_parent',
    members: [{ sessionId: worker.sessionId, runId: worker.runId }, { sessionId: 'ext_sibling', runId: 'run_sibling' }],
    until: 'all',
    ownerConversationId: 'conv-autowake',
    ownerVerified: true,
    notifyOnComplete: true
  });
  recordBatchMemberResult({
    dataDir, batchId: 'batch_parent', member: { sessionId: worker.sessionId }, status: 'completed', runId: worker.runId
  });
  const armedBefore = readBatch({ dataDir, batchId: 'batch_parent' });
  assert.equal(armedBefore.state, 'armed');
  assert.deepEqual(armedBefore.ready.map(entry => entry.sessionId), [worker.sessionId]);

  // A teammate message cold-resumes the stopped worker through the service.
  const sent = service.sendTeamMessage({
    teamId,
    from: 'verifier',
    to: 'backend-eng',
    taskId: 't-work',
    body: 'The e2e check failed on your module. Re-claim t-work and fix it.'
  });
  assert.equal(sent.ok, true, sent.error);
  assert.equal(sent.recipientWoken, true, sent.recipientWakeReason);
  assert.equal(sent.recipientSessionId, worker.sessionId);

  // The MCP handler put the auto-woken worker back into the armed batch pending set.
  const reopenedBatch = readBatch({ dataDir, batchId: 'batch_parent' });
  assert.equal(reopenedBatch.state, 'armed');
  assert.deepEqual(reopenedBatch.ready, []);
  assert.equal(reopenedBatch.pendingCount, 2);
  assert.deepEqual([...reopenedBatch.pendingSessionIds].sort(), ['ext_sibling', worker.sessionId].sort());
  assert.equal(reopenedBatch.memberRunIds[worker.sessionId], sent.recipientRunId);

  // So the parent's `until: "all"` wake cannot fire while the teammate works.
  const premature = evaluateBatchWakeup({
    dataDir,
    batchId: 'batch_parent',
    memberStatuses: {
      [worker.sessionId]: { sessionId: worker.sessionId, status: 'running', runId: sent.recipientRunId },
      ext_sibling: { sessionId: 'ext_sibling', status: 'completed', runId: 'run_sibling' }
    }
  });
  assert.equal(premature.shouldDispatch, false);
  assert.equal(premature.reason, 'condition-not-met');

  // The auto-woken worker is a real background job with a clean AbortController.
  const job = mcp.backgroundJobs.get(worker.sessionId);
  assert.ok(job, 'the auto-woken worker must be registered in backgroundJobs');
  assert.equal(job.autoWoken, true);
  assert.equal(job.teamId, teamId);
  assert.equal(job.memberName, 'backend-eng');
  assert.equal(job.role, 'Backend Engineer');
  assert.equal(job.runId, sent.recipientRunId);
  assert.ok(job.controller instanceof AbortController);
  assert.equal(job.controller.signal.aborted, false);

  await job.promise;
  assert.equal(job.done, true);
  assert.equal(job.result?.ok, true, job.result?.error);
  assert.equal(wakeTurns.length, 2, 'the auto-woken worker really executed a turn');
  // The terminal result was recorded back onto the armed batch, which then left
  // `armed` exactly once instead of firing while the teammate was still working.
  await new Promise(resolve => setTimeout(resolve, 20));
  const recorded = readBatch({ dataDir, batchId: 'batch_parent' });
  assert.notEqual(recorded.state, 'armed', 'the batch fires after the auto-woken worker finishes');
  assert.equal(
    recorded.ready.find(entry => entry.sessionId === worker.sessionId)?.status,
    'completed'
  );

  await mcp.shutdown({ abortActive: true, graceMs: 0, settleTimeoutMs: 100 });
});

test('MCP shutdown aborts active and late auto-woken workers', { timeout: 5000 }, async t => {
  const dataDir = makeDataDir();
  t.after(() => rmSync(dataDir, { recursive: true, force: true }));
  const cwd = join(dataDir, 'ws');
  mkdirSync(cwd);
  let hold = false;
  let entered;
  const running = new Promise(resolve => { entered = resolve; });
  const service = createExternalAgentService({
    dataDir,
    providerStore: makeProviderStore(),
    completeAgentTurnFn: async ({ signal }) => {
      if (hold) {
        entered();
        await new Promise((resolve, reject) => {
          const timer = setTimeout(resolve, 700);
          const abort = () => {
            clearTimeout(timer);
            reject(signal.reason);
          };
          if (signal.aborted) abort();
          else signal.addEventListener('abort', abort, { once: true });
        });
      }
      return { ok: true, text: 'Done.', toolCalls: [] };
    }
  });
  const { teamId } = service.createTeam({ cwd, title: 'Shutdown', tasks: [{ id: 'work', title: 'Work' }] });
  const first = await service.runWorker({ prompt: 'Work.', cwd, teamId, memberName: 'first' });
  const second = await service.runWorker({ prompt: 'Work.', cwd, teamId, memberName: 'second' });
  assert.ok(first.ok && second.ok);
  const mcp = createExternalAgentMcpServer({ dataDir, service, env: {} });
  hold = true;
  assert.equal(service.sendTeamMessage({ teamId, from: 'reviewer', to: 'first', body: 'Recheck.' }).recipientWoken, true);
  await running;
  const closing = mcp.shutdown({ abortActive: true, graceMs: 20 });
  service.sendTeamMessage({ teamId, from: 'reviewer', to: 'second', body: 'Recheck too.' });
  const firstJob = mcp.backgroundJobs.get(first.sessionId);
  const secondJob = mcp.backgroundJobs.get(second.sessionId);
  await closing;
  assert.equal((await firstJob.promise).status, 'aborted');
  assert.equal((await secondJob.promise).status, 'aborted');
});
