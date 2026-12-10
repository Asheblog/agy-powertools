import { randomBytes } from 'node:crypto';
import {
  closeSync,
  existsSync,
  mkdirSync,
  openSync,
  readdirSync,
  readFileSync,
  unlinkSync
} from 'node:fs';
import { dirname, join } from 'node:path';
import { atomicWriteJson, syncWaitMs } from './atomic-fs.mjs';

/**
 * Shared Task Board (DAG) plus point-to-point mailbox for external workers.
 *
 * Everything here is deliberately file backed and dependency free so the MCP
 * server, the native host and the Powertools UI all read the same state.
 */

export const TEAM_DIR_NAME = 'external-team';
export const TEAMS_DIR_NAME = 'teams';
export const TEAM_RECORD_VERSION = 1;

export const MAX_TEAM_TASKS = 64;
export const MAX_TASK_TITLE_CHARS = 160;
export const MAX_TASK_DESCRIPTION_CHARS = 4000;
export const MAX_TASK_RESULT_CHARS = 2000;
export const MAX_TASK_ERROR_CHARS = 1000;
export const MIN_MESSAGE_BODY_CHARS = 40;
export const MAX_MESSAGE_BODY_CHARS = 8000;
export const MAX_MESSAGES_PER_MEMBER = 64;
export const MAX_TEAM_MESSAGES = 512;
export const DEFAULT_WAIT_UPDATE_MS = 30_000;
export const MAX_WAIT_UPDATE_MS = 120_000;
export const WAIT_POLL_MS = 200;
export const MIN_WAIT_UPDATE_MS = 500;
export const MAX_SAFE_ID_CHARS = 64;
export const MAX_TEAM_TITLE_CHARS = 160;
export const MAX_TEAM_GOAL_CHARS = 2000;
export const MAX_WRITE_SCOPE_CHARS = 200;
export const MAX_RECENT_TEAM_MESSAGES = 20;
export const MAX_INBOX_MESSAGES = 20;
export const LOCK_TIMEOUT_MS = 2_500;
/**
 * Hard ceiling on how many times the host may cold-resume one teammate in place
 * for mailbox traffic. The cap keeps a ping-pong of "FYI" notes from turning into
 * an unbounded respawn loop.
 */
export const MAX_AUTO_WAKES_PER_MEMBER = 4;

export const TASK_STATUSES = Object.freeze(['pending', 'in_progress', 'completed', 'failed']);
export const MEMBER_STATUSES = Object.freeze(['running', 'completed', 'failed', 'aborted', 'idle']);
export const TEAM_STATUSES = Object.freeze(['active', 'completed', 'failed', 'archived']);

const SAFE_ID_RE = /^[A-Za-z0-9][A-Za-z0-9_-]{0,63}$/;
const WINDOWS_DEVICE_NAME_RE = /^(?:CON|PRN|AUX|NUL|COM[1-9]|LPT[1-9])$/i;
const BROADCAST_TARGETS = new Set(['*', 'all', 'everyone', 'broadcast', 'team']);

function nowValue(now) {
  if (typeof now === 'function') {
    const value = Number(now());
    return Number.isFinite(value) ? value : Date.now();
  }
  if (typeof now === 'number' && Number.isFinite(now)) return now;
  return Date.now();
}

function failure(code, error, extra = {}) {
  return { ok: false, code, error, ...extra };
}

function truncate(value, maxChars) {
  const text = typeof value === 'string' ? value : '';
  if (!text) return '';
  return text.length > maxChars ? text.slice(0, maxChars) : text;
}

function clampInt(raw, min, max, fallback) {
  const num = Number(raw);
  if (!Number.isFinite(num)) return fallback;
  return Math.min(max, Math.max(min, Math.floor(num)));
}

function uniqueStrings(list, maxItemChars, maxItems = 64) {
  if (!Array.isArray(list)) return [];
  const out = [];
  for (const item of list) {
    if (typeof item !== 'string') continue;
    const clean = truncate(item.trim(), maxItemChars);
    if (!clean || out.includes(clean)) continue;
    out.push(clean);
    if (out.length >= maxItems) break;
  }
  return out;
}

export function normalizeSafeTeamId(raw) {
  const clean = normalizeSafeMemberName(raw);
  return WINDOWS_DEVICE_NAME_RE.test(clean) ? '' : clean;
}

export function normalizeSafeTaskId(raw) {
  return normalizeSafeMemberName(raw);
}

export function normalizeSafeMemberName(raw) {
  if (typeof raw !== 'string') return '';
  const clean = raw.trim();
  if (!clean || clean.startsWith('-') || clean.length > MAX_SAFE_ID_CHARS) return '';
  if (clean.includes('..') || clean.includes('/') || clean.includes('\\')) return '';
  return SAFE_ID_RE.test(clean) ? clean : '';
}

export function isBroadcastTarget(raw) {
  if (typeof raw !== 'string') return false;
  return BROADCAST_TARGETS.has(raw.trim().toLowerCase());
}

export function normalizeTeamConversationId(raw) {
  return normalizeSafeMemberName(raw);
}

export function allocateTeamId() {
  return `team_${randomBytes(6).toString('hex')}`;
}

export function teamsRootDir(dataDir) {
  return join(dataDir, TEAM_DIR_NAME, TEAMS_DIR_NAME);
}

export function teamFilePath(dataDir, teamId) {
  const clean = normalizeSafeTeamId(teamId);
  if (!clean) return '';
  return join(teamsRootDir(dataDir), `${clean}.json`);
}

export function teamLockPath(dataDir, teamId) {
  const clean = normalizeSafeTeamId(teamId);
  if (!clean) return '';
  return join(teamsRootDir(dataDir), `${clean}.lock`);
}

function withFileLock(lockPath, fn) {
  mkdirSync(dirname(lockPath), { recursive: true });
  const deadline = performance.now() + LOCK_TIMEOUT_MS;
  let attempt = 0;

  while (performance.now() < deadline) {
    let fd;
    try {
      fd = openSync(lockPath, 'wx', 0o600);
    } catch (err) {
      if (err.code !== 'EEXIST') throw err;
      attempt += 1;
      syncWaitMs(Math.min(25, 5 + attempt * 3));
      continue;
    }
    try {
      return fn();
    } finally {
      closeSync(fd);
      unlinkSync(lockPath);
    }
  }
  // Age alone does not distinguish an abandoned lock from a paused writer.
  return failure('team-lock-busy', 'The team board is locked by another writer');
}

function readTeamUnlocked(filePath) {
  if (!filePath || !existsSync(filePath)) return null;
  try {
    const parsed = JSON.parse(readFileSync(filePath, 'utf8'));
    if (!parsed || typeof parsed !== 'object') return null;
    if (typeof parsed.teamId !== 'string' || !Array.isArray(parsed.tasks)) return null;
    return parsed;
  } catch {
    return null;
  }
}

function writeTeamUnlocked(filePath, team) {
  atomicWriteJson(filePath, team, { mode: 0o600, pretty: false });
}

function taskStatusMap(tasks) {
  const map = new Map();
  for (const task of tasks) {
    if (task && typeof task.id === 'string') map.set(task.id, task.status);
  }
  return map;
}

/**
 * Adds derived readiness flags without mutating the stored tasks.
 */
export function annotateTaskReadiness(tasks) {
  const list = Array.isArray(tasks) ? tasks : [];
  const statuses = taskStatusMap(list);
  const failed = new Set(list.filter(task => task.status === 'failed').map(task => task.id));
  for (let changed = true; changed;) {
    changed = false;
    for (const task of list) {
      if (task.status !== 'pending' || failed.has(task.id)) continue;
      if (task.blockedBy?.some(id => failed.has(id))) {
        failed.add(task.id);
        changed = true;
      }
    }
  }
  return list.map(task => {
    const blockedBy = Array.isArray(task.blockedBy) ? [...task.blockedBy] : [];
    const writeScopes = Array.isArray(task.writeScopes) ? [...task.writeScopes] : [];
    const isPending = task.status === 'pending';
    const allDepsCompleted = blockedBy.every(id => statuses.get(id) === 'completed');
    return {
      ...task,
      blockedBy,
      writeScopes,
      ready: isPending && allDepsCompleted,
      blockedByFailed: isPending && failed.has(task.id)
    };
  });
}

export function countUnreadMessages(team, memberName = '') {
  const messages = Array.isArray(team?.messages) ? team.messages : [];
  const target = normalizeSafeMemberName(memberName);
  return messages.filter(msg => !msg.readAt && (!target || msg.to === target)).length;
}

export function summarizeTeam(team) {
  const source = team && typeof team === 'object' ? team : {};
  const tasks = annotateTaskReadiness(Array.isArray(source.tasks) ? source.tasks : []);
  const members = Array.isArray(source.members) ? source.members : [];
  const messages = Array.isArray(source.messages) ? source.messages : [];
  let ready = 0;
  let blocked = 0;
  let inProgress = 0;
  let completed = 0;
  let failed = 0;
  let pending = 0;
  for (const task of tasks) {
    if (task.status === 'pending') {
      pending += 1;
      if (task.ready) ready += 1;
      else if (!task.blockedByFailed) blocked += 1;
    } else if (task.status === 'in_progress') {
      inProgress += 1;
    } else if (task.status === 'completed') {
      completed += 1;
    } else if (task.status === 'failed') {
      failed += 1;
    }
  }
  return {
    totalTasks: tasks.length,
    pending,
    ready,
    blocked,
    inProgress,
    completed,
    failed,
    memberCount: members.length,
    runningMembers: members.filter(member => member.status === 'running').length,
    messageCount: messages.length,
    unreadCount: messages.filter(msg => !msg.readAt).length
  };
}

function normalizeLimitOverrides(limits = {}) {
  const source = limits && typeof limits === 'object' ? limits : {};
  return {
    maxMessagesPerMember: clampInt(source.maxMessagesPerMember, 1, MAX_MESSAGES_PER_MEMBER, MAX_MESSAGES_PER_MEMBER),
    maxMessageChars: clampInt(source.maxMessageChars, MIN_MESSAGE_BODY_CHARS, MAX_MESSAGE_BODY_CHARS, MAX_MESSAGE_BODY_CHARS)
  };
}

function makeTaskRecord(input, nowMs) {
  const id = normalizeSafeTaskId(input?.id);
  return {
    id,
    title: truncate(typeof input?.title === 'string' ? input.title.trim() : '', MAX_TASK_TITLE_CHARS),
    description: truncate(typeof input?.description === 'string' ? input.description.trim() : '', MAX_TASK_DESCRIPTION_CHARS),
    status: 'pending',
    blockedBy: uniqueStrings(input?.blockedBy, MAX_SAFE_ID_CHARS),
    writeScopes: uniqueStrings(input?.writeScopes, MAX_WRITE_SCOPE_CHARS),
    assignedTo: normalizeSafeMemberName(input?.assignedTo),
    owner: null,
    ownerSessionId: null,
    version: 0,
    resultSummary: '',
    error: '',
    createdAt: nowMs,
    updatedAt: nowMs,
    startedAt: null,
    completedAt: null
  };
}

function findDependencyCycle(tasks) {
  const byId = new Map(tasks.map(task => [task.id, task]));
  const color = new Map(tasks.map(task => [task.id, 0]));
  const path = [];
  const visit = id => {
    const state = color.get(id);
    if (state === 2) return '';
    if (state === 1) return id;
    color.set(id, 1);
    path.push(id);
    for (const dep of byId.get(id)?.blockedBy || []) {
      const hit = visit(dep);
      if (hit) return hit;
    }
    path.pop();
    color.set(id, 2);
    return '';
  };
  for (const task of tasks) {
    const hit = visit(task.id);
    if (hit) return hit;
  }
  return '';
}

function normalizeMemberRecord(raw) {
  if (!raw || typeof raw !== 'object') return null;
  const name = normalizeSafeMemberName(raw.name);
  if (!name) return null;
  const status = MEMBER_STATUSES.includes(raw.status) ? raw.status : 'idle';
  return {
    name,
    sessionId: typeof raw.sessionId === 'string' ? raw.sessionId : '',
    role: typeof raw.role === 'string' ? raw.role : '',
    status,
    sentCount: Number.isFinite(raw.sentCount) ? Math.max(0, Math.floor(raw.sentCount)) : 0,
    autoWakeCount: Number.isFinite(Number(raw.autoWakeCount)) ? Math.max(0, Math.floor(Number(raw.autoWakeCount))) : 0,
    joinedAt: Number(raw.joinedAt) || 0,
    updatedAt: Number(raw.updatedAt) || 0
  };
}

function upsertMember(team, memberName, patch, nowMs) {
  const name = normalizeSafeMemberName(memberName);
  if (!name) return null;
  if (!Array.isArray(team.members)) team.members = [];
  let member = team.members.find(entry => entry?.name === name);
  if (!member) {
    member = {
      name,
      sessionId: '',
      role: '',
      status: 'idle',
      sentCount: 0,
      autoWakeCount: 0,
      joinedAt: nowMs,
      updatedAt: nowMs
    };
    team.members.push(member);
  }
  const normalized = normalizeMemberRecord(member);
  if (normalized) {
    Object.assign(member, normalized);
  }
  if (patch && typeof patch === 'object') {
    for (const [key, value] of Object.entries(patch)) {
      if (value === undefined) continue;
      member[key] = value;
    }
  }
  member.updatedAt = nowMs;
  if (!member.joinedAt) member.joinedAt = nowMs;
  if (!MEMBER_STATUSES.includes(member.status)) member.status = 'idle';
  return member;
}

function isTaskOwnedBy(task, memberName, sessionId) {
  if (!task) return false;
  const ownerName = normalizeSafeMemberName(task.owner);
  const ownerSession = typeof task.ownerSessionId === 'string' ? task.ownerSessionId : '';
  const cleanSession = typeof sessionId === 'string' ? sessionId.trim() : '';
  return ownerName === memberName && ownerSession === cleanSession;
}

function failMemberClaims(team, memberName, sessionId, error, nowMs) {
  const failedTaskIds = [];
  for (const task of team.tasks) {
    if (task.status !== 'in_progress' || !isTaskOwnedBy(task, memberName, sessionId)) continue;
    task.status = 'failed';
    task.error = truncate(error, MAX_TASK_ERROR_CHARS);
    task.completedAt = nowMs;
    task.updatedAt = nowMs;
    task.version += 1;
    failedTaskIds.push(task.id);
  }
  return failedTaskIds;
}

function memberProcessExited(member) {
  if (member.status !== 'running' || !member.runId || !Number.isInteger(member.pid) || member.pid <= 0) return false;
  try {
    process.kill(member.pid, 0);
    return false;
  } catch (err) {
    return err.code === 'ESRCH';
  }
}

function readCurrentTeam(dataDir, teamId) {
  const team = readTeamUnlocked(teamFilePath(dataDir, teamId));
  if (!team?.members?.some(memberProcessExited)) return { ok: true, team };
  return mutateTeam(dataDir, teamId, current => ({ ok: true, team: current }));
}

function hasLiveWork(tasks) {
  const annotated = annotateTaskReadiness(tasks);
  return annotated.some(task => {
    if (task.status === 'in_progress') return true;
    if (task.status !== 'pending') return false;
    if (task.ready) return true;
    return !task.blockedByFailed;
  });
}

/**
 * Recomputes the team status from task progress.
 */
function refreshTeamStatus(team) {
  const tasks = Array.isArray(team.tasks) ? team.tasks : [];
  if (!tasks.length) return team.status;
  if (tasks.every(task => task.status === 'completed')) {
    team.status = 'completed';
    return team.status;
  }
  if (!hasLiveWork(tasks)) {
    team.status = 'failed';
    return team.status;
  }
  if (team.status !== 'archived') team.status = 'active';
  return team.status;
}

/**
 * Public alias used by crash recovery callers: recomputes the derived team
 * status from current task progress.
 */
export function recomputeTeamStatus(team) {
  return refreshTeamStatus(team);
}

function makeTeamEnvelope({ teamId, title, goal, conversationId, cwd, limits }, nowMs) {
  return {
    version: TEAM_RECORD_VERSION,
    teamId,
    title: truncate(typeof title === 'string' ? title.trim() : '', MAX_TEAM_TITLE_CHARS),
    goal: truncate(typeof goal === 'string' ? goal.trim() : '', MAX_TEAM_GOAL_CHARS),
    conversationId: normalizeTeamConversationId(conversationId),
    cwd: typeof cwd === 'string' ? cwd.trim() : '',
    status: 'active',
    createdAt: nowMs,
    updatedAt: nowMs,
    limits: normalizeLimitOverrides(limits),
    members: [],
    tasks: [],
    messages: [],
    nextMessageSeq: 1
  };
}

export function createTeam({
  dataDir,
  teamId = '',
  title = '',
  goal = '',
  conversationId = '',
  cwd = '',
  tasks = [],
  limits = {},
  now = Date.now
} = {}) {
  const cleanTeamId = teamId === undefined || teamId === null || teamId === '' ? allocateTeamId() : normalizeSafeTeamId(teamId);
  if (!cleanTeamId) return failure('invalid-team-id', 'teamId must be 1..64 characters of letters, digits, dash, or underscore');
  const cleanTitle = truncate(typeof title === 'string' ? title.trim() : '', MAX_TEAM_TITLE_CHARS);
  if (!cleanTitle) return failure('title-required', 'Team title must be a non-empty string');
  if (!Array.isArray(tasks) || tasks.length === 0) {
    return failure('tasks-required', 'Provide at least one task for the shared task board');
  }
  if (tasks.length > MAX_TEAM_TASKS) {
    return failure('too-many-tasks', `A team may define at most ${MAX_TEAM_TASKS} tasks`);
  }

  const nowMs = nowValue(now);
  const records = [];
  const seen = new Set();
  for (const raw of tasks) {
    const taskId = normalizeSafeTaskId(raw?.id);
    if (!taskId) {
      return failure('invalid-task-id', 'Every task needs an id of letters, digits, dash, or underscore (max 64).');
    }
    if (seen.has(taskId)) return failure('duplicate-task-id', `Duplicate task id: ${taskId}`);
    seen.add(taskId);
    const record = makeTaskRecord({ ...raw, id: taskId }, nowMs);
    if (!record.title) return failure('task-title-required', `Task ${taskId} needs a non-empty title`);
    records.push(record);
  }

  for (const record of records) {
    for (const dep of record.blockedBy) {
      if (!seen.has(dep)) {
        return failure('unknown-dependency', `Task ${record.id} depends on unknown task ${dep}`);
      }
      if (dep === record.id) {
        return failure('cyclic-dependency', `Task ${record.id} depends on itself`);
      }
    }
  }

  const cycleAt = findDependencyCycle(records);
  if (cycleAt) {
    return failure('cyclic-dependency', `Circular blockedBy dependency detected through task ${cycleAt}`);
  }

  const filePath = teamFilePath(dataDir, cleanTeamId);
  if (!filePath) return failure('invalid-team-id', 'Invalid teamId format');

  const outcome = withFileLock(teamLockPath(dataDir, cleanTeamId), () => {
    if (readTeamUnlocked(filePath)) {
      return failure('team-exists', `Team ${cleanTeamId} already exists`, { teamId: cleanTeamId });
    }
    const team = makeTeamEnvelope({
      teamId: cleanTeamId, title: cleanTitle, goal, conversationId, cwd, limits
    }, nowMs);
    team.tasks = records;
    writeTeamUnlocked(filePath, team);
    return { ok: true, teamId: cleanTeamId, team, summary: summarizeTeam(team) };
  });
  return outcome;
}

export function getTeam({ dataDir, teamId } = {}) {
  const cleanTeamId = normalizeSafeTeamId(teamId);
  if (!cleanTeamId) return failure('invalid-team-id', 'teamId must be 1..64 characters of letters, digits, dash, or underscore');
  const current = readCurrentTeam(dataDir, cleanTeamId);
  if (!current.ok) return current;
  const { team } = current;
  if (!team) return failure('team-not-found', `Team not found: ${cleanTeamId}`, { teamId: cleanTeamId });
  const annotated = {
    ...team,
    tasks: annotateTaskReadiness(team.tasks),
    members: (Array.isArray(team.members) ? team.members : []).map(normalizeMemberRecord).filter(Boolean),
    messages: Array.isArray(team.messages) ? team.messages : []
  };
  return { ok: true, teamId: cleanTeamId, team: annotated, summary: summarizeTeam(team) };
}

export function listTeams({ dataDir, conversationId = '', includeUnscoped = false, limit } = {}) {
  const dir = teamsRootDir(dataDir);
  const max = clampInt(limit, 1, 200, 50);
  const filterConversation = normalizeTeamConversationId(conversationId);
  let names = [];
  try {
    names = readdirSync(dir);
  } catch {
    return { ok: true, teams: [] };
  }
  const out = [];
  for (const name of names) {
    if (!name.endsWith('.json')) continue;
    const teamId = normalizeSafeTeamId(name.slice(0, -5));
    if (!teamId) continue;
    const { team } = readCurrentTeam(dataDir, teamId);
    if (!team) continue;
    if (filterConversation) {
      const teamConversation = normalizeTeamConversationId(team.conversationId);
      // includeUnscoped widens the filter to teams without an owning conversation,
      // never to teams that belong to a different conversation.
      if (teamConversation) {
        if (teamConversation !== filterConversation) continue;
      } else if (includeUnscoped !== true) {
        continue;
      }
    }
    const messages = Array.isArray(team.messages) ? team.messages : [];
    out.push({
      teamId,
      title: typeof team.title === 'string' ? team.title : '',
      goal: typeof team.goal === 'string' ? team.goal : '',
      conversationId: normalizeTeamConversationId(team.conversationId),
      cwd: typeof team.cwd === 'string' ? team.cwd : '',
      status: TEAM_STATUSES.includes(team.status) ? team.status : 'active',
      createdAt: Number(team.createdAt) || 0,
      updatedAt: Number(team.updatedAt) || 0,
      limits: normalizeLimitOverrides(team.limits),
      summary: summarizeTeam(team),
      members: (Array.isArray(team.members) ? team.members : []).map(normalizeMemberRecord).filter(Boolean),
      tasks: annotateTaskReadiness(team.tasks),
      recentMessages: messages.slice(-MAX_RECENT_TEAM_MESSAGES)
    });
  }
  out.sort((a, b) => (b.updatedAt - a.updatedAt) || a.teamId.localeCompare(b.teamId));
  return { ok: true, teams: out.slice(0, max) };
}

export function deleteTeam({ dataDir, teamId } = {}) {
  const cleanTeamId = normalizeSafeTeamId(teamId);
  if (!cleanTeamId) return failure('invalid-team-id', 'teamId must be 1..64 characters of letters, digits, dash, or underscore');
  const filePath = teamFilePath(dataDir, cleanTeamId);
  const lockPath = teamLockPath(dataDir, cleanTeamId);
  return withFileLock(lockPath, () => {
    const team = readTeamUnlocked(filePath);
    if (team?.members?.some(member => member.status === 'running' && member.runId && !memberProcessExited(member))) {
      return failure('team-active', 'Stop the running team members before deleting the board');
    }
    const deleted = existsSync(filePath);
    if (deleted) unlinkSync(filePath);
    return { ok: true, teamId: cleanTeamId, deleted };
  });
}

function mutateTeam(dataDir, teamId, mutator) {
  const cleanTeamId = normalizeSafeTeamId(teamId);
  if (!cleanTeamId) return failure('invalid-team-id', 'teamId must be 1..64 characters of letters, digits, dash, or underscore');
  const filePath = teamFilePath(dataDir, cleanTeamId);
  if (!filePath) return failure('invalid-team-id', 'Invalid teamId format');
  return withFileLock(teamLockPath(dataDir, cleanTeamId), () => {
    const team = readTeamUnlocked(filePath);
    if (!team) return failure('team-not-found', `Team not found: ${cleanTeamId}`, { teamId: cleanTeamId });
    const exited = (team.members || []).filter(memberProcessExited);
    if (exited.length) {
      const nowMs = Date.now();
      for (const member of exited) {
        failMemberClaims(team, member.name, member.sessionId, 'Worker host process exited before completing the task', nowMs);
        member.status = 'failed';
        member.updatedAt = nowMs;
      }
      team.updatedAt = nowMs;
      refreshTeamStatus(team);
      writeTeamUnlocked(filePath, team);
    }
    return mutator(team, filePath);
  });
}

export function registerTeamMember({
  dataDir,
  teamId,
  memberName,
  sessionId = '',
  runId = '',
  role = '',
  status = 'running',
  autoWake = null,
  now = Date.now
} = {}) {
  const cleanName = normalizeSafeMemberName(memberName);
  if (!cleanName) return failure('invalid-member-name', 'memberName must be 1..64 characters of letters, digits, dash, or underscore');
  const desiredStatus = MEMBER_STATUSES.includes(status) ? status : 'running';
  const cleanSessionId = typeof sessionId === 'string' ? sessionId.trim() : '';
  const nowMs = nowValue(now);
  if (autoWake !== undefined && autoWake !== null && (typeof autoWake !== 'object' || Array.isArray(autoWake))) {
    return failure('invalid-auto-wake', 'autoWake must be an object such as { previousRunId }');
  }
  const wakeRequest = autoWake && typeof autoWake === 'object' ? autoWake : null;
  const previousRunId = typeof wakeRequest?.previousRunId === 'string' ? wakeRequest.previousRunId.trim() : '';
  // A cold resume of a genuinely interrupted run reuses the normal crash
  // recovery sweep, which also reopens in-progress claims; a clean hand-off only
  // reopens failed work.
  const wakeIncludeInProgress = wakeRequest?.includeInProgress === true;
  return mutateTeam(dataDir, teamId, (team, filePath) => {
    if (autoWake) {
      // Cold-resume path: a stopped teammate is woken in place by a mailbox
      // message. Every guard and the budget charge happen under the team lock so
      // two senders that raced past their live-status checks cannot both win.
      const existing = team.members.find(entry => entry.name === cleanName);
      if (!existing) {
        return failure('member-not-found', `Team member not found: ${cleanName}`, { teamId: team.teamId, memberName: cleanName });
      }
      if (!cleanSessionId || existing.sessionId !== cleanSessionId) {
        return failure('team-member-run-mismatch', 'This session no longer owns the team member', {
          teamId: team.teamId, memberName: cleanName, sessionId: cleanSessionId
        });
      }
      if (existing.status === 'aborted') {
        return failure('auto-wake-aborted', `${cleanName} was stopped by the user and must not be resumed`, {
          teamId: team.teamId, memberName: cleanName
        });
      }
      if (existing.status === 'running') {
        return failure('team-member-busy', 'A worker with this team member name is already running');
      }
      // Compare-and-swap on the run the sender observed. A second sender whose
      // snapshot predates the winner's finished run must not wake the member
      // again just because the winner has meanwhile completed.
      if ((existing.runId || '') !== previousRunId) {
        return failure('team-member-run-mismatch', 'The team member moved to another run after this message was queued', {
          teamId: team.teamId, memberName: cleanName, expectedRunId: previousRunId, runId: existing.runId || ''
        });
      }
      const cleanRunId = normalizeSafeTaskId(runId);
      if (!cleanRunId) {
        return failure('invalid-run-id', 'A cold-resumed worker needs the new run id');
      }
      const currentCount = Number(existing.autoWakeCount) || 0;
      if (currentCount >= MAX_AUTO_WAKES_PER_MEMBER) {
        return {
          ok: false,
          code: 'auto-wake-limit',
          error: `${cleanName} already used ${currentCount} of ${MAX_AUTO_WAKES_PER_MEMBER} automatic wakeups`,
          teamId: team.teamId,
          memberName: cleanName,
          autoWakeCount: currentCount,
          maxAutoWakes: MAX_AUTO_WAKES_PER_MEMBER
        };
      }
      const { reopenedTaskIds } = reopenOwnedTasksUnlocked(team, {
        allFailed: false,
        includeInProgress: wakeIncludeInProgress,
        memberName: cleanName,
        sessionId: cleanSessionId
      }, nowMs);
      const member = upsertMember(team, cleanName, {
        status: 'running',
        runId: cleanRunId,
        pid: process.pid,
        ...(typeof role === 'string' && role.trim() ? { role: truncate(role.trim(), 80) } : {})
      }, nowMs);
      member.autoWakeCount = currentCount + 1;
      member.updatedAt = nowMs;
      team.updatedAt = nowMs;
      refreshTeamStatus(team);
      writeTeamUnlocked(filePath, team);
      return {
        ok: true,
        teamId: team.teamId,
        member,
        autoWakeCount: member.autoWakeCount,
        reopenedTaskIds,
        teamStatus: team.status,
        summary: summarizeTeam(team)
      };
    }
    const current = team.members.find(entry => entry.name === cleanName);
    if (current?.runId && current.status === 'running') {
      return failure('team-member-busy', 'A worker with this team member name is already running');
    }
    const member = upsertMember(team, cleanName, {
      status: desiredStatus,
      ...(runId ? { runId, pid: process.pid } : {}),
      ...(cleanSessionId ? { sessionId: cleanSessionId } : {}),
      ...(typeof role === 'string' && role.trim() ? { role: truncate(role.trim(), 80) } : {})
    }, nowMs);
    team.updatedAt = nowMs;
    writeTeamUnlocked(filePath, team);
    return { ok: true, teamId: team.teamId, member, summary: summarizeTeam(team) };
  });
}

export function updateTeamMemberStatus({
  dataDir,
  teamId,
  memberName,
  sessionId = '',
  runId = '',
  status = 'completed',
  failOwnedInProgressTasks = false,
  errorMessage = '',
  now = Date.now
} = {}) {
  const cleanName = normalizeSafeMemberName(memberName);
  if (!cleanName) return failure('invalid-member-name', 'memberName must be 1..64 characters of letters, digits, dash, or underscore');
  const desiredStatus = MEMBER_STATUSES.includes(status) ? status : 'completed';
  const nowMs = nowValue(now);
  return mutateTeam(dataDir, teamId, (team, filePath) => {
    const current = team.members.find(entry => entry.name === cleanName);
    if ((current?.runId && (current.runId !== runId || current.sessionId !== sessionId))
      || (current?.sessionId && sessionId && current.sessionId !== sessionId)) {
      return failure('team-member-run-mismatch', 'This run no longer owns the team member');
    }
    const member = upsertMember(team, cleanName, {
      status: desiredStatus,
      ...(typeof sessionId === 'string' && sessionId.trim() ? { sessionId: sessionId.trim() } : {})
    }, nowMs);
    const failedTaskIds = failOwnedInProgressTasks
      ? failMemberClaims(team, cleanName, sessionId, errorMessage || 'Worker stopped before completing this task', nowMs)
      : [];
    team.updatedAt = nowMs;
    refreshTeamStatus(team);
    writeTeamUnlocked(filePath, team);
    return {
      ok: true,
      teamId: team.teamId,
      member,
      failedTaskIds,
      teamStatus: team.status,
      summary: summarizeTeam(team)
    };
  });
}

/**
 * Crash recovery: reopens failed (and optionally still running) tasks so a
 * respawned or resumed worker can claim its interrupted work again instead of
 * being deadlocked by a board that already gave up.
 *
 * The board never silently reopens completed work: only `failed` tasks (and
 * `in_progress` ones when `includeInProgress` is set) become claimable again.
 */
export function reopenTeamTasks({
  dataDir,
  teamId,
  taskIds = [],
  allFailed = true,
  includeInProgress = false,
  ownedByMember = '',
  ownedBySessionId = '',
  ownedByRunId = '',
  now = Date.now
} = {}) {
  const cleanTeamId = normalizeSafeTeamId(teamId);
  if (!cleanTeamId) return failure('invalid-team-id', 'teamId must be 1..64 characters of letters, digits, dash, or underscore');
  if (!Array.isArray(taskIds)) return failure('invalid-task-ids', 'taskIds must be an array');
  const requested = taskIds;
  const requestedIds = [];
  for (const raw of requested) {
    if (typeof raw !== 'string' || !raw.trim()) {
      return failure('invalid-task-id', 'taskIds must contain task ids of letters, digits, dash, or underscore');
    }
    const cleanTaskId = normalizeSafeTaskId(raw);
    if (!cleanTaskId) {
      return failure('invalid-task-id', `Invalid task id: ${raw}`);
    }
    if (!requestedIds.includes(cleanTaskId)) requestedIds.push(cleanTaskId);
  }
  const requestedSet = new Set(requestedIds);
  const cleanMember = normalizeSafeMemberName(ownedByMember);
  const cleanSid = typeof ownedBySessionId === 'string' ? ownedBySessionId.trim() : '';
  const nowMs = nowValue(now);

  return mutateTeam(dataDir, cleanTeamId, (team, filePath) => {
    const tasks = Array.isArray(team.tasks) ? team.tasks : [];
    const members = Array.isArray(team.members) ? team.members : [];
    const current = cleanMember && members.find(member => member.name === cleanMember);
    if (ownedByRunId && current?.runId && (current.runId !== ownedByRunId || current.sessionId !== cleanSid)) {
      return failure('team-member-run-mismatch', 'This run no longer owns the team member');
    }
    for (const id of requestedSet) {
      if (!tasks.some(task => task?.id === id)) {
        return failure('task-not-found', `Task not found: ${id}`, { teamId: cleanTeamId, taskId: id });
      }
    }

    const { reopenedTaskIds } = reopenOwnedTasksUnlocked(team, {
      requestedIds,
      allFailed,
      includeInProgress,
      memberName: cleanMember,
      sessionId: cleanSid
    }, nowMs);

    if (reopenedTaskIds.length > 0) {
      team.updatedAt = nowMs;
      refreshTeamStatus(team);
      writeTeamUnlocked(filePath, team);
    }
    return {
      ok: true,
      teamId: cleanTeamId,
      reopenedTaskIds,
      team: { ...team, tasks: annotateTaskReadiness(team.tasks), members: members.map(normalizeMemberRecord) },
      summary: summarizeTeam(team)
    };
  });
}

/**
 * Reopens the failed (and optionally in-progress) tasks a member owns directly on
 * an already-locked team record. Shared by reopenTeamTasks and the atomic
 * cold-resume registration so both paths reopen exactly the same work.
 */
function reopenOwnedTasksUnlocked(team, {
  requestedIds = [],
  allFailed = true,
  includeInProgress = false,
  memberName = '',
  sessionId = ''
} = {}, nowMs) {
  const requestedSet = new Set(requestedIds);
  const cleanMember = normalizeSafeMemberName(memberName);
  const cleanSid = typeof sessionId === 'string' ? sessionId.trim() : '';
  const reopenInProgress = includeInProgress === true;
  const tasks = Array.isArray(team.tasks) ? team.tasks : [];
  const members = Array.isArray(team.members) ? team.members : [];
  const reopenedTaskIds = [];
  const affectedMembers = new Map();
  for (const task of tasks) {
    if (!task || typeof task.id !== 'string') continue;
    const statusMatches = task.status === 'failed' || (reopenInProgress && task.status === 'in_progress');
    if (!statusMatches) continue;
    if (requestedSet.size === 0 && allFailed !== true && !cleanMember && !cleanSid) continue;
    if (requestedSet.size > 0 && !requestedSet.has(task.id)) continue;
    if (cleanMember || cleanSid) {
      // Ownership check: a task claimed without a recorded owner session id still
      // belongs to that member's run, so the strict matcher is paired with a
      // partial fallback that keeps crash recovery from silently skipping work.
      const ownerName = normalizeSafeMemberName(task.owner);
      const ownerSession = typeof task.ownerSessionId === 'string' ? task.ownerSessionId : '';
      const nameMatches = !cleanMember || ownerName === cleanMember;
      const sessionMatches = !cleanSid || ownerSession === cleanSid || (!ownerSession && Boolean(cleanMember));
      if (!nameMatches || !sessionMatches) continue;
    }
    if (task.owner) {
      const sessions = affectedMembers.get(task.owner) ?? new Set();
      sessions.add(task.ownerSessionId);
      affectedMembers.set(task.owner, sessions);
    }
    task.status = 'pending';
    task.owner = null;
    task.ownerSessionId = null;
    task.error = '';
    task.startedAt = null;
    task.completedAt = null;
    task.version = (Number(task.version) || 1) + 1;
    task.updatedAt = nowMs;
    reopenedTaskIds.push(task.id);
  }

  for (const member of members) {
    if (!member || (member.status !== 'failed' && member.status !== 'aborted')) continue;
    const sessions = affectedMembers.get(member.name);
    if (!sessions || (!sessions.has(member.sessionId) && !sessions.has(null))) continue;
    const stillRunningWork = tasks.some(task => task?.status === 'in_progress'
      && normalizeSafeMemberName(task.owner) === normalizeSafeMemberName(member.name));
    if (stillRunningWork) continue;
    member.status = 'idle';
    member.updatedAt = nowMs;
  }

  return { reopenedTaskIds };
}

function pickReadyTask(tasks, memberName) {
  const ready = tasks.filter(task => task.status === 'pending'
    && task.blockedBy.every(depId => tasks.find(entry => entry.id === depId)?.status === 'completed'));
  if (!ready.length) return null;
  const mine = ready.find(task => task.assignedTo && task.assignedTo === memberName);
  if (mine) return mine;
  const unassigned = ready.find(task => !task.assignedTo);
  return unassigned || null;
}

export function claimTeamTask({
  dataDir,
  teamId,
  memberName,
  sessionId = '',
  taskId = '',
  expectedVersion,
  now = Date.now
} = {}) {
  const cleanName = normalizeSafeMemberName(memberName);
  if (!cleanName) return failure('invalid-member-name', 'memberName must be 1..64 characters of letters, digits, dash, or underscore');
  const cleanSessionId = typeof sessionId === 'string' ? sessionId.trim() : '';
  const requestedTaskId = typeof taskId === 'string' && taskId.trim() ? normalizeSafeTaskId(taskId) : '';
  if (taskId && !requestedTaskId) return failure('invalid-task-id', 'taskId must be 1..64 characters of letters, digits, dash, or underscore');
  const nowMs = nowValue(now);

  return mutateTeam(dataDir, teamId, (team, filePath) => {
    let task = null;
    if (requestedTaskId) {
      task = team.tasks.find(entry => entry.id === requestedTaskId) || null;
      if (!task) return failure('task-not-found', `Task not found: ${requestedTaskId}`);
      if (task.status !== 'pending') {
        return failure('task-already-claimed', `Task ${task.id} is already ${task.status}`, { status: task.status });
      }
      if (task.assignedTo && task.assignedTo !== cleanName) {
        return failure('task-assigned-to-peer', 'This task is assigned to another team member');
      }
      const blocked = task.blockedBy.filter(depId => team.tasks.find(entry => entry.id === depId)?.status !== 'completed');
      if (blocked.length) {
        return failure('task-not-ready', `Task ${task.id} is blocked by ${blocked.join(', ')}`, { blockedBy: blocked });
      }
      if (expectedVersion !== undefined && expectedVersion !== null && Number(expectedVersion) !== Number(task.version)) {
        return failure('version-conflict', `Task ${task.id} changed concurrently`, {
          expectedVersion: Number(expectedVersion),
          version: Number(task.version) || 0
        });
      }
    } else {
      task = pickReadyTask(team.tasks, cleanName);
      if (!task) return failure('no-ready-tasks', 'No ready task is available to claim');
      if (expectedVersion !== undefined && expectedVersion !== null && Number(expectedVersion) !== Number(task.version)) {
        return failure('version-conflict', `Task ${task.id} changed concurrently`, {
          expectedVersion: Number(expectedVersion),
          version: Number(task.version) || 0
        });
      }
    }

    task.status = 'in_progress';
    task.owner = cleanName;
    task.ownerSessionId = cleanSessionId || null;
    task.startedAt = nowMs;
    task.completedAt = null;
    task.error = '';
    task.updatedAt = nowMs;
    task.version = (Number(task.version) || 0) + 1;

    upsertMember(team, cleanName, {
      status: 'running',
      ...(cleanSessionId ? { sessionId: cleanSessionId } : {})
    }, nowMs);
    team.updatedAt = nowMs;
    refreshTeamStatus(team);
    writeTeamUnlocked(filePath, team);
    return {
      ok: true,
      teamId: team.teamId,
      task: { ...task, blockedBy: [...task.blockedBy], writeScopes: [...task.writeScopes] },
      teamStatus: team.status,
      summary: summarizeTeam(team)
    };
  });
}

function readyTaskIds(tasks) {
  return annotateTaskReadiness(tasks).filter(task => task.ready).map(task => task.id);
}

export function completeTeamTask({
  dataDir,
  teamId,
  taskId,
  memberName,
  sessionId = '',
  resultSummary = '',
  now = Date.now
} = {}) {
  const cleanName = normalizeSafeMemberName(memberName);
  const cleanTaskId = normalizeSafeTaskId(taskId);
  if (!cleanTaskId) return failure('invalid-task-id', 'taskId must be 1..64 characters of letters, digits, dash, or underscore');
  const nowMs = nowValue(now);

  return mutateTeam(dataDir, teamId, (team, filePath) => {
    const task = team.tasks.find(entry => entry.id === cleanTaskId) || null;
    if (!task) return failure('task-not-found', `Task not found: ${cleanTaskId}`);
    if (task.status === 'completed') {
      return {
        ok: true,
        teamId: team.teamId,
        task: { ...task },
        unlockedTaskIds: [],
        teamStatus: team.status,
        alreadyCompleted: true,
        summary: summarizeTeam(team)
      };
    }
    if (!isTaskOwnedBy(task, cleanName, sessionId)) {
      return failure('task-not-owned', `Task ${cleanTaskId} is owned by ${task.owner || 'another worker'}`);
    }

    const readyBefore = new Set(readyTaskIds(team.tasks));
    task.status = 'completed';
    task.resultSummary = truncate(typeof resultSummary === 'string' ? resultSummary.trim() : '', MAX_TASK_RESULT_CHARS);
    task.error = '';
    task.completedAt = nowMs;
    task.updatedAt = nowMs;
    task.version = (Number(task.version) || 0) + 1;
    if (cleanName) upsertMember(team, cleanName, {}, nowMs);
    team.updatedAt = nowMs;
    refreshTeamStatus(team);
    writeTeamUnlocked(filePath, team);
    const unlockedTaskIds = readyTaskIds(team.tasks).filter(id => !readyBefore.has(id));
    return {
      ok: true,
      teamId: team.teamId,
      task: { ...task, blockedBy: [...task.blockedBy], writeScopes: [...task.writeScopes] },
      unlockedTaskIds,
      teamStatus: team.status,
      summary: summarizeTeam(team)
    };
  });
}

export function failTeamTask({
  dataDir,
  teamId,
  taskId,
  memberName,
  sessionId = '',
  error = '',
  now = Date.now
} = {}) {
  const cleanName = normalizeSafeMemberName(memberName);
  const cleanTaskId = normalizeSafeTaskId(taskId);
  if (!cleanTaskId) return failure('invalid-task-id', 'taskId must be 1..64 characters of letters, digits, dash, or underscore');
  const nowMs = nowValue(now);

  return mutateTeam(dataDir, teamId, (team, filePath) => {
    const task = team.tasks.find(entry => entry.id === cleanTaskId) || null;
    if (!task) return failure('task-not-found', `Task not found: ${cleanTaskId}`);
    if (!isTaskOwnedBy(task, cleanName, sessionId)) {
      return failure('task-not-owned', `Task ${cleanTaskId} is owned by ${task.owner || 'another worker'}`);
    }
    const deadlockedTaskIds = [];
    if (task.status !== 'failed') {
      task.status = 'failed';
      task.error = truncate(typeof error === 'string' && error.trim() ? error.trim() : 'Task failed', MAX_TASK_ERROR_CHARS);
      task.completedAt = nowMs;
      task.updatedAt = nowMs;
      task.version = (Number(task.version) || 0) + 1;
    }
    if (cleanName) upsertMember(team, cleanName, {}, nowMs);
    team.updatedAt = nowMs;
    refreshTeamStatus(team);
    for (const annotated of annotateTaskReadiness(team.tasks)) {
      if (annotated.blockedByFailed) deadlockedTaskIds.push(annotated.id);
    }
    writeTeamUnlocked(filePath, team);
    return {
      ok: true,
      teamId: team.teamId,
      task: { ...task, blockedBy: [...task.blockedBy], writeScopes: [...task.writeScopes] },
      deadlockedTaskIds,
      teamStatus: team.status,
      summary: summarizeTeam(team)
    };
  });
}

export function sendTeamMessage({
  dataDir,
  teamId,
  from,
  to,
  taskId = '',
  body = '',
  now = Date.now
} = {}) {
  if (isBroadcastTarget(to)) {
    return failure('broadcast-not-allowed', 'Broadcasting is not allowed; address exactly one teammate by member name');
  }
  const cleanFrom = normalizeSafeMemberName(from);
  if (!cleanFrom) return failure('invalid-member-name', 'from must be 1..64 characters of letters, digits, dash, or underscore');
  const cleanTo = normalizeSafeMemberName(to);
  if (!cleanTo) return failure('invalid-member-name', 'to must be 1..64 characters of letters, digits, dash, or underscore');
  if (cleanTo === cleanFrom) {
    return failure('self-send-not-allowed', 'A worker cannot send a mailbox message to itself');
  }
  const cleanTaskId = typeof taskId === 'string' && taskId.trim() ? normalizeSafeTaskId(taskId) : '';
  if (taskId && !cleanTaskId) return failure('invalid-task-id', 'taskId must be 1..64 characters of letters, digits, dash, or underscore');
  const text = typeof body === 'string' ? body.trim() : '';
  if (!text) return failure('message-body-required', 'Message body must be a non-empty string');
  const nowMs = nowValue(now);

  return mutateTeam(dataDir, teamId, (team, filePath) => {
    const limits = normalizeLimitOverrides(team.limits);
    if (text.length > limits.maxMessageChars) {
      return failure('message-too-long', `Message body must be at most ${limits.maxMessageChars} characters`);
    }
    const messages = Array.isArray(team.messages) ? team.messages : (team.messages = []);
    if (messages.length >= MAX_TEAM_MESSAGES) {
      return failure('team-message-limit', `This team already reached the ${MAX_TEAM_MESSAGES} message cap`);
    }
    const sender = upsertMember(team, cleanFrom, {}, nowMs);
    if ((Number(sender.sentCount) || 0) >= limits.maxMessagesPerMember) {
      return failure('member-message-limit', `${cleanFrom} already sent ${limits.maxMessagesPerMember} messages; report results in the task summary instead`);
    }
    sender.sentCount = (Number(sender.sentCount) || 0) + 1;
    const seq = Number.isFinite(team.nextMessageSeq) && team.nextMessageSeq > 0 ? Math.floor(team.nextMessageSeq) : messages.length + 1;
    team.nextMessageSeq = seq + 1;
    const message = {
      id: `msg_${seq}`,
      from: cleanFrom,
      to: cleanTo,
      taskId: cleanTaskId,
      body: text,
      createdAt: nowMs,
      readAt: null
    };
    messages.push(message);
    team.updatedAt = nowMs;
    writeTeamUnlocked(filePath, team);
    // The recipient record travels back with the send result so the caller can
    // decide whether a stopped teammate must be cold-resumed for this message.
    // It is read under the same lock, so it can never be a stale snapshot.
    const recipientRecord = Array.isArray(team.members)
      ? team.members.find(entry => entry?.name === cleanTo)
      : null;
    return {
      ok: true,
      teamId: team.teamId,
      message: { ...message },
      sentCount: sender.sentCount,
      unreadCount: countUnreadMessages(team, cleanTo),
      recipient: recipientRecord ? {
        name: recipientRecord.name,
        sessionId: recipientRecord.sessionId || '',
        ...(typeof recipientRecord.runId === 'string' && recipientRecord.runId ? { runId: recipientRecord.runId } : {}),
        status: recipientRecord.status,
        role: recipientRecord.role || '',
        autoWakeCount: Number(recipientRecord.autoWakeCount) || 0
      } : null,
      summary: summarizeTeam(team)
    };
  });
}

/**
 * Atomically charges one auto-wake against a team member's budget.
 *
 * The counter lives on the member record so it survives a host restart, and the
 * check-and-increment happens under the team file lock so two concurrent sends
 * can never both spend the last remaining wake.
 */
export function recordTeamMemberAutoWake({
  dataDir,
  teamId,
  memberName,
  sessionId = '',
  maxAutoWakes = MAX_AUTO_WAKES_PER_MEMBER,
  now = Date.now
} = {}) {
  const cleanName = normalizeSafeMemberName(memberName);
  if (!cleanName) return failure('invalid-member-name', 'memberName must be 1..64 characters of letters, digits, dash, or underscore');
  const cap = clampInt(maxAutoWakes, 1, MAX_AUTO_WAKES_PER_MEMBER, MAX_AUTO_WAKES_PER_MEMBER);
  const cleanSessionId = typeof sessionId === 'string' ? sessionId.trim() : '';
  const nowMs = nowValue(now);
  return mutateTeam(dataDir, teamId, (team, filePath) => {
    const member = Array.isArray(team.members)
      ? team.members.find(entry => entry?.name === cleanName)
      : null;
    if (!member) {
      return failure('member-not-found', `Team member not found: ${cleanName}`, { teamId: team.teamId, memberName: cleanName });
    }
    // Charging a wake is only meaningful for a stopped member: a running one
    // already receives the message, and a different session must never have its
    // record overwritten by an older snapshot.
    if (member.status === 'running') {
      return failure('team-member-busy', 'A worker with this team member name is already running', {
        teamId: team.teamId, memberName: cleanName
      });
    }
    if (cleanSessionId && member.sessionId && member.sessionId !== cleanSessionId) {
      return failure('team-member-run-mismatch', 'This session no longer owns the team member', {
        teamId: team.teamId, memberName: cleanName, sessionId: cleanSessionId
      });
    }
    const currentCount = Number(member.autoWakeCount) || 0;
    if (currentCount >= cap) {
      return {
        ok: false,
        code: 'auto-wake-limit',
        error: `${cleanName} already used ${currentCount} of ${cap} automatic wakeups`,
        teamId: team.teamId,
        memberName: cleanName,
        autoWakeCount: currentCount,
        maxAutoWakes: cap
      };
    }
    member.autoWakeCount = currentCount + 1;
    if (cleanSessionId && !member.sessionId) member.sessionId = cleanSessionId;
    member.updatedAt = nowMs;
    team.updatedAt = nowMs;
    writeTeamUnlocked(filePath, team);
    return {
      ok: true,
      teamId: team.teamId,
      memberName: cleanName,
      autoWakeCount: member.autoWakeCount,
      maxAutoWakes: cap
    };
  });
}

export function readTeamInbox({
  dataDir,
  teamId,
  memberName,
  unreadOnly = true,
  markRead = true,
  now = Date.now
} = {}) {
  const cleanName = normalizeSafeMemberName(memberName);
  if (!cleanName) return failure('invalid-member-name', 'memberName must be 1..64 characters of letters, digits, dash, or underscore');
  const nowMs = nowValue(now);
  return mutateTeam(dataDir, teamId, (team, filePath) => {
    const messages = Array.isArray(team.messages) ? team.messages : [];
    const matching = messages.filter(msg => msg?.to === cleanName && (unreadOnly === false || !msg.readAt));
    const slice = matching.slice(-MAX_INBOX_MESSAGES);
    if (markRead === true) {
      for (const msg of slice) {
        if (!msg.readAt) msg.readAt = nowMs;
      }
      if (slice.some(msg => msg.readAt === nowMs)) {
        team.updatedAt = nowMs;
        writeTeamUnlocked(filePath, team);
      }
    }
    return {
      ok: true,
      teamId: team.teamId,
      messages: slice.map(msg => ({ ...msg })),
      unreadCount: countUnreadMessages(team, cleanName)
    };
  });
}

function sleepWithSignal(ms, signal) {
  return new Promise(resolvePromise => {
    let timer = null;
    const finish = () => {
      if (timer) clearTimeout(timer);
      if (signal && onAbort) signal.removeEventListener('abort', onAbort);
      resolvePromise();
    };
    const onAbort = () => finish();
    if (signal?.aborted) {
      resolvePromise();
      return;
    }
    if (signal) signal.addEventListener('abort', onAbort, { once: true });
    // Keep the timer referenced: an awaited team wait must hold the event loop
    // open exactly like any other pending async work.
    timer = setTimeout(finish, ms);
  });
}

export async function waitForTeamUpdate({
  dataDir,
  teamId,
  memberName,
  waitMs = DEFAULT_WAIT_UPDATE_MS,
  signal,
  pollMs = WAIT_POLL_MS,
  now = Date.now
} = {}) {
  const cleanName = normalizeSafeMemberName(memberName);
  if (!cleanName) return failure('invalid-member-name', 'memberName must be 1..64 characters of letters, digits, dash, or underscore');
  const cleanTeamId = normalizeSafeTeamId(teamId);
  if (!cleanTeamId) return failure('invalid-team-id', 'teamId must be 1..64 characters of letters, digits, dash, or underscore');

  const budgetMs = clampInt(waitMs, MIN_WAIT_UPDATE_MS, MAX_WAIT_UPDATE_MS, DEFAULT_WAIT_UPDATE_MS);
  const intervalMs = clampInt(pollMs, 20, 5_000, WAIT_POLL_MS);
  const startedAt = performance.now();

  const snapshot = () => {
    const current = getTeam({ dataDir, teamId: cleanTeamId });
    if (!current.ok) return current;
    const annotated = annotateTaskReadiness(current.team.tasks);
    const claimable = annotated
      .filter(task => task.ready && (!task.assignedTo || task.assignedTo === cleanName))
      .map(task => task.id);
    const terminal = !annotated.some(task => task.status === 'in_progress')
      && !annotated.some(task => task.status === 'pending' && !task.blockedByFailed);
    return {
      ok: true,
      readyTaskIds: claimable,
      unreadCount: countUnreadMessages(current.team, cleanName),
      terminal,
      summary: summarizeTeam(current.team),
      teamStatus: current.team.status
    };
  };

  const elapsedMs = () => Math.max(0, Math.round(performance.now() - startedAt));
  const settle = (state, reason) => ({
    ok: true,
    teamId: cleanTeamId,
    reason,
    readyTaskIds: state.ok ? state.readyTaskIds : [],
    unreadCount: state.ok ? state.unreadCount : 0,
    summary: state.ok ? state.summary : summarizeTeam(null),
    ...(state.ok ? { teamStatus: state.teamStatus } : {}),
    waitedMs: elapsedMs()
  });

  const deadline = startedAt + budgetMs;
  for (;;) {
    if (signal?.aborted) return settle(snapshot(), 'aborted');

    const state = snapshot();
    if (!state.ok) return state;
    if (state.unreadCount > 0) return settle(state, 'inbox');
    if (state.readyTaskIds.length > 0) return settle(state, 'task-ready');
    if (state.terminal) return settle(state, 'terminal');
    if (performance.now() >= deadline) return settle(state, 'timeout');

    await sleepWithSignal(Math.min(intervalMs, Math.max(1, deadline - performance.now())), signal);
  }
}
