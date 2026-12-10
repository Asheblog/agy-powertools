import { execFile } from 'node:child_process';
import { createHash, randomBytes, timingSafeEqual } from 'node:crypto';
import {
  closeSync,
  existsSync,
  mkdirSync,
  openSync,
  readdirSync,
  readFileSync,
  statSync,
  unlinkSync
} from 'node:fs';
import { homedir } from 'node:os';
import { dirname, join } from 'node:path';
import { fileURLToPath } from 'node:url';
import { atomicWriteJson } from './atomic-fs.mjs';
import { runtimeRecords } from './runtime-control.mjs';

const __dirname = dirname(fileURLToPath(import.meta.url));
const DEFAULT_PLUGIN_ROOT = join(__dirname, '..');

export const WAKEUP_DIR_NAME = 'external-wakeup';
export const OWNER_CLAIMS_FILE_NAME = 'owner-claims.json';
export const BATCHES_DIR_NAME = 'batches';
export const OWNER_CLAIM_TTL_MS = 30_000;
export const SOLE_CLAIM_WINDOW_MS = 5_000;
export const MAX_OWNER_CLAIMS = 64;
export const MAX_BATCH_FILES = 128;
export const STALE_BATCH_MAX_AGE_MS = 24 * 60 * 60_000;
export const DEFAULT_AGENTAPI_TIMEOUT_MS = 15_000;
export const MAX_WAKEUP_ENVELOPE_CHARS = 1800;
export const MAX_ROLE_CHARS = 60;
export const MAX_QUESTION_ENVELOPE_CHARS = 1200;
export const MAX_QUESTION_WAKE_CHARS = 1200;
export const MAX_QUESTION_WAKE_OPTIONS = 6;

const SAFE_CONVERSATION_ID_RE = /^[a-zA-Z0-9][a-zA-Z0-9_-]{0,127}$/;
const SAFE_BATCH_ID_RE = /^[a-zA-Z0-9][a-zA-Z0-9_-]{2,127}$/;
const SAFE_SESSION_ID_RE = /^[a-zA-Z0-9][a-zA-Z0-9_-]{2,127}$/;
const SAFE_WAKE_TOKEN_RE = /^[a-f0-9]{32,64}$/i;
const SAFE_PROMPT_HASH_RE = /^[a-f0-9]{64}$/i;
const ALLOWED_TERMINAL_STATUSES = new Set(['completed', 'failed', 'aborted', 'timeout', 'stale', 'missing']);
const ACKABLE_STATES = new Set(['armed', 'claimed', 'dispatching', 'sent', 'delivery_unknown', 'fallback']);
const SLEEP_BUFFER = new Int32Array(new SharedArrayBuffer(4));

function syncWaitMs(ms) {
  if (!(ms > 0)) return;
  try {
    Atomics.wait(SLEEP_BUFFER, 0, 0, ms);
  } catch {
    const deadline = Date.now() + ms;
    while (Date.now() < deadline) {
      // Fallback spin wait when Atomics.wait is unavailable.
    }
  }
}

function nowValue(now) {
  if (typeof now === 'function') {
    const v = Number(now());
    return Number.isFinite(v) ? v : Date.now();
  }
  if (typeof now === 'number' && Number.isFinite(now)) return now;
  return Date.now();
}

export function defaultDataDir(home = homedir()) {
  const fromEnv = (process.env.PLUGIN_DATA || process.env.AGY_POWERTOOLS_DATA_DIR || '').trim();
  if (fromEnv) return fromEnv;
  return join(home, '.gemini', 'antigravity', 'plugin_data', 'agy-powertools');
}

export function normalizeWakeConversationId(raw) {
  if (typeof raw !== 'string') return '';
  const clean = raw.trim();
  if (!clean || clean.startsWith('-')) return '';
  return SAFE_CONVERSATION_ID_RE.test(clean) ? clean : '';
}

export function normalizeBatchId(raw) {
  if (typeof raw !== 'string') return '';
  const clean = raw.trim();
  if (!clean || clean.startsWith('-')) return '';
  return SAFE_BATCH_ID_RE.test(clean) ? clean : '';
}

export function normalizeSafeSessionId(raw) {
  if (typeof raw !== 'string') return '';
  const clean = raw.trim();
  if (!clean || clean.startsWith('-')) return '';
  return SAFE_SESSION_ID_RE.test(clean) ? clean : '';
}

export function allocateBatchId() {
  return `batch_${randomBytes(8).toString('hex')}`;
}

export function allocateRunId() {
  return `run_${randomBytes(8).toString('hex')}`;
}

export function hashPrompt(prompt) {
  if (typeof prompt !== 'string') return '';
  const clean = prompt.trim();
  if (!clean) return '';
  return createHash('sha256').update(clean, 'utf8').digest('hex');
}

export function normalizeCwdForMatch(raw) {
  if (typeof raw !== 'string') return '';
  const cleaned = raw.trim().replace(/\\/g, '/').replace(/\/+$/, '');
  if (!cleaned) return '';
  return process.platform === 'win32' ? cleaned.toLowerCase() : cleaned;
}

export function sanitizeRole(raw) {
  if (typeof raw !== 'string') return 'External Worker';
  const cleaned = raw.replace(/[\r\n\x00-\x1f\x7f]+/g, ' ').replace(/\s+/g, ' ').trim();
  if (!cleaned) return 'External Worker';
  return cleaned.slice(0, MAX_ROLE_CHARS);
}

export function sanitizeTitle(raw, fallback = 'External Worker Ready') {
  if (typeof raw !== 'string') return fallback;
  const cleaned = raw.replace(/[\r\n\x00-\x1f\x7f]+/g, ' ').replace(/\s+/g, ' ').trim();
  return cleaned ? cleaned.slice(0, 120) : fallback;
}

export function canonicalToolName(raw) {
  if (typeof raw !== 'string') return '';
  const lower = raw.trim().toLowerCase();
  if (!lower) return '';
  if (lower === 'external_worker_run' || /(?:^|[_:/. -])external_worker_run$/.test(lower)) {
    return 'external_worker_run';
  }
  if (lower === 'external_wait_workers' || /(?:^|[_:/. -])external_wait_workers$/.test(lower)) {
    return 'external_wait_workers';
  }
  if (lower === 'external_stop_worker' || /(?:^|[_:/. -])external_stop_worker$/.test(lower)) {
    return 'external_stop_worker';
  }
  if (lower === 'external_worktree_action' || /(?:^|[_:/. -])external_worktree_action$/.test(lower)) {
    return 'external_worktree_action';
  }
  if (lower === 'external_team_create' || /(?:^|[_:/. -])external_team_create$/.test(lower)) {
    return 'external_team_create';
  }
  if (lower === 'external_team_status' || /(?:^|[_:/. -])external_team_status$/.test(lower)) {
    return 'external_team_status';
  }
  if (lower === 'external_steer_worker' || /(?:^|[_:/. -])external_steer_worker$/.test(lower)) {
    return 'external_steer_worker';
  }
  return '';
}

function normalizeMemberSessionKey(memberSessionIds) {
  if (!Array.isArray(memberSessionIds) || !memberSessionIds.length) return '';
  const clean = [...new Set(memberSessionIds.map(normalizeSafeSessionId).filter(Boolean))].sort();
  return clean.length ? clean.slice(0, 32).join(',') : '';
}

export function ownerClaimsPath(dataDir = defaultDataDir()) {
  return join(dataDir, WAKEUP_DIR_NAME, OWNER_CLAIMS_FILE_NAME);
}

export function batchesDir(dataDir = defaultDataDir()) {
  return join(dataDir, WAKEUP_DIR_NAME, BATCHES_DIR_NAME);
}

export function batchFilePath(dataDir = defaultDataDir(), batchId = '') {
  const clean = normalizeBatchId(batchId);
  if (!clean) return '';
  return join(batchesDir(dataDir), `${clean}.json`);
}

/**
 * Acquires the file lock and returns its release function, or null when the lock
 * could not be obtained. Callers that must be atomic (see
 * reopenArmedBatchMember) need this distinction: running a mutator without the
 * lock silently defeats the check-then-write contract.
 */
function acquireFileLock(lockPath, { timeoutMs = 1000, staleMs = 5000 } = {}) {
  mkdirSync(dirname(lockPath), { recursive: true });
  const deadline = performance.now() + timeoutMs;
  let attempt = 0;

  while (performance.now() < deadline) {
    try {
      const fd = openSync(lockPath, 'wx', 0o600);
      closeSync(fd);
      return () => {
        try { unlinkSync(lockPath); } catch {}
      };
    } catch (err) {
      if (err?.code !== 'EEXIST') return null;
      try {
        const st = statSync(lockPath);
        if (Date.now() - st.mtimeMs > staleMs) {
          try { unlinkSync(lockPath); } catch {}
          continue;
        }
      } catch {
        continue;
      }
      attempt += 1;
      syncWaitMs(Math.min(25, 5 + attempt * 3));
    }
  }
  return null;
}

function withFileLock(lockPath, fn, options) {
  const release = acquireFileLock(lockPath, options);
  try {
    return fn();
  } finally {
    release?.();
  }
}

function readJsonSafe(filePath) {
  if (!filePath || !existsSync(filePath)) return null;
  try {
    return JSON.parse(readFileSync(filePath, 'utf8'));
  } catch {
    return null;
  }
}

function isFreshClaim(claim, nowMs) {
  if (!claim || typeof claim !== 'object') return false;
  if (!normalizeWakeConversationId(claim.conversationId)) return false;
  const ts = Number(claim.ts);
  if (!Number.isFinite(ts)) return false;
  if (nowMs - ts > OWNER_CLAIM_TTL_MS) return false;
  if (ts - nowMs > 5_000) return false;
  const expiresAt = Number(claim.expiresAt);
  if (Number.isFinite(expiresAt) && expiresAt > 0 && nowMs > expiresAt) return false;
  return true;
}

function readClaimsUnlocked(filePath, nowMs) {
  const parsed = readJsonSafe(filePath);
  const raw = Array.isArray(parsed?.claims) ? parsed.claims : [];
  return raw.filter(c => isFreshClaim(c, nowMs)).slice(-MAX_OWNER_CLAIMS);
}

export function recordOwnerClaim({
  dataDir = defaultDataDir(),
  conversationId,
  toolCallId = '',
  toolName = '',
  prompt = '',
  promptHash = '',
  cwd = '',
  role = '',
  sessionId = '',
  memberSessionIds = [],
  batchId = '',
  now = Date.now
} = {}) {
  const cleanConvId = normalizeWakeConversationId(conversationId);
  if (!cleanConvId) {
    return { ok: false, reason: 'invalid-conversation-id' };
  }
  const nowMs = nowValue(now);
  const cleanTool = canonicalToolName(toolName) || (typeof toolName === 'string' ? toolName.trim().slice(0, 80) : '');
  const cleanHash = typeof promptHash === 'string' && SAFE_PROMPT_HASH_RE.test(promptHash.trim())
    ? promptHash.trim().toLowerCase()
    : hashPrompt(prompt);
  const cleanToolCallId = typeof toolCallId === 'string' ? toolCallId.trim().slice(0, 128) : '';
  const cleanSessionId = normalizeSafeSessionId(sessionId);
  const cleanBatchId = normalizeBatchId(batchId);
  const memberKey = normalizeMemberSessionKey(memberSessionIds);
  const filePath = ownerClaimsPath(dataDir);

  const claim = {
    id: randomBytes(8).toString('hex'),
    conversationId: cleanConvId,
    toolCallId: cleanToolCallId,
    toolName: cleanTool,
    promptHash: cleanHash,
    cwd: normalizeCwdForMatch(cwd),
    role: typeof role === 'string' ? role.trim().slice(0, 80) : '',
    sessionId: cleanSessionId,
    ...(memberKey ? { memberKey } : {}),
    batchId: cleanBatchId,
    ts: nowMs,
    expiresAt: nowMs + OWNER_CLAIM_TTL_MS
  };

  withFileLock(`${filePath}.lock`, () => {
    const existing = readClaimsUnlocked(filePath, nowMs).filter(
      c => !(cleanToolCallId && c.toolCallId && c.toolCallId === cleanToolCallId)
    );
    existing.push(claim);
    const bounded = existing.slice(-MAX_OWNER_CLAIMS);
    atomicWriteJson(filePath, { version: 1, claims: bounded }, { mode: 0o600, pretty: false });
  });

  return { ok: true, claim };
}

function pickUniqueOwnerClaim(candidates) {
  if (!candidates.length) return { matched: null, ambiguous: false };
  const owners = new Set(candidates.map(c => c.conversationId));
  if (owners.size > 1) return { matched: null, ambiguous: true };
  const sorted = [...candidates].sort((a, b) => (Number(a.ts) || 0) - (Number(b.ts) || 0));
  return { matched: sorted[0], ambiguous: false };
}

function hasClaimConflict(claim, { promptHash, cwd, role, sessionId, batchId, memberKey }) {
  if (batchId && claim.batchId && claim.batchId !== batchId) return true;
  if (sessionId && claim.sessionId && claim.sessionId !== sessionId) return true;
  if (memberKey && claim.memberKey && claim.memberKey !== memberKey) return true;
  if (promptHash && claim.promptHash && claim.promptHash !== promptHash) return true;
  if (cwd && claim.cwd && claim.cwd !== cwd) return true;
  if (role && claim.role && claim.role !== role) return true;
  return false;
}

export function consumeOwnerClaim({
  dataDir = defaultDataDir(),
  toolName = '',
  toolCallId = '',
  prompt = '',
  promptHash = '',
  cwd = '',
  role = '',
  sessionId = '',
  memberSessionIds = [],
  batchId = '',
  now = Date.now
} = {}) {
  const filePath = ownerClaimsPath(dataDir);
  if (!existsSync(filePath)) {
    return { verified: false, conversationId: '', source: '' };
  }

  const nowMs = nowValue(now);
  const cleanTool = canonicalToolName(toolName) || (typeof toolName === 'string' ? toolName.trim() : '');
  const exactStop = cleanTool === 'external_stop_worker';
  const exactSteer = cleanTool === 'external_steer_worker';
  const requestCallId = typeof toolCallId === 'string' ? toolCallId.trim() : '';
  if ((exactStop || exactSteer) && requestCallId.length > 128) {
    return { verified: false, conversationId: '', source: '' };
  }
  const targetPromptHash = typeof promptHash === 'string' && SAFE_PROMPT_HASH_RE.test(promptHash.trim())
    ? promptHash.trim().toLowerCase()
    : hashPrompt(prompt);
  const targetCwd = normalizeCwdForMatch(cwd);
  const targetRole = typeof role === 'string' ? role.trim().slice(0, 80) : '';
  const targetSessionId = normalizeSafeSessionId(sessionId);
  if ((exactStop && !requestCallId && !targetSessionId) || (exactSteer && !targetSessionId)) {
    return { verified: false, conversationId: '', source: '' };
  }
  const targetBatchId = normalizeBatchId(batchId);
  const targetMemberKey = normalizeMemberSessionKey(memberSessionIds);
  const targetAttrs = {
    promptHash: targetPromptHash,
    cwd: targetCwd,
    role: targetRole,
    sessionId: targetSessionId,
    batchId: targetBatchId,
    memberKey: targetMemberKey
  };

  return withFileLock(`${filePath}.lock`, () => {
    const parsed = readJsonSafe(filePath);
    const rawClaims = Array.isArray(parsed?.claims) ? parsed.claims : [];
    const fresh = rawClaims.filter(c => isFreshClaim(c, nowMs));

    const toolMatches = cleanTool
      ? fresh.filter(c => {
          const ct = canonicalToolName(c.toolName) || String(c.toolName || '').trim();
          if (cleanTool === 'external_worktree_action') {
            return ct === cleanTool && targetSessionId && c.sessionId === targetSessionId && c.role === targetRole;
          }
          if (exactStop) {
            if (ct !== cleanTool) return false;
            if (requestCallId) return c.toolCallId === requestCallId;
            return Boolean(targetSessionId && c.sessionId === targetSessionId);
          }
          if (exactSteer) {
            return ct === cleanTool && c.sessionId === targetSessionId && (!requestCallId || c.toolCallId === requestCallId);
          }
          return !ct || ct === cleanTool;
        })
      : fresh;

    let selected = null;
    let ambiguous = false;

    const tryCandidates = candidates => {
      if (selected || ambiguous || !candidates.length) return;
      const res = pickUniqueOwnerClaim(candidates);
      if (res.ambiguous) ambiguous = true;
      else if (res.matched) selected = res.matched;
    };

    if (targetBatchId) {
      tryCandidates(toolMatches.filter(c => c.batchId && c.batchId === targetBatchId));
    }

    if (targetSessionId) {
      tryCandidates(toolMatches.filter(c => c.sessionId && c.sessionId === targetSessionId));
    }

    if (targetMemberKey) {
      tryCandidates(toolMatches.filter(c => c.memberKey && c.memberKey === targetMemberKey));
    }

    if (targetPromptHash) {
      const byPrompt = toolMatches.filter(
        c => c.promptHash && c.promptHash === targetPromptHash && !hasClaimConflict(c, targetAttrs)
      );
      if (byPrompt.length) {
        const refined = byPrompt.filter(c => {
          const cwdOk = !targetCwd || !c.cwd || c.cwd === targetCwd;
          const roleOk = !targetRole || !c.role || c.role === targetRole;
          return cwdOk && roleOk;
        });
        tryCandidates(refined.length ? refined : byPrompt);
      }
    }

    if (!selected && !ambiguous && !exactStop && !exactSteer) {
      const recentWindow = toolMatches.filter(c => (nowMs - Number(c.ts)) <= SOLE_CLAIM_WINDOW_MS);
      const nonConflicting = recentWindow.filter(c => !hasClaimConflict(c, targetAttrs));
      const allOwnersInWindow = new Set(recentWindow.map(c => c.conversationId));
      if (nonConflicting.length === 1 && allOwnersInWindow.size === 1) {
        selected = nonConflicting[0];
      }
    }

    if (!selected) {
      if (fresh.length !== rawClaims.length) {
        atomicWriteJson(filePath, { version: 1, claims: fresh.slice(-MAX_OWNER_CLAIMS) }, { mode: 0o600, pretty: false });
      }
      return {
        verified: false, conversationId: '', source: '',
        ...(ambiguous && (exactSteer || cleanTool === 'external_worktree_action') ? { reason: 'owner_ambiguous' } : {})
      };
    }

    const remaining = fresh.filter(c => c !== selected && c.id !== selected.id);
    atomicWriteJson(filePath, { version: 1, claims: remaining.slice(-MAX_OWNER_CLAIMS) }, { mode: 0o600, pretty: false });

    return {
      verified: true,
      conversationId: selected.conversationId,
      source: 'pre-tool-hook',
      toolCallId: selected.toolCallId || ''
    };
  });
}

export function resolveVerifiedWakeOwner({
  dataDir = defaultDataDir(),
  toolName = '',
  toolCallId = '',
  prompt = '',
  promptHash = '',
  cwd = '',
  role = '',
  sessionId = '',
  memberSessionIds = [],
  batchId = '',
  explicitId = '',
  meta = null,
  env = process.env,
  now = Date.now
} = {}) {
  const claimed = consumeOwnerClaim({
    dataDir,
    toolName,
    toolCallId,
    prompt,
    promptHash,
    cwd,
    role,
    sessionId,
    memberSessionIds,
    batchId,
    now
  });
  if (claimed.verified || claimed.reason === 'owner_ambiguous') {
    return claimed;
  }

  const envConvId = normalizeWakeConversationId(env?.ANTIGRAVITY_CONVERSATION_ID);
  if (envConvId) {
    const cleanExplicit = normalizeWakeConversationId(explicitId)
      || normalizeWakeConversationId(meta?.parentConversationId)
      || normalizeWakeConversationId(meta?.conversationId)
      || normalizeWakeConversationId(meta?.cascadeId);
    if (!cleanExplicit || cleanExplicit === envConvId) {
      return {
        verified: true,
        conversationId: envConvId,
        source: 'env-conversation-id',
        toolCallId: ''
      };
    }
  }

  return {
    verified: false,
    conversationId: '',
    source: '',
    reason: 'owner_unverified'
  };
}

function normalizeBatchMembers(members = [], existingMembers = []) {
  const bySession = new Map();
  for (const item of Array.isArray(existingMembers) ? existingMembers : []) {
    const sid = normalizeSafeSessionId(item?.sessionId);
    if (!sid) continue;
    bySession.set(sid, {
      sessionId: sid,
      runId: normalizeSafeSessionId(item?.runId || ''),
      role: sanitizeRole(item?.role || '')
    });
  }
  for (const item of Array.isArray(members) ? members : []) {
    const sid = normalizeSafeSessionId(item?.sessionId);
    if (!sid) continue;
    const prev = bySession.get(sid);
    const nextRunId = normalizeSafeSessionId(item?.runId || '') || prev?.runId || '';
    const nextRole = (typeof item?.role === 'string' && item.role.trim())
      ? sanitizeRole(item.role)
      : (prev?.role || 'External Worker');
    bySession.set(sid, {
      sessionId: sid,
      runId: nextRunId,
      role: nextRole
    });
  }
  return [...bySession.values()];
}

function pruneOldBatchesBestEffort(dataDir, nowMs) {
  const dir = batchesDir(dataDir);
  if (!existsSync(dir)) return;
  try {
    const entries = readdirSync(dir)
      .filter(name => name.endsWith('.json'))
      .map(name => {
        const full = join(dir, name);
        try {
          const st = statSync(full);
          return { full, mtimeMs: st.mtimeMs };
        } catch {
          return null;
        }
      })
      .filter(Boolean);

    if (entries.length <= MAX_BATCH_FILES) return;
    entries.sort((a, b) => a.mtimeMs - b.mtimeMs);
    let remaining = entries.length;
    for (const entry of entries) {
      const parsed = readJsonSafe(entry.full);
      const isTerminal = parsed && parsed.state !== 'armed' && parsed.state !== 'claimed' && parsed.state !== 'dispatching';
      const isStale = (nowMs - entry.mtimeMs) > STALE_BATCH_MAX_AGE_MS;
      if (isStale || (remaining > MAX_BATCH_FILES && isTerminal)) {
        try { unlinkSync(entry.full); remaining -= 1; } catch {}
      }
      if (remaining <= MAX_BATCH_FILES) break;
    }
  } catch {}
}

export function readBatch({ dataDir = defaultDataDir(), batchId = '' } = {}) {
  const filePath = batchFilePath(dataDir, batchId);
  if (!filePath) return null;
  return readJsonSafe(filePath);
}

export function createOrUpdateBatch({
  dataDir = defaultDataDir(),
  batchId = '',
  members = [],
  until = 'all',
  ownerConversationId = '',
  ownerVerified = false,
  notifyOnComplete = true,
  autoSingleWorker = false,
  now = Date.now
} = {}) {
  const nowMs = nowValue(now);
  const cleanBatchId = normalizeBatchId(batchId) || allocateBatchId();
  const filePath = batchFilePath(dataDir, cleanBatchId);
  const cleanUntil = until === 'any' ? 'any' : 'all';
  const cleanOwner = normalizeWakeConversationId(ownerConversationId);
  const wantNotify = notifyOnComplete !== false;

  const saved = withFileLock(`${filePath}.lock`, () => {
    const existing = readJsonSafe(filePath);
    const mergedMembers = normalizeBatchMembers(members, existing?.members || []);
    const existingOwner = normalizeWakeConversationId(existing?.ownerConversationId || '');
    const existingVerified = existing?.ownerVerified === true && Boolean(existingOwner);

    let finalOwner = '';
    let finalVerified = false;
    if (ownerVerified === true && cleanOwner) {
      finalOwner = cleanOwner;
      finalVerified = true;
    } else if (existingVerified && (!cleanOwner || cleanOwner === existingOwner)) {
      finalOwner = existingOwner;
      finalVerified = true;
    } else {
      finalOwner = cleanOwner || existingOwner;
      finalVerified = false;
    }

    const canArm = wantNotify && finalVerified && Boolean(finalOwner);
    const isNew = !existing;
    let generation = Number.isInteger(existing?.generation) && existing.generation > 0 ? existing.generation : 1;
    let wakeToken = typeof existing?.wakeToken === 'string' && SAFE_WAKE_TOKEN_RE.test(existing.wakeToken)
      ? existing.wakeToken
      : randomBytes(16).toString('hex');
    let state = canArm ? 'armed' : 'fallback';
    let ackedSessionIds = Array.isArray(existing?.ackedSessionIds) ? [...existing.ackedSessionIds] : [];

    if (!isNew) {
      if (canArm) {
        if (existing.state !== 'armed') {
          generation += 1;
          wakeToken = randomBytes(16).toString('hex');
          ackedSessionIds = [];
        }
        state = 'armed';
      } else {
        state = existing.state === 'acked' || existing.state === 'suppressed' ? existing.state : 'fallback';
      }
    }

    const record = {
      version: 1,
      batchId: cleanBatchId,
      generation,
      wakeToken,
      until: cleanUntil,
      members: mergedMembers,
      ownerConversationId: finalOwner,
      ownerVerified: finalVerified,
      notifyOnComplete: wantNotify,
      autoSingleWorker: Boolean(autoSingleWorker && mergedMembers.length <= 1),
      state,
      ready: Array.isArray(existing?.ready) && state !== 'armed' ? existing.ready : [],
      pendingCount: mergedMembers.length,
      ackedSessionIds,
      createdAt: Number(existing?.createdAt) || nowMs,
      updatedAt: nowMs,
      claimedAt: state === 'armed' ? null : (existing?.claimedAt ?? null),
      dispatchedAt: state === 'armed' ? null : (existing?.dispatchedAt ?? null),
      sentAt: state === 'armed' ? null : (existing?.sentAt ?? null),
      ackedAt: state === 'acked' ? (existing?.ackedAt ?? nowMs) : null,
      suppressedAt: state === 'suppressed' ? (existing?.suppressedAt ?? nowMs) : null,
      lastError: state === 'armed' ? '' : (existing?.lastError || '')
    };

    atomicWriteJson(filePath, record, { mode: 0o600, pretty: false });
    return record;
  });

  pruneOldBatchesBestEffort(dataDir, nowMs);
  return saved;
}

export function listArmedBatchesForSession({
  dataDir = defaultDataDir(),
  sessionId = '',
  runId = ''
} = {}) {
  const cleanSessionId = normalizeSafeSessionId(sessionId);
  if (!cleanSessionId) return [];
  const cleanRunId = normalizeSafeSessionId(runId);
  const dir = batchesDir(dataDir);
  if (!existsSync(dir)) return [];

  const matched = [];
  for (const name of readdirSync(dir)) {
    if (!name.endsWith('.json')) continue;
    const batch = readJsonSafe(join(dir, name));
    if (!batch || batch.state !== 'armed' || !Array.isArray(batch.members)) continue;
    // A question wake is a one-shot escalation, never a completion group.
    if (isQuestionBatch(batch)) continue;
    const hasMember = batch.members.some(
      m => m?.sessionId === cleanSessionId && (!m.runId || !cleanRunId || m.runId === cleanRunId)
    );
    if (hasMember) matched.push(batch);
  }
  return matched;
}

/**
 * Puts one session back into the pending set of every armed completion batch it
 * belongs to.
 *
 * A teammate that finished and was cold-resumed for new work is running again, so
 * a parent batch armed with `until: "all"` must wait for it instead of firing a
 * premature coalesced wake. Batches that already left the armed state (sent,
 * acked, suppressed, dispatching, claimed, fallback) are never rewritten, and a
 * question batch is never touched because it is a one-shot escalation.
 *
 * The new run id is mandatory: without it the old run stays pinned and its
 * recorded terminal status would still match, so the batch would dispatch
 * immediately for a teammate that is supposedly running again.
 *
 * Returns `{ ok: true, reopenedBatchIds }` when every candidate batch was
 * rewritten. A per-batch failure (lock busy, missing run id, batch left the armed
 * state between the preview and the lock) never aborts the sweep: successes stay
 * in `reopenedBatchIds`, failures are listed in `failures`, and the call reports
 * `ok: false` with `batch-reopen-partial` (or the first failure code when nothing
 * was rewritten).
 */
export function reopenArmedBatchMember({
  dataDir = defaultDataDir(),
  sessionId = '',
  runId = '',
  now = Date.now
} = {}) {
  const cleanSessionId = normalizeSafeSessionId(sessionId);
  if (!cleanSessionId) return { ok: true, reopenedBatchIds: [] };
  const cleanRunId = normalizeSafeSessionId(runId);
  const dir = batchesDir(dataDir);
  if (!existsSync(dir)) return { ok: true, reopenedBatchIds: [] };
  const nowMs = nowValue(now);
  const reopenedBatchIds = [];
  const failures = [];

  for (const name of readdirSync(dir)) {
    if (!name.endsWith('.json')) continue;
    const filePath = join(dir, name);
    const preview = readJsonSafe(filePath);
    if (!preview || preview.state !== 'armed' || isQuestionBatch(preview)) continue;
    const previewMembers = Array.isArray(preview.members) ? preview.members : [];
    if (!previewMembers.some(member => normalizeSafeSessionId(member?.sessionId) === cleanSessionId)) continue;

    // This write must never run unlocked: dropping the ready entry without the
    // lock could race recordBatchMemberResult and resurrect a finished member.
    const release = acquireFileLock(`${filePath}.lock`);
    if (!release) {
      failures.push({
        batchId: preview.batchId || name.slice(0, -5),
        code: 'batch-lock-busy',
        error: 'The batch is locked by another writer'
      });
      continue;
    }
    try {
      const batch = readJsonSafe(filePath);
      if (!batch || batch.state !== 'armed' || isQuestionBatch(batch)) continue;
      const members = Array.isArray(batch.members) ? batch.members : [];
      const memberIndex = members.findIndex(member => normalizeSafeSessionId(member?.sessionId) === cleanSessionId);
      if (memberIndex < 0) continue;

      // Without a new run id the old run stays pinned, so its recorded terminal
      // status keeps matching and the batch would dispatch immediately. Never
      // report a reopen that cannot actually move the member back to pending.
      if (!cleanRunId) {
        failures.push({
          batchId: batch.batchId,
          code: 'run-id-required',
          error: 'A reopened batch member needs the new run id'
        });
        continue;
      }
      members[memberIndex] = { ...members[memberIndex], runId: cleanRunId };
      const ready = (Array.isArray(batch.ready) ? batch.ready : [])
        .filter(item => normalizeSafeSessionId(item?.sessionId) !== cleanSessionId);
      const readySet = new Set(ready.map(item => normalizeSafeSessionId(item?.sessionId)).filter(Boolean));
      const pendingSessionIds = members
        .map(member => normalizeSafeSessionId(member?.sessionId))
        .filter(sid => sid && !readySet.has(sid));

      const next = {
        ...batch,
        members,
        ready,
        pendingSessionIds,
        pendingCount: pendingSessionIds.length,
        memberRunIds: {
          ...(batch.memberRunIds && typeof batch.memberRunIds === 'object' ? batch.memberRunIds : {}),
          [cleanSessionId]: cleanRunId
        },
        updatedAt: nowMs
      };
      atomicWriteJson(filePath, next, { mode: 0o600, pretty: false });
      reopenedBatchIds.push(batch.batchId);
    } finally {
      release();
    }
  }

  if (!failures.length) return { ok: true, reopenedBatchIds };
  const first = failures[0];
  // A partial reopen is never reported as ok: a caller that only inspects `ok`
  // must not believe the parent batch can no longer fire prematurely.
  return {
    ok: false,
    code: reopenedBatchIds.length > 0 ? 'batch-reopen-partial' : first.code,
    error: reopenedBatchIds.length > 0
      ? `${failures.length} armed batch(es) could not be reopened`
      : first.error,
    reopenedBatchIds,
    failures
  };
}

function normalizeMemberStatusMap(memberStatuses) {
  const map = new Map();
  if (memberStatuses instanceof Map) {
    for (const [k, v] of memberStatuses.entries()) {
      const sid = normalizeSafeSessionId(k);
      if (sid && v && typeof v === 'object') map.set(sid, v);
    }
    return map;
  }
  if (Array.isArray(memberStatuses)) {
    for (const item of memberStatuses) {
      const sid = normalizeSafeSessionId(item?.sessionId);
      if (sid) map.set(sid, item);
    }
    return map;
  }
  if (memberStatuses && typeof memberStatuses === 'object') {
    for (const [k, v] of Object.entries(memberStatuses)) {
      const sid = normalizeSafeSessionId(k);
      if (sid && v && typeof v === 'object') map.set(sid, v);
    }
  }
  return map;
}

function normalizeTerminalStatus(raw) {
  if (typeof raw !== 'string') return '';
  const clean = raw.trim().toLowerCase();
  return ALLOWED_TERMINAL_STATUSES.has(clean) ? clean : '';
}

export function evaluateBatchWakeup({
  dataDir = defaultDataDir(),
  batchId = '',
  memberStatuses = {},
  now = Date.now
} = {}) {
  const filePath = batchFilePath(dataDir, batchId);
  if (!filePath || !existsSync(filePath)) {
    return { shouldDispatch: false, reason: 'batch-not-found', batch: null };
  }

  const nowMs = nowValue(now);
  const statusMap = normalizeMemberStatusMap(memberStatuses);

  return withFileLock(`${filePath}.lock`, () => {
    const batch = readJsonSafe(filePath);
    if (!batch) {
      return { shouldDispatch: false, reason: 'batch-not-found', batch: null };
    }
    // Question wakes are dispatched inline by ask_parent and never re-evaluated as
    // a completion group.
    if (isQuestionBatch(batch)) {
      return { shouldDispatch: false, reason: 'question-batch', batch };
    }
    if (batch.state !== 'armed') {
      return { shouldDispatch: false, reason: `state-${batch.state}`, batch };
    }
    if (batch.notifyOnComplete === false) {
      return { shouldDispatch: false, reason: 'notify-disabled', batch };
    }
    const recipientId = normalizeWakeConversationId(batch.ownerConversationId);
    if (batch.ownerVerified !== true || !recipientId) {
      return { shouldDispatch: false, reason: 'owner-unverified', batch };
    }
    const members = Array.isArray(batch.members) ? batch.members : [];
    if (!members.length) {
      return { shouldDispatch: false, reason: 'no-members', batch };
    }

    const ready = [];
    let pendingCount = 0;

    for (const member of members) {
      const sid = normalizeSafeSessionId(member?.sessionId);
      if (!sid) continue;
      const entry = statusMap.get(sid);
      const pinnedRunId = normalizeSafeSessionId(member?.runId || '');
      const statusRunId = normalizeSafeSessionId(entry?.runId || '');
      const altRunId = normalizeSafeSessionId(entry?.altRunId || '');
      const runMatches = !pinnedRunId || !statusRunId || statusRunId === pinnedRunId || (altRunId && altRunId === pinnedRunId);
      const terminalStatus = runMatches ? normalizeTerminalStatus(entry?.status) : '';

      if (terminalStatus) {
        ready.push({
          sessionId: sid,
          ...(pinnedRunId || statusRunId ? { runId: pinnedRunId || statusRunId } : {}),
          status: terminalStatus,
          role: sanitizeRole(entry?.role || member?.role || '')
        });
      } else {
        pendingCount += 1;
      }
    }

    const until = batch.until === 'any' ? 'any' : 'all';
    const conditionMet = until === 'any'
      ? ready.length >= 1
      : (ready.length > 0 && pendingCount === 0);

    if (!conditionMet) {
      return {
        shouldDispatch: false,
        reason: 'condition-not-met',
        ready,
        pendingCount,
        batch
      };
    }

    // Atomic state transition: armed -> claimed -> dispatching
    const claimed = {
      ...batch,
      state: 'claimed',
      claimedAt: nowMs,
      ready,
      pendingCount,
      updatedAt: nowMs
    };
    const dispatching = {
      ...claimed,
      state: 'dispatching',
      dispatchedAt: nowMs,
      updatedAt: nowMs
    };
    atomicWriteJson(filePath, dispatching, { mode: 0o600, pretty: false });

    return {
      shouldDispatch: true,
      batchId: dispatching.batchId,
      generation: dispatching.generation,
      wakeToken: dispatching.wakeToken,
      recipientId,
      until,
      ready,
      pendingCount
    };
  });
}

export function markBatchDispatched({
  dataDir = defaultDataDir(),
  batchId = '',
  generation = 1,
  ok = false,
  error = '',
  now = Date.now
} = {}) {
  const filePath = batchFilePath(dataDir, batchId);
  if (!filePath || !existsSync(filePath)) {
    return { ok: false, reason: 'batch-not-found' };
  }
  const nowMs = nowValue(now);

  return withFileLock(`${filePath}.lock`, () => {
    const batch = readJsonSafe(filePath);
    if (!batch) return { ok: false, reason: 'batch-not-found' };
    if (batch.generation !== generation) return { ok: false, reason: 'generation-mismatch', batch };
    if (batch.state === 'acked' || batch.state === 'suppressed') {
      return { ok: true, preserved: true, batch };
    }
    const next = {
      ...batch,
      state: ok === true ? 'sent' : 'delivery_unknown',
      sentAt: ok === true ? nowMs : (batch.sentAt ?? null),
      lastError: ok === true ? '' : String(error || 'dispatch-failed').slice(0, 240),
      updatedAt: nowMs
    };
    atomicWriteJson(filePath, next, { mode: 0o600, pretty: false });
    return { ok: true, batch: next };
  });
}

export function markBatchAcked({
  dataDir = defaultDataDir(),
  batchId = '',
  sessionId = '',
  runId = '',
  ownerConversationId = '',
  now = Date.now
} = {}) {
  const nowMs = nowValue(now);
  const cleanBatchId = normalizeBatchId(batchId);
  const cleanSessionId = normalizeSafeSessionId(sessionId);
  const cleanRunId = normalizeSafeSessionId(runId);
  const cleanOwner = normalizeWakeConversationId(ownerConversationId);
  const ackedBatchIds = [];
  const matchesOwner = batch => !cleanOwner || (batch.ownerVerified === true && batch.ownerConversationId === cleanOwner);
  // Question wakes are one-shot escalations: acknowledging a completion batch must
  // never cancel a live question, and vice versa.
  const isAckable = batch => !isQuestionBatch(batch) && ACKABLE_STATES.has(batch.state);
  const matchesRun = member => member?.sessionId === cleanSessionId && (!member.runId || !cleanRunId || member.runId === cleanRunId);

  if (cleanBatchId) {
    const filePath = batchFilePath(dataDir, cleanBatchId);
    if (filePath && existsSync(filePath)) {
      withFileLock(`${filePath}.lock`, () => {
        const batch = readJsonSafe(filePath);
        if (!batch || !isAckable(batch) || !matchesOwner(batch)) return;
        const memberSids = (Array.isArray(batch.members) ? batch.members : [])
          .map(m => normalizeSafeSessionId(m?.sessionId))
          .filter(Boolean);
        const ackedSet = new Set([...(Array.isArray(batch.ackedSessionIds) ? batch.ackedSessionIds : []), ...memberSids]);
        const next = {
          ...batch,
          state: 'acked',
          ackedSessionIds: [...ackedSet],
          ackedAt: nowMs,
          updatedAt: nowMs
        };
        atomicWriteJson(filePath, next, { mode: 0o600, pretty: false });
        ackedBatchIds.push(cleanBatchId);
      });
    }
  }

  if (cleanSessionId) {
    const dir = batchesDir(dataDir);
    if (existsSync(dir)) {
      for (const name of readdirSync(dir)) {
        if (!name.endsWith('.json')) continue;
        const filePath = join(dir, name);
        const preview = readJsonSafe(filePath);
        if (!preview || !isAckable(preview) || !matchesOwner(preview)) continue;
        if (cleanBatchId && preview.batchId === cleanBatchId) continue;
        const members = Array.isArray(preview.members) ? preview.members : [];
        if (!members.some(matchesRun)) continue;

        withFileLock(`${filePath}.lock`, () => {
          const batch = readJsonSafe(filePath);
          if (!batch || !isAckable(batch) || !matchesOwner(batch)) return;
          const bMembers = Array.isArray(batch.members) ? batch.members : [];
          if (!bMembers.some(matchesRun)) return;
          const ackedSet = new Set(Array.isArray(batch.ackedSessionIds) ? batch.ackedSessionIds : []);
          ackedSet.add(cleanSessionId);
          const allMembersAcked = bMembers.length > 0 && bMembers.every(m => ackedSet.has(m.sessionId));
          const next = {
            ...batch,
            ackedSessionIds: [...ackedSet],
            ...(allMembersAcked ? { state: 'acked', ackedAt: nowMs } : {}),
            updatedAt: nowMs
          };
          atomicWriteJson(filePath, next, { mode: 0o600, pretty: false });
          if (allMembersAcked) ackedBatchIds.push(batch.batchId);
        });
      }
    }
  }

  return { ackedBatchIds };
}

function liveStatusRecordPath(dataDir, sessionId) {
  return join(dataDir, 'external-workers', 'live-status', `${sessionId}.json`);
}

function sessionRecordPath(dataDir, sessionId) {
  return join(dataDir, 'external-workers', 'sessions', `${sessionId}.json`);
}

function readLiveStatusEntry(dataDir, sessionId) {
  const wrapper = readJsonSafe(liveStatusRecordPath(dataDir, sessionId));
  const record = wrapper?.record;
  return record && typeof record === 'object' && !Array.isArray(record) ? record : null;
}

function writeLiveStatusEntry(dataDir, sessionId, record, nowMs) {
  try {
    atomicWriteJson(liveStatusRecordPath(dataDir, sessionId), {
      updatedAt: nowValue(nowMs), record
    }, { mode: 0o600, dirMode: 0o700 });
  } catch {}
}

function defaultHostPidAlive(pid) {
  if (!Number.isInteger(pid) || pid <= 0) return false;
  try {
    process.kill(pid, 0);
    return true;
  } catch (err) {
    return err?.code === 'EPERM';
  }
}

function readRecordHostPid(record) {
  for (const candidate of [record?.hostPid, record?.hostPID, record?.pid]) {
    const pid = Number(candidate);
    if (Number.isInteger(pid) && pid > 0) return pid;
  }
  return 0;
}

/**
 * Records one terminal member outcome on a batch so a reconciled crash survives a
 * later read even if the live-status file is swept away.
 */
export function recordBatchMemberResult({
  dataDir = defaultDataDir(),
  batchId = '',
  member = {},
  status = '',
  runId = '',
  role = '',
  now = Date.now
} = {}) {
  const filePath = batchFilePath(dataDir, batchId);
  if (!filePath || !existsSync(filePath)) return { ok: false, reason: 'batch-not-found' };
  const sid = normalizeSafeSessionId(member?.sessionId);
  const cleanStatus = normalizeTerminalStatus(status);
  if (!sid || !cleanStatus) return { ok: false, reason: 'invalid-member-result' };
  const nowMs = nowValue(now);

  return withFileLock(`${filePath}.lock`, () => {
    const batch = readJsonSafe(filePath);
    if (!batch) return { ok: false, reason: 'batch-not-found' };
    if (isQuestionBatch(batch) || batch.state !== 'armed') return { ok: false, reason: 'batch-not-armed' };
    const cleanRunId = normalizeSafeSessionId(runId) || normalizeSafeSessionId(member?.runId || '');
    const currentMember = batch.members.find(entry => entry.sessionId === sid);
    if (!currentMember || (currentMember.runId && currentMember.runId !== cleanRunId)) {
      return { ok: false, reason: 'member-run-mismatch' };
    }
    if (batch.ready?.some(item => item.sessionId === sid && (item.runId || '') === cleanRunId)) {
      return { ok: false, reason: 'already-recorded' };
    }
    const ready = (Array.isArray(batch.ready) ? batch.ready : [])
      .filter(item => normalizeSafeSessionId(item?.sessionId) !== sid);
    ready.push({
      sessionId: sid,
      ...(cleanRunId ? { runId: cleanRunId } : {}),
      status: cleanStatus,
      role: sanitizeRole(role || member?.role || '')
    });
    const next = {
      ...batch,
      ready,
      updatedAt: nowMs
    };
    atomicWriteJson(filePath, next, { mode: 0o600, pretty: false });
    return { ok: true, batchId: batch.batchId, ready, status: cleanStatus, sessionId: sid };
  });
}

/**
 * Atomically claims an armed batch for dispatch. `evaluateBatchWakeup` performs the
 * armed -> claimed -> dispatching transition, so this is the crash-recovery wrapper
 * that only surfaces the claim tokens when that transition really happened.
 */
export function claimBatchForDispatch({
  dataDir = defaultDataDir(),
  batchId = '',
  memberStatuses = {},
  now = Date.now
} = {}) {
  const evaluated = evaluateBatchWakeup({ dataDir, batchId, memberStatuses, now });
  if (!evaluated?.shouldDispatch) {
    return {
      ok: false,
      reason: evaluated?.reason || 'condition-not-met',
      ready: Array.isArray(evaluated?.ready) ? evaluated.ready : [],
      pendingCount: Number(evaluated?.pendingCount) || 0,
      batch: evaluated?.batch || null
    };
  }
  return {
    ok: true,
    batchId: evaluated.batchId,
    generation: evaluated.generation,
    wakeToken: evaluated.wakeToken,
    recipientId: evaluated.recipientId,
    until: evaluated.until,
    ready: evaluated.ready,
    pendingCount: evaluated.pendingCount
  };
}

function markSessionRecordStale(dataDir, sessionId, rawSession, { ts, error }) {
  if (!rawSession || rawSession.status !== 'running') return rawSession;
  const sessionStartedAt = Number(rawSession.startedAt) || ts;
  const lastAliveAt = Number(rawSession.updatedAt) > sessionStartedAt ? Number(rawSession.updatedAt) : ts;
  const nextTurns = Array.isArray(rawSession.turns)
    ? rawSession.turns.map(turn => {
        if (!turn || typeof turn !== 'object' || turn.status !== 'running') return turn;
        return { ...turn, status: 'stale', finishedAt: ts, error: error };
      })
    : rawSession.turns;
  const updated = {
    ...rawSession,
    status: 'stale',
    phase: 'stale',
    finishedAt: ts,
    updatedAt: ts,
    durationMs: Math.max(Number(rawSession.durationMs) || 0, Math.max(0, lastAliveAt - sessionStartedAt)),
    error: (typeof rawSession.error === 'string' && rawSession.error.trim()) ? rawSession.error.trim() : error,
    ...(Array.isArray(nextTurns) ? { turns: nextTurns } : {})
  };
  try {
    atomicWriteJson(sessionRecordPath(dataDir, sessionId), updated, { mode: 0o600, dirMode: 0o700 });
  } catch {}
  return updated;
}

/**
 * Resolves one batch member's current status, reconciling a dead worker host to
 * `stale` when no external reconciler already did it.
 */
function resolveBatchMemberStatus({
  dataDir,
  member,
  isPidAliveFn,
  reconciledBySession,
  nowMs
}) {
  const sid = normalizeSafeSessionId(member?.sessionId);
  if (!sid) return null;
  const already = reconciledBySession.get(sid);
  const live = readLiveStatusEntry(dataDir, sid);
  const rawSession = readJsonSafe(sessionRecordPath(dataDir, sid));
  const pinnedRunId = normalizeSafeSessionId(member?.runId || '');
  const liveRunId = normalizeSafeSessionId(live?.runId || '');
  const sessionRunId = normalizeSafeSessionId(rawSession?.runId || '');
  const role = sanitizeRole(live?.role || rawSession?.role || member?.role || '');

  const resolved = (status, runId, extraRole = role) => ({
    sessionId: sid,
    status,
    runId,
    role: extraRole
  });

  const matches = candidate => !pinnedRunId || pinnedRunId === candidate;
  if (already && matches(already.runId) && normalizeTerminalStatus(already.status)) {
    return resolved(normalizeTerminalStatus(already.status), already.runId, sanitizeRole(already.role || role));
  }

  if (live && typeof live.status === 'string' && live.status !== 'running') {
    if (matches(liveRunId) && normalizeTerminalStatus(live.status)) return resolved(normalizeTerminalStatus(live.status), liveRunId);
  }

  if (live?.status === 'running' && matches(liveRunId)) {
    const hostPid = readRecordHostPid(live);
    if (hostPid) {
      let alive = true;
      try {
        alive = Boolean(isPidAliveFn(hostPid));
      } catch {
        alive = true;
      }
      if (!alive) {
        if (liveRunId && liveRunId === sessionRunId && normalizeTerminalStatus(rawSession?.status)) {
          return resolved(normalizeTerminalStatus(rawSession.status), sessionRunId);
        }
        const errorText = 'Worker host process exited unexpectedly';
        writeLiveStatusEntry(dataDir, sid, {
          ...live,
          status: 'stale',
          phase: 'stale',
          finishedAt: nowMs,
          updatedAt: nowMs,
          durationMs: Math.max(Number(live.durationMs) || 0, Math.max(0, nowMs - (Number(live.startedAt) || nowMs))),
          error: errorText
        }, nowMs);
        if (rawSession && liveRunId === sessionRunId) markSessionRecordStale(dataDir, sid, rawSession, { ts: nowMs, error: errorText });
        return resolved('stale', liveRunId);
      }
    }
    return null;
  }

  if (rawSession && typeof rawSession.status === 'string') {
    const terminal = normalizeTerminalStatus(rawSession.status);
    if (terminal && matches(sessionRunId)) return resolved(terminal, sessionRunId, sanitizeRole(rawSession.role || role));
  }
  return null;
}

/**
 * Periodic Sidecar reconciliation for completion batches whose worker hosts died
 * without ever reporting a result. Without it an armed batch would wait forever and
 * the parent conversation would never be woken again.
 */
export async function reconcileDeadWorkerBatches({
  dataDir = defaultDataDir(),
  env = process.env,
  execFileFn = execFile,
  isPidAlive,
  reconcileFn,
  now = Date.now
} = {}) {
  const nowMs = nowValue(now);
  const empty = { ok: true, skipped: false, reconciled: [], recorded: [], dispatchedBatchIds: [] };
  if (!readExternalNativeWakeupSetting(dataDir)) {
    return { ...empty, skipped: true, reason: 'setting-disabled' };
  }
  const dir = batchesDir(dataDir);
  if (!existsSync(dir)) return { ...empty, reason: 'no-batches' };

  let batchNames = [];
  try {
    batchNames = readdirSync(dir).filter(name => name.endsWith('.json'));
  } catch {
    return { ...empty, reason: 'no-batches' };
  }

  const reconciled = [];
  if (typeof reconcileFn === 'function') {
    try {
      const outcome = await reconcileFn();
      if (Array.isArray(outcome?.reconciled)) reconciled.push(...outcome.reconciled);
    } catch {}
  }
  const reconciledBySession = new Map();
  for (const item of reconciled) {
    const sid = normalizeSafeSessionId(item?.sessionId);
    if (sid) reconciledBySession.set(sid, item);
  }

  // An explicit `isPidAlive` always wins; a non-function value means "assume every
  // host is alive" so tests can disable host probing without stubbing the pid table.
  const pidAlive = typeof isPidAlive === 'function' ? isPidAlive : defaultHostPidAlive;
  const recorded = [];
  const dispatchedBatchIds = [];

  for (const name of batchNames) {
    const preview = readJsonSafe(join(dir, name));
    if (!preview) continue;
    if (isQuestionBatch(preview)) continue;
    if (preview.ownerVerified !== true) continue;
    if (preview.state !== 'armed') continue;
    if (preview.notifyOnComplete === false) continue;
    const batchId = normalizeBatchId(preview.batchId);
    if (!batchId) continue;

    const members = Array.isArray(preview.members) ? preview.members : [];
    if (!members.length) continue;

    const memberStatuses = {};
    // Results already written to the batch survive even when the worker's live-status
    // file was swept away, so seed them before probing the filesystem again.
    for (const item of Array.isArray(preview.ready) ? preview.ready : []) {
      const sid = normalizeSafeSessionId(item?.sessionId);
      const terminal = normalizeTerminalStatus(item?.status);
      if (!sid || !terminal) continue;
      memberStatuses[sid] = {
        sessionId: sid,
        status: terminal,
        runId: normalizeSafeSessionId(item?.runId || ''),
        role: sanitizeRole(item?.role || '')
      };
    }
    for (const member of members) {
      const existing = memberStatuses[member.sessionId];
      if (existing && (!member.runId || existing.runId === member.runId)) continue;
      const resolved = resolveBatchMemberStatus({
        dataDir,
        member,
        isPidAliveFn: pidAlive,
        reconciledBySession,
        nowMs
      });
      if (!resolved) continue;
      const write = recordBatchMemberResult({
          dataDir,
          batchId,
          member,
          status: resolved.status,
          runId: resolved.runId,
          role: resolved.role,
          now: nowMs
      });
      if (write.ok) {
        recorded.push({ batchId, sessionId: resolved.sessionId, status: resolved.status });
        memberStatuses[resolved.sessionId] = resolved;
      }
    }

    // Never claim a batch into `dispatching` when no wake transport exists: that
    // would strand the parent with a batch nobody can ever deliver.
    if (!isAgentApiWakeAvailable(env)) continue;
    const claim = claimBatchForDispatch({ dataDir, batchId, memberStatuses, now: nowMs });
    if (!claim?.ok) continue;

    try {
      const wakeRes = await handleSidecarExternalWake({
        dataDir,
        batchId: claim.batchId,
        generation: claim.generation,
        wakeToken: claim.wakeToken,
        env,
        execFileFn,
        now: nowMs
      });
      if (wakeRes?.ok && !wakeRes.skipped) dispatchedBatchIds.push(claim.batchId);
    } catch {}
  }

  return {
    ok: true,
    skipped: false,
    reconciled,
    recorded,
    dispatchedBatchIds
  };
}

export function supersedeAutoSingleBatches({
  dataDir = defaultDataDir(),
  excludeBatchId = '',
  sessionIds = [],
  now = Date.now
} = {}) {
  const sessionSet = new Set((Array.isArray(sessionIds) ? sessionIds : []).map(normalizeSafeSessionId).filter(Boolean));
  if (!sessionSet.size) return { suppressedBatchIds: [] };
  const cleanExclude = normalizeBatchId(excludeBatchId);
  const dir = batchesDir(dataDir);
  if (!existsSync(dir)) return { suppressedBatchIds: [] };
  const nowMs = nowValue(now);
  const suppressedBatchIds = [];

  for (const name of readdirSync(dir)) {
    if (!name.endsWith('.json')) continue;
    const filePath = join(dir, name);
    const preview = readJsonSafe(filePath);
    if (!preview || preview.batchId === cleanExclude || preview.autoSingleWorker !== true) continue;
    if (preview.state !== 'armed' && preview.state !== 'claimed') continue;
    const members = Array.isArray(preview.members) ? preview.members : [];
    if (members.length !== 1 || !sessionSet.has(members[0]?.sessionId)) continue;

    withFileLock(`${filePath}.lock`, () => {
      const batch = readJsonSafe(filePath);
      if (!batch || batch.autoSingleWorker !== true || (batch.state !== 'armed' && batch.state !== 'claimed')) return;
      const next = {
        ...batch,
        state: 'suppressed',
        suppressedAt: nowMs,
        suppressedBy: cleanExclude || 'batch-group',
        updatedAt: nowMs
      };
      atomicWriteJson(filePath, next, { mode: 0o600, pretty: false });
      suppressedBatchIds.push(batch.batchId);
    });
  }

  return { suppressedBatchIds };
}

export function suppressBatchesForShutdown({
  dataDir = defaultDataDir(),
  sessionIds = [],
  batchIds = [],
  now = Date.now
} = {}) {
  const sessionSet = new Set((Array.isArray(sessionIds) ? sessionIds : []).map(normalizeSafeSessionId).filter(Boolean));
  const batchSet = new Set((Array.isArray(batchIds) ? batchIds : []).map(normalizeBatchId).filter(Boolean));
  if (!sessionSet.size && !batchSet.size) return { suppressedBatchIds: [] };

  const dir = batchesDir(dataDir);
  if (!existsSync(dir)) return { suppressedBatchIds: [] };
  const nowMs = nowValue(now);
  const suppressedBatchIds = [];

  for (const name of readdirSync(dir)) {
    if (!name.endsWith('.json')) continue;
    const filePath = join(dir, name);
    const preview = readJsonSafe(filePath);
    if (!preview || (preview.state !== 'armed' && preview.state !== 'claimed' && preview.state !== 'dispatching')) continue;
    const matchesBatch = batchSet.has(preview.batchId);
    const matchesSession = Array.isArray(preview.members) && preview.members.some(m => sessionSet.has(m?.sessionId));
    if (!matchesBatch && !matchesSession) continue;

    withFileLock(`${filePath}.lock`, () => {
      const batch = readJsonSafe(filePath);
      if (!batch || (batch.state !== 'armed' && batch.state !== 'claimed' && batch.state !== 'dispatching')) return;
      const next = {
        ...batch,
        state: 'suppressed',
        suppressedAt: nowMs,
        suppressedBy: 'shutdown',
        updatedAt: nowMs
      };
      atomicWriteJson(filePath, next, { mode: 0o600, pretty: false });
      suppressedBatchIds.push(batch.batchId);
    });
  }

  return { suppressedBatchIds };
}

export function buildSafeWakeupTitle({ ready = [], pendingCount = 0 } = {}) {
  const list = Array.isArray(ready) ? ready : [];
  const count = list.length;
  // A worker host that crashed is still ready for collection, but the title says so
  // explicitly so the parent never reads `stale` as `completed`.
  const staleCount = list.filter(item => item?.status === 'stale').length;
  if (count > 1) {
    return sanitizeTitle(`External Workers Ready (${count})`);
  }
  if (staleCount === 1) return sanitizeTitle('External Worker Stale');
  return 'External Worker Ready';
}

export function buildSafeWakeupEnvelope({
  batchId = '',
  generation = 1,
  ready = [],
  pendingCount = 0,
  until = 'all'
} = {}) {
  const cleanBatchId = normalizeBatchId(batchId) || 'batch_unknown';
  const cleanGen = Number.isInteger(generation) && generation > 0 ? generation : 1;
  const cleanUntil = until === 'any' ? 'any' : 'all';
  const cleanPending = Number.isInteger(pendingCount) && pendingCount >= 0 ? pendingCount : 0;

  const safeReady = [];
  for (const item of Array.isArray(ready) ? ready : []) {
    if (safeReady.length >= 20) break;
    const sid = normalizeSafeSessionId(item?.sessionId);
    if (!sid) continue;
    const runId = normalizeSafeSessionId(item?.runId || '');
    const status = normalizeTerminalStatus(item?.status) || 'completed';
    const role = sanitizeRole(item?.role || '');
    safeReady.push({
      sessionId: sid,
      ...(runId ? { runId } : {}),
      status,
      role
    });
  }

  const baseNextStep = (safeReady.length === 1 && cleanPending === 0)
    ? `Call external_wait_workers({ batchId: "${cleanBatchId}" }) or external_worker_run({ sessionId: "${safeReady[0].sessionId}", waitOnly: true }) to retrieve the completed worker result.`
    : `Call external_wait_workers({ batchId: "${cleanBatchId}" }) to retrieve the completed worker results.`;
  // A crashed worker host is reported as `stale` instead of `completed`. Add a short
  // non-intrusive recovery hint so the parent does not mistake it for a clean result.
  const staleReady = safeReady.filter(item => item.status === 'stale');
  const nextStep = staleReady.length
    ? `${baseNextStep} A stale worker host exited before finishing: reopen its task with external_team_status({ teamId, action: "reopen" }) or continue it with external_worker_run({ sessionId: "${staleReady[0].sessionId}", prompt, cwd }).`
    : baseNextStep;

  const formatEnvelope = readyList => {
    const metadata = {
      v: 1,
      event: 'external_worker_ready',
      batchId: cleanBatchId,
      generation: cleanGen,
      until: cleanUntil,
      ready: readyList,
      pendingCount: cleanPending
    };
    return `[agy-powertools external-worker wakeup]\n${JSON.stringify(metadata)}\nNext step: ${nextStep}`;
  };

  let trimmedReady = safeReady;
  let envelope = formatEnvelope(trimmedReady);
  while (envelope.length > MAX_WAKEUP_ENVELOPE_CHARS && trimmedReady.length > 1) {
    trimmedReady = trimmedReady.slice(0, trimmedReady.length - 1);
    envelope = formatEnvelope(trimmedReady);
  }
  if (envelope.length > MAX_WAKEUP_ENVELOPE_CHARS) {
    envelope = envelope.slice(0, MAX_WAKEUP_ENVELOPE_CHARS);
  }
  return envelope;
}

export function isAgentApiWakeAvailable(env = process.env) {
  const exe = typeof env?.ANTIGRAVITY_AGENTAPI_EXE === 'string' ? env.ANTIGRAVITY_AGENTAPI_EXE.trim() : '';
  const addr = typeof env?.ANTIGRAVITY_LS_ADDRESS === 'string' ? env.ANTIGRAVITY_LS_ADDRESS.trim() : '';
  return Boolean(exe && addr);
}

function invokeExecFile(execFileFn, exe, args, opts) {
  if (execFileFn === execFile || execFileFn.length >= 4) {
    return new Promise((resolvePromise, rejectPromise) => {
      execFileFn(exe, args, opts, (err, stdout, stderr) => {
        if (err) rejectPromise(err);
        else resolvePromise({ stdout, stderr });
      });
    });
  }
  return Promise.resolve(execFileFn(exe, args, opts));
}

export async function sendAgentApiWakeMessage({
  recipientId,
  title = 'External Worker Ready',
  content,
  env = process.env,
  execFileFn = execFile,
  timeoutMs = DEFAULT_AGENTAPI_TIMEOUT_MS
} = {}) {
  const cleanRecipient = normalizeWakeConversationId(recipientId);
  if (!cleanRecipient) {
    return { ok: false, code: 'invalid-recipient', error: 'Invalid recipient conversation ID' };
  }
  if (!isAgentApiWakeAvailable(env)) {
    return { ok: false, code: 'agentapi-unavailable', error: 'ANTIGRAVITY_AGENTAPI_EXE or ANTIGRAVITY_LS_ADDRESS is unavailable' };
  }
  if (typeof content !== 'string' || !content.trim()) {
    return { ok: false, code: 'invalid-content', error: 'Wake message content must be non-empty' };
  }

  const exe = env.ANTIGRAVITY_AGENTAPI_EXE.trim();
  const safeTitle = sanitizeTitle(title);
  const safeContent = content.slice(0, MAX_WAKEUP_ENVELOPE_CHARS);
  const args = ['agentapi', 'send-message', '--title', safeTitle, cleanRecipient, safeContent];
  const opts = {
    env,
    windowsHide: true,
    shell: false,
    timeout: Math.max(1000, Number(timeoutMs) || DEFAULT_AGENTAPI_TIMEOUT_MS)
  };

  try {
    await invokeExecFile(execFileFn, exe, args, opts);
    return { ok: true, recipientId: cleanRecipient };
  } catch (err) {
    return {
      ok: false,
      code: 'agentapi-failed',
      error: err?.message || String(err)
    };
  }
}

function safeTokenEquals(a, b) {
  if (typeof a !== 'string' || typeof b !== 'string') return false;
  const bufA = Buffer.from(a, 'utf8');
  const bufB = Buffer.from(b, 'utf8');
  if (bufA.length !== bufB.length || bufA.length === 0) return false;
  return timingSafeEqual(bufA, bufB);
}

function sanitizeQuestionText(raw, maxChars = MAX_QUESTION_WAKE_CHARS) {
  if (typeof raw !== 'string') return '';
  const cleaned = raw.replace(/[\r\n\x00-\x1f\x7f]+/g, ' ').replace(/\s+/g, ' ').trim();
  return cleaned ? cleaned.slice(0, maxChars) : '';
}

function sanitizeQuestionOptions(rawOptions) {
  if (!Array.isArray(rawOptions)) return [];
  const out = [];
  for (const item of rawOptions) {
    const clean = sanitizeQuestionText(item, 160);
    if (!clean || out.includes(clean)) continue;
    out.push(clean);
    if (out.length >= MAX_QUESTION_WAKE_OPTIONS) break;
  }
  return out;
}

/**
 * A question batch is one-shot: it is never armed for completion evaluation and
 * never supersedes the worker's real completion batch.
 */
function isQuestionBatch(batch) {
  return batch?.kind === 'question';
}

export function buildQuestionWakeupTitle() {
  return 'External Worker Question';
}

export function buildQuestionWakeupEnvelope({
  batchId = '',
  sessionId = '',
  runId = '',
  role = '',
  questionId = '',
  question = '',
  options = []
} = {}) {
  const cleanBatchId = normalizeBatchId(batchId) || 'batch_unknown';
  const cleanSessionId = normalizeSafeSessionId(sessionId);
  const cleanRunId = normalizeSafeSessionId(runId);
  const cleanQuestionId = normalizeQuestionWakeId(questionId);
  const cleanRole = sanitizeRole(role);
  const cleanQuestion = sanitizeQuestionText(question);
  const cleanOptions = sanitizeQuestionOptions(options);

  const metadata = {
    v: 1,
    event: 'external_worker_question',
    batchId: cleanBatchId,
    ...(cleanSessionId ? { sessionId: cleanSessionId } : {}),
    ...(cleanRunId ? { runId: cleanRunId } : {}),
    role: cleanRole,
    questionId: cleanQuestionId,
    question: cleanQuestion,
    options: cleanOptions
  };

  const prefix = '[agy-powertools external-worker question]\n<SYSTEM_MESSAGE>\n';
  const suffix = '\nAnswer via external_steer_worker with sessionId, message and replyTo (questionId), or abort via external_stop_worker.\n</SYSTEM_MESSAGE>';
  const encode = value => JSON.stringify(value).replace(/[<>]/g, ch => ch === '<' ? '\\u003c' : '\\u003e');
  const budget = MAX_QUESTION_ENVELOPE_CHARS - prefix.length - suffix.length;
  while (metadata.options.length && encode(metadata).length > budget) metadata.options.pop();
  const questionBudget = budget - encode({ ...metadata, question: '' }).length;
  let questionLength = 0;
  let used = 0;
  for (const ch of metadata.question) {
    used += encode(ch).length - 2;
    if (used > questionBudget) break;
    questionLength += ch.length;
  }
  metadata.question = metadata.question.slice(0, questionLength);
  return prefix + encode(metadata) + suffix;
}

function normalizeQuestionWakeId(value) {
  const id = typeof value === 'string' ? value.trim() : '';
  return /^[A-Za-z0-9_-]{1,64}$/.test(id) ? id : '';
}

function findVerifiedOwnerForSession(dataDir, sessionId, runId, nowMs) {
  if (!runId) return '';
  const owners = new Set(listArmedBatchesForSession({ dataDir, sessionId, runId })
    .filter(batch => batch.ownerVerified === true && nowMs - batch.updatedAt <= STALE_BATCH_MAX_AGE_MS
      && batch.members.some(member => member?.sessionId === sessionId && member.runId === runId))
    .map(batch => normalizeWakeConversationId(batch.ownerConversationId))
    .filter(Boolean));
  return owners.size === 1 ? owners.values().next().value : '';
}

/**
 * Allocates a one-shot question wake batch and pushes it through the normal wake
 * transport. Never trusts an unverified conversation id: without a verified owner
 * it falls back to an active verified batch that already references the session.
 */
export async function armAndDispatchQuestionWake({
  dataDir = defaultDataDir(),
  runtimeDir,
  sessionId,
  runId = '',
  role = '',
  questionId,
  question = '',
  options = [],
  ownerConversationId = '',
  ownerVerified = false,
  env = process.env,
  fetchFn = globalThis.fetch,
  execFileFn = execFile,
  now = Date.now
} = {}) {
  const cleanSessionId = normalizeSafeSessionId(sessionId);
  const cleanQuestionId = normalizeQuestionWakeId(questionId);
  if (!cleanSessionId || !cleanQuestionId) {
    return { ok: false, wakeDispatched: false, reason: 'invalid-question-wake' };
  }

  if (!readExternalNativeWakeupSetting(dataDir)) {
    return { ok: false, wakeDispatched: false, reason: 'setting-disabled' };
  }

  const nowMs = nowValue(now);
  let recipientId = '';
  if (ownerVerified === true) {
    recipientId = normalizeWakeConversationId(ownerConversationId);
  }
  if (!recipientId) {
    // Never trust an unverified conversation id supplied by the worker or model:
    // only an already verified active batch can name the real owner.
    recipientId = findVerifiedOwnerForSession(dataDir, cleanSessionId, normalizeSafeSessionId(runId), nowMs);
  }
  if (!recipientId) {
    return { ok: false, wakeDispatched: false, reason: 'owner-unverified' };
  }

  const cleanBatchId = allocateBatchId();
  const filePath = batchFilePath(dataDir, cleanBatchId);
  if (!filePath) return { ok: false, wakeDispatched: false, reason: 'invalid-question-wake' };
  const wakeToken = randomBytes(16).toString('hex');

  const record = {
    version: 1,
    batchId: cleanBatchId,
    kind: 'question',
    generation: 1,
    wakeToken,
    until: 'all',
    members: [{ sessionId: cleanSessionId, ...(runId ? { runId: normalizeSafeSessionId(runId) } : {}), role: sanitizeRole(role) }],
    ownerConversationId: recipientId,
    ownerVerified: true,
    notifyOnComplete: true,
    autoSingleWorker: false,
    state: 'dispatching',
    ready: [],
    pendingCount: 0,
    ackedSessionIds: [],
    question: {
      sessionId: cleanSessionId,
      runId: normalizeSafeSessionId(runId),
      role: sanitizeRole(role),
      questionId: cleanQuestionId,
      question: sanitizeQuestionText(question),
      options: sanitizeQuestionOptions(options)
    },
    createdAt: nowMs,
    updatedAt: nowMs,
    dispatchedAt: nowMs,
    claimedAt: nowMs,
    sentAt: null,
    ackedAt: null,
    suppressedAt: null,
    lastError: ''
  };

  withFileLock(`${filePath}.lock`, () => {
    atomicWriteJson(filePath, record, { mode: 0o600, pretty: false });
  });

  let dispatch;
  try {
    dispatch = await dispatchWakeViaSidecarOrLocal({
      dataDir,
      runtimeDir,
      batchId: cleanBatchId,
      generation: 1,
      wakeToken,
      env,
      fetchFn,
      execFileFn,
      now
    });
  } catch (err) {
    markBatchDispatched({ dataDir, batchId: cleanBatchId, generation: 1, ok: false, error: err?.message || String(err), now });
    return {
      ok: false,
      wakeDispatched: false,
      batchId: cleanBatchId,
      ownerConversationId: recipientId,
      reason: 'dispatch-failed',
      error: err?.message || String(err)
    };
  }

  return {
    ok: Boolean(dispatch?.ok),
    wakeDispatched: Boolean(dispatch?.ok && !dispatch.skipped),
    batchId: cleanBatchId,
    ownerConversationId: recipientId,
    ...(dispatch?.via ? { via: dispatch.via } : {}),
    ...(dispatch?.skipped ? { skipped: true, reason: dispatch.reason } : {}),
    ...(dispatch?.ok ? {} : { reason: dispatch?.code || 'dispatch-failed', error: dispatch?.error || '' })
  };
}

export async function handleSidecarExternalWake({
  dataDir = defaultDataDir(),
  batchId,
  generation,
  wakeToken,
  env = process.env,
  execFileFn = execFile,
  now = Date.now
} = {}) {
  const cleanBatchId = normalizeBatchId(batchId);
  const cleanGen = Number(generation);
  const cleanToken = typeof wakeToken === 'string' ? wakeToken.trim() : '';

  if (!cleanBatchId || !Number.isInteger(cleanGen) || cleanGen <= 0 || !SAFE_WAKE_TOKEN_RE.test(cleanToken)) {
    return {
      status: 400,
      ok: false,
      code: 'invalid-wake-request',
      error: 'Invalid batchId, generation, or wakeToken'
    };
  }

  const batch = readBatch({ dataDir, batchId: cleanBatchId });
  if (!batch) {
    return {
      status: 404,
      ok: false,
      code: 'batch-not-found',
      error: 'Batch not found'
    };
  }

  if (batch.generation !== cleanGen || !safeTokenEquals(batch.wakeToken, cleanToken)) {
    return {
      status: 403,
      ok: false,
      code: 'invalid-wake-token',
      error: 'Wake token or generation mismatch'
    };
  }

  const recipientId = normalizeWakeConversationId(batch.ownerConversationId);
  if (batch.ownerVerified !== true || !recipientId) {
    return {
      status: 403,
      ok: false,
      code: 'owner-unverified',
      error: 'Batch owner is not verified'
    };
  }

  if (batch.state === 'acked' || batch.state === 'suppressed' || batch.state === 'sent') {
    return {
      status: 200,
      ok: true,
      skipped: true,
      reason: `already-${batch.state}`
    };
  }

  if (batch.state !== 'dispatching' && batch.state !== 'claimed') {
    return {
      status: 409,
      ok: false,
      code: 'batch-not-dispatching',
      error: `Batch state is ${batch.state}`
    };
  }

  const isQuestion = isQuestionBatch(batch);
  if (isQuestion && !readExternalNativeWakeupSetting(dataDir)) {
    return { status: 200, ok: true, skipped: true, reason: 'setting-disabled' };
  }

  if (!isAgentApiWakeAvailable(env)) {
    return {
      status: 503,
      ok: false,
      code: 'agentapi-unavailable',
      error: 'ANTIGRAVITY_AGENTAPI_EXE or ANTIGRAVITY_LS_ADDRESS is unavailable'
    };
  }

  const question = isQuestion && batch.question && typeof batch.question === 'object' ? batch.question : null;
  if (isQuestion && !question) {
    return {
      status: 409,
      ok: false,
      code: 'question-batch-invalid',
      error: 'Question batch is missing its question payload'
    };
  }

  const content = isQuestion
    ? buildQuestionWakeupEnvelope({
        batchId: batch.batchId,
        sessionId: question.sessionId,
        runId: question.runId,
        role: question.role,
        questionId: question.questionId,
        question: question.question,
        options: question.options
      })
    : buildSafeWakeupEnvelope({
        batchId: batch.batchId,
        generation: batch.generation,
        ready: batch.ready,
        pendingCount: batch.pendingCount,
        until: batch.until
      });
  const title = isQuestion
    ? buildQuestionWakeupTitle()
    : buildSafeWakeupTitle({
        ready: batch.ready,
        pendingCount: batch.pendingCount
      });

  const sendRes = await sendAgentApiWakeMessage({
    recipientId,
    title,
    content,
    env,
    execFileFn
  });

  markBatchDispatched({
    dataDir,
    batchId: batch.batchId,
    generation: batch.generation,
    ok: sendRes.ok,
    error: sendRes.error || '',
    now
  });

  if (!sendRes.ok) {
    return {
      status: 502,
      ok: false,
      code: sendRes.code || 'agentapi-failed',
      error: sendRes.error || 'Failed to dispatch wake message'
    };
  }

  return {
    status: 200,
    ok: true,
    dispatched: true,
    recipientId
  };
}

export async function dispatchWakeViaSidecarOrLocal({
  dataDir = defaultDataDir(),
  runtimeDir,
  batchId,
  generation,
  wakeToken,
  env = process.env,
  fetchFn = globalThis.fetch,
  execFileFn = execFile,
  now = Date.now
} = {}) {
  const effectiveRuntimeDir = runtimeDir || join(dataDir, 'runtime');
  const records = runtimeRecords(effectiveRuntimeDir);

  if (records.length && typeof fetchFn === 'function') {
    for (const record of records) {
      try {
        const response = await fetchFn(`http://127.0.0.1:${record.port}/external-worker/wake`, {
          method: 'POST',
          headers: {
            authorization: `Bearer ${record.token}`,
            'content-type': 'application/json'
          },
          body: JSON.stringify({ batchId, generation, wakeToken }),
          signal: AbortSignal.timeout(DEFAULT_AGENTAPI_TIMEOUT_MS)
        });
        let body = null;
        try { body = await response.json(); } catch {}
        if (response.ok && body?.ok === true) {
          return {
            ok: true,
            via: 'sidecar',
            skipped: Boolean(body.skipped),
            ...(body.reason ? { reason: body.reason } : {})
          };
        }
        if (response.status === 400 || response.status === 403 || response.status === 404 || response.status === 409) {
          markBatchDispatched({
            dataDir,
            batchId,
            generation,
            ok: false,
            error: body?.error || `HTTP ${response.status}`,
            now
          });
          return {
            ok: false,
            via: 'sidecar',
            status: response.status,
            code: body?.code || 'sidecar-rejected',
            error: body?.error || `Sidecar rejected wake request (HTTP ${response.status})`
          };
        }
      } catch {
        // Try next runtime record or fall back to local agentapi.
      }
    }
  }

  if (isAgentApiWakeAvailable(env)) {
    const localRes = await handleSidecarExternalWake({
      dataDir,
      batchId,
      generation,
      wakeToken,
      env,
      execFileFn,
      now
    });
    return {
      ok: localRes.ok,
      via: 'local-agentapi',
      ...(localRes.skipped ? { skipped: true, reason: localRes.reason } : {}),
      ...(!localRes.ok ? { code: localRes.code, error: localRes.error } : {})
    };
  }

  markBatchDispatched({
    dataDir,
    batchId,
    generation,
    ok: false,
    error: 'no-wake-transport',
    now
  });
  return {
    ok: false,
    via: 'none',
    code: 'no-wake-transport',
    error: 'Neither live Sidecar nor local agentapi wake transport is available'
  };
}

export function isPreToolHookConfigured(pluginRoot = DEFAULT_PLUGIN_ROOT) {
  try {
    const hooksPath = join(pluginRoot, 'hooks.json');
    if (!existsSync(hooksPath)) return false;
    const cfg = JSON.parse(readFileSync(hooksPath, 'utf8'));
    const entry = cfg?.['agy-powertools/external-wakeup'];
    return Boolean(entry && entry.enabled !== false && Array.isArray(entry.PreToolUse) && entry.PreToolUse.length > 0);
  } catch {
    return false;
  }
}

export function readExternalNativeWakeupSetting(dataDir = defaultDataDir()) {
  try {
    const settingsPath = join(dataDir, 'settings.json');
    if (!existsSync(settingsPath)) return true;
    const parsed = JSON.parse(readFileSync(settingsPath, 'utf8'));
    if (parsed && typeof parsed === 'object' && Object.hasOwn(parsed, 'externalNativeWakeup')) {
      return parsed.externalNativeWakeup !== false;
    }
  } catch {}
  return true;
}

export async function probeWakeupCapability({
  dataDir = defaultDataDir(),
  runtimeDir,
  env = process.env,
  fetchFn = globalThis.fetch,
  pluginRoot = DEFAULT_PLUGIN_ROOT
} = {}) {
  const effectiveRuntimeDir = runtimeDir || join(dataDir, 'runtime');
  const preToolHookConfigured = isPreToolHookConfigured(pluginRoot);
  const records = runtimeRecords(effectiveRuntimeDir);

  let sidecarAvailable = false;
  let sidecarWakeCapable = false;

  if (records.length && typeof fetchFn === 'function') {
    for (const record of records) {
      try {
        const response = await fetchFn(`http://127.0.0.1:${record.port}/health`, {
          headers: { authorization: `Bearer ${record.token}` },
          signal: AbortSignal.timeout(1200)
        });
        if (!response.ok) continue;
        const body = await response.json();
        if (body?.id === 'agy-powertools') {
          sidecarAvailable = true;
          if (body.externalWakeCapable === true) {
            sidecarWakeCapable = true;
            break;
          }
        }
      } catch {
        // Ignore stale or unreachable runtime entries.
      }
    }
  }

  const localAvailable = isAgentApiWakeAvailable(env);
  const via = sidecarWakeCapable
    ? 'sidecar'
    : (localAvailable ? 'local-agentapi' : 'none');

  return {
    nativePushAvailable: via !== 'none',
    via,
    sidecarAvailable,
    preToolHookConfigured
  };
}
