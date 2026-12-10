import {
  closeSync,
  existsSync,
  mkdirSync,
  openSync,
  readFileSync,
  unlinkSync
} from 'node:fs';
import { dirname, join } from 'node:path';
import { atomicWriteJson, syncWaitMs } from './atomic-fs.mjs';

/**
 * Mid-flight parent <-> child live communication channel for Direct-API workers.
 *
 * Two independent primitives share one small file per worker session:
 * - Steering messages: parent (or user) injected guidance consumed before the
 *   next LLM turn, so a running worker can be redirected without a restart.
 * - Worker questions: a worker can block on `ask_parent` until an answer (or a
 *   fresh steering message) arrives, which also wakes the owning conversation.
 *
 * Everything is file backed and dependency free so the MCP server, the worker
 * process and the Powertools UI read the same state.
 */

export const WORKERS_DIR_NAME = 'external-workers';
export const COMMS_DIR_NAME = 'comms';
export const COMMS_RECORD_VERSION = 1;

export const MAX_STEER_MESSAGE_CHARS = 8000;
export const MAX_STEER_MESSAGES_PER_SESSION = 64;
export const MAX_QUESTION_CHARS = 2000;
export const MAX_QUESTION_OPTIONS = 6;
export const MAX_QUESTION_OPTION_CHARS = 160;
export const MAX_QUESTIONS_PER_RUN = 5;
export const DEFAULT_ASK_PARENT_WAIT_MS = 180_000;
export const MAX_ASK_PARENT_WAIT_MS = 600_000;
export const STEER_WAIT_POLL_MS = 200;
export const COMMS_LOCK_TIMEOUT_MS = 2_500;
export const MAX_SAFE_ID_CHARS = 128;

export const QUESTION_STATUSES = Object.freeze(['pending', 'answered', 'timed_out', 'aborted', 'failed', 'completed']);

const SAFE_ID_RE = /^[A-Za-z0-9][A-Za-z0-9_-]{2,127}$/;
const SAFE_QUESTION_ID_RE = /^[A-Za-z0-9][A-Za-z0-9_-]{0,63}$/;
const WINDOWS_DEVICE_NAME_RE = /^(?:CON|PRN|AUX|NUL|COM[1-9]|LPT[1-9])$/i;
const ABORTED_RESOLUTION_STATUSES = new Set(['aborted', 'failed', 'completed', 'timed_out']);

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

/**
 * Session ids become file names, so reject traversal, separators, and Windows
 * reserved device names before touching the filesystem.
 */
export function normalizeCommsSessionId(raw) {
  if (typeof raw !== 'string') return '';
  const clean = raw.trim();
  if (!clean || clean.length > MAX_SAFE_ID_CHARS) return '';
  if (clean.includes('..') || clean.includes('/') || clean.includes('\\')) return '';
  if (!SAFE_ID_RE.test(clean)) return '';
  if (WINDOWS_DEVICE_NAME_RE.test(clean)) return '';
  return clean;
}

export function normalizeCommsQuestionId(raw) {
  if (typeof raw !== 'string') return '';
  const clean = raw.trim();
  if (!clean) return '';
  if (clean.includes('..') || clean.includes('/') || clean.includes('\\')) return '';
  return SAFE_QUESTION_ID_RE.test(clean) ? clean : '';
}

export function commsDirPath(dataDir) {
  return join(dataDir, WORKERS_DIR_NAME, COMMS_DIR_NAME);
}

export function commsFilePath(dataDir, sessionId) {
  const clean = normalizeCommsSessionId(sessionId);
  if (!clean) return '';
  return join(commsDirPath(dataDir), `${clean}.json`);
}

export function commsLockPath(dataDir, sessionId) {
  const clean = normalizeCommsSessionId(sessionId);
  if (!clean) return '';
  return join(commsDirPath(dataDir), `${clean}.lock`);
}

function withFileLock(lockPath, fn) {
  if (!lockPath) return failure('invalid-session-id', 'Invalid sessionId format');
  mkdirSync(dirname(lockPath), { recursive: true, mode: 0o700 });
  const deadline = performance.now() + COMMS_LOCK_TIMEOUT_MS;
  let attempt = 0;

  while (performance.now() < deadline) {
    let fd;
    try {
      fd = openSync(lockPath, 'wx', 0o600);
    } catch (err) {
      if (err?.code !== 'EEXIST') throw err;
      // Age alone never distinguishes an abandoned lock from a paused writer,
      // so keep waiting for the owner instead of stealing the lock.
      attempt += 1;
      syncWaitMs(Math.min(25, 5 + attempt * 3));
      continue;
    }
    try {
      return fn();
    } finally {
      try { closeSync(fd); } catch {}
      try { unlinkSync(lockPath); } catch {}
    }
  }
  return failure('steer-lock-busy', 'The live comms channel is locked by another writer');
}

function makeCommsRecord(sessionId, nowMs) {
  return {
    version: COMMS_RECORD_VERSION,
    sessionId,
    createdAt: nowMs,
    updatedAt: nowMs,
    nextMessageSeq: 1,
    nextQuestionSeq: 1,
    messages: [],
    questions: []
  };
}

function readCommsUnlocked(filePath) {
  if (!filePath || !existsSync(filePath)) return null;
  try {
    const parsed = JSON.parse(readFileSync(filePath, 'utf8'));
    if (!parsed || typeof parsed !== 'object') return null;
    if (!Array.isArray(parsed.messages)) parsed.messages = [];
    if (!Array.isArray(parsed.questions)) parsed.questions = [];
    if (!Number.isFinite(parsed.nextMessageSeq) || parsed.nextMessageSeq < 1) {
      parsed.nextMessageSeq = parsed.messages.length + 1;
    }
    if (!Number.isFinite(parsed.nextQuestionSeq) || parsed.nextQuestionSeq < 1) {
      parsed.nextQuestionSeq = parsed.questions.length + 1;
    }
    return parsed;
  } catch {
    return null;
  }
}

function writeCommsUnlocked(filePath, record) {
  atomicWriteJson(filePath, record, { mode: 0o600, dirMode: 0o700, pretty: false });
}

function normalizeOptions(options) {
  if (!Array.isArray(options)) return [];
  const out = [];
  for (const item of options) {
    if (typeof item !== 'string') continue;
    const clean = truncate(item.trim(), MAX_QUESTION_OPTION_CHARS);
    if (!clean || out.includes(clean)) continue;
    out.push(clean);
    if (out.length >= MAX_QUESTION_OPTIONS) break;
  }
  return out;
}

function normalizeSender(raw) {
  return raw === 'user' ? 'user' : 'parent';
}

function pendingMessageList(record) {
  return record.messages.filter(msg => msg && msg.deliveredAt === null);
}

/**
 * Appends one parent/user steering message and resolves a pending question when
 * the message answers it (explicit replyTo, else the single active question).
 */
export function enqueueSteeringMessage({
  dataDir,
  sessionId,
  sender = 'parent',
  body,
  replyTo = '',
  now = Date.now
} = {}) {
  const cleanSessionId = normalizeCommsSessionId(sessionId);
  if (!cleanSessionId) {
    return failure('invalid-session-id', 'sessionId must be 3 to 128 letters, digits, dashes, or underscores');
  }
  const text = typeof body === 'string' ? body.trim() : '';
  if (!text) return failure('invalid-message', 'message must be a non-empty string');
  if (text.length > MAX_STEER_MESSAGE_CHARS) {
    return failure('invalid-message', `message must be at most ${MAX_STEER_MESSAGE_CHARS} characters`);
  }
  const filePath = commsFilePath(dataDir, cleanSessionId);
  if (!filePath) return failure('invalid-session-id', 'Invalid sessionId format');
  const lockPath = commsLockPath(dataDir, cleanSessionId);
  const nowMs = nowValue(now);
  const cleanReplyTo = normalizeCommsQuestionId(replyTo);

  return withFileLock(lockPath, () => {
    const record = readCommsUnlocked(filePath) || makeCommsRecord(cleanSessionId, nowMs);
    if (record.messages.length >= MAX_STEER_MESSAGES_PER_SESSION) {
      return failure(
        'steer-message-limit',
        `This worker already received ${MAX_STEER_MESSAGES_PER_SESSION} steering messages; send one consolidated instruction instead`
      );
    }
    const seq = Number.isFinite(record.nextMessageSeq) && record.nextMessageSeq > 0
      ? Math.floor(record.nextMessageSeq)
      : record.messages.length + 1;
    record.nextMessageSeq = seq + 1;
    const message = {
      id: `steer_${seq}`,
      sender: normalizeSender(sender),
      body: text,
      replyTo: cleanReplyTo,
      createdAt: nowMs,
      deliveredAt: null
    };
    record.messages.push(message);

    let resolvedQuestionId = '';
    const pending = record.questions.filter(question => question?.status === 'pending');
    const target = cleanReplyTo
      ? pending.find(question => question.id === cleanReplyTo)
      : (pending.length === 1 ? pending[0] : null);
    if (target) {
      target.status = 'answered';
      target.answer = text;
      target.answerId = message.id;
      target.resolvedAt = nowMs;
      resolvedQuestionId = target.id;
    }

    record.updatedAt = nowMs;
    writeCommsUnlocked(filePath, record);
    return {
      ok: true,
      sessionId: cleanSessionId,
      message: { ...message },
      messageId: message.id,
      resolvedQuestionId,
      pendingSteeringCount: pendingMessageList(record).length
    };
  });
}

/**
 * Atomically marks every undelivered steering message as delivered and returns
 * them, so guidance is injected exactly once even across concurrent readers.
 */
export function consumePendingSteeringMessages({ dataDir, sessionId, now = Date.now } = {}) {
  const cleanSessionId = normalizeCommsSessionId(sessionId);
  if (!cleanSessionId) {
    return failure('invalid-session-id', 'sessionId must be 3 to 128 letters, digits, dashes, or underscores');
  }
  const filePath = commsFilePath(dataDir, cleanSessionId);
  if (!filePath || !existsSync(filePath)) return { ok: true, sessionId: cleanSessionId, messages: [] };
  const lockPath = commsLockPath(dataDir, cleanSessionId);
  const nowMs = nowValue(now);

  return withFileLock(lockPath, () => {
    const record = readCommsUnlocked(filePath);
    if (!record) return { ok: true, sessionId: cleanSessionId, messages: [] };
    const pending = pendingMessageList(record);
    if (!pending.length) return { ok: true, sessionId: cleanSessionId, messages: [] };
    for (const msg of pending) msg.deliveredAt = nowMs;
    record.updatedAt = nowMs;
    writeCommsUnlocked(filePath, record);
    return { ok: true, sessionId: cleanSessionId, messages: pending.map(msg => ({ ...msg })) };
  });
}

/**
 * Records one worker question. At most one question may be pending at a time and
 * each run may ask at most MAX_QUESTIONS_PER_RUN times.
 */
export function createWorkerQuestion({
  dataDir,
  sessionId,
  runId,
  question,
  options = [],
  now = Date.now
} = {}) {
  const cleanSessionId = normalizeCommsSessionId(sessionId);
  if (!cleanSessionId) {
    return failure('invalid-session-id', 'sessionId must be 3 to 128 letters, digits, dashes, or underscores');
  }
  const text = typeof question === 'string' ? question.trim() : '';
  if (!text) return failure('invalid-question', 'question must be a non-empty string');
  if (text.length > MAX_QUESTION_CHARS) {
    return failure('invalid-question', `question must be at most ${MAX_QUESTION_CHARS} characters`);
  }
  const cleanRunId = typeof runId === 'string' ? runId.trim().slice(0, MAX_SAFE_ID_CHARS) : '';
  const cleanOptions = normalizeOptions(options);
  const filePath = commsFilePath(dataDir, cleanSessionId);
  if (!filePath) return failure('invalid-session-id', 'Invalid sessionId format');
  const lockPath = commsLockPath(dataDir, cleanSessionId);
  const nowMs = nowValue(now);

  return withFileLock(lockPath, () => {
    const record = readCommsUnlocked(filePath) || makeCommsRecord(cleanSessionId, nowMs);
    if (record.questions.some(entry => entry?.status === 'pending')) {
      return failure('question-already-pending', 'A question is already waiting for the parent; wait for its answer before asking again');
    }
    if (cleanRunId) {
      const asked = record.questions.filter(entry => entry?.runId === cleanRunId).length;
      if (asked >= MAX_QUESTIONS_PER_RUN) {
        return failure(
          'question-limit-reached',
          `This run already asked ${MAX_QUESTIONS_PER_RUN} questions; proceed with the best supported interpretation`
        );
      }
    }
    const seq = Number.isFinite(record.nextQuestionSeq) && record.nextQuestionSeq > 0
      ? Math.floor(record.nextQuestionSeq)
      : record.questions.length + 1;
    record.nextQuestionSeq = seq + 1;
    const entry = {
      id: `q_${seq}`,
      runId: cleanRunId,
      question: text,
      options: cleanOptions,
      status: 'pending',
      createdAt: nowMs,
      answer: '',
      answerId: '',
      resolvedAt: null
    };
    record.questions.push(entry);
    record.updatedAt = nowMs;
    writeCommsUnlocked(filePath, record);
    return { ok: true, sessionId: cleanSessionId, question: { ...entry } };
  });
}

function resolveQuestionUnlocked(filePath, record, questionId, status, nowMs) {
  const question = record.questions.find(entry => entry?.id === questionId);
  if (!question || question.status !== 'pending') return question || null;
  question.status = status;
  question.resolvedAt = nowMs;
  record.updatedAt = nowMs;
  writeCommsUnlocked(filePath, record);
  return question;
}

/**
 * Zero-token polling wait. Returns as soon as the question is answered or an
 * undelivered steering message can be bound as the answer, so the same guidance
 * is never injected twice.
 */
export async function waitForQuestionAnswer({
  dataDir,
  sessionId,
  questionId,
  waitMs = DEFAULT_ASK_PARENT_WAIT_MS,
  signal,
  pollMs = STEER_WAIT_POLL_MS,
  now = Date.now
} = {}) {
  const cleanSessionId = normalizeCommsSessionId(sessionId);
  if (!cleanSessionId) {
    return failure('invalid-session-id', 'sessionId must be 3 to 128 letters, digits, dashes, or underscores');
  }
  const cleanQuestionId = normalizeCommsQuestionId(questionId);
  if (!cleanQuestionId) return failure('invalid-question-id', 'Invalid questionId format');
  const filePath = commsFilePath(dataDir, cleanSessionId);
  const lockPath = commsLockPath(dataDir, cleanSessionId);
  const budgetMs = clampInt(waitMs, 0, MAX_ASK_PARENT_WAIT_MS, DEFAULT_ASK_PARENT_WAIT_MS);
  const intervalMs = clampInt(pollMs, 20, 5_000, STEER_WAIT_POLL_MS);

  const answeredResult = (question, message) => ({
    ok: true,
    answered: true,
    status: 'answered',
    questionId: cleanQuestionId,
    answer: question.answer || '',
    sender: message?.sender || 'parent',
    messageId: question.answerId || '',
    message: 'Parent guidance received.'
  });

  const inspect = () => withFileLock(lockPath, () => {
    const record = readCommsUnlocked(filePath);
    if (!record) return failure('question-not-found', `Question not found: ${cleanQuestionId}`);
    const question = record.questions.find(entry => entry?.id === cleanQuestionId);
    if (!question) return failure('question-not-found', `Question not found: ${cleanQuestionId}`);
    if (question.status === 'answered') {
      const message = record.messages.find(entry => entry?.id === question.answerId) || null;
      // The answering message is delivered as part of the answer, so the next
      // turn must never inject the same guidance a second time.
      if (message && message.deliveredAt === null) {
        message.deliveredAt = nowValue(now);
        record.updatedAt = message.deliveredAt;
        writeCommsUnlocked(filePath, record);
      }
      return { done: true, result: answeredResult(question, message) };
    }
    if (question.status !== 'pending') {
      return {
        done: true,
        result: {
          ok: true,
          answered: false,
          status: question.status || 'aborted',
          questionId: cleanQuestionId,
          message: question.status === 'timed_out'
            ? 'No parent guidance arrived before the wait budget expired.'
            : 'The parent channel closed before answering.'
        }
      };
    }
    const nowMs = nowValue(now);
    const undelivered = record.messages.find(entry => entry && entry.deliveredAt === null);
    if (undelivered) {
      // Bind the guidance as the answer AND mark it delivered under the same lock
      // so the next turn never sees the same text twice.
      undelivered.deliveredAt = nowMs;
      question.status = 'answered';
      question.answer = undelivered.body;
      question.answerId = undelivered.id;
      question.resolvedAt = nowMs;
      record.updatedAt = nowMs;
      writeCommsUnlocked(filePath, record);
      return { done: true, result: answeredResult(question, undelivered) };
    }
    return { done: false };
  });

  const finalize = status => withFileLock(lockPath, () => {
    const record = readCommsUnlocked(filePath);
    if (!record) return status;
    resolveQuestionUnlocked(filePath, record, cleanQuestionId, status, nowValue(now));
    return status;
  });

  const startedAt = performance.now();
  const deadline = startedAt + budgetMs;
  for (;;) {
    if (signal?.aborted) {
      finalize('aborted');
      return {
        ok: true,
        answered: false,
        status: 'aborted',
        questionId: cleanQuestionId,
        message: 'The worker was aborted while waiting for parent guidance.'
      };
    }

    const state = inspect();
    if (state?.done) return state.result;
    // A transient lock collision is retried; a real failure surfaces immediately.
    if (state && state.ok === false && state.code !== 'steer-lock-busy') return state;

    const remaining = deadline - performance.now();
    if (remaining <= 0) {
      finalize('timed_out');
      return {
        ok: true,
        answered: false,
        status: 'timed_out',
        questionId: cleanQuestionId,
        message: 'No parent guidance arrived before the wait budget expired; continue with the best supported interpretation and state the assumption.'
      };
    }

    await sleepWithSignal(Math.min(intervalMs, Math.max(1, Math.ceil(remaining))), signal);
  }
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
    timer = setTimeout(finish, ms);
  });
}

/**
 * Read-only snapshot used by getWorkerStatus and getSessionDetail.
 */
export function getWorkerCommsState({ dataDir, sessionId } = {}) {
  const cleanSessionId = normalizeCommsSessionId(sessionId);
  if (!cleanSessionId) return { pendingQuestion: null, pendingSteeringCount: 0, questions: [], messages: [] };
  const record = readCommsUnlocked(commsFilePath(dataDir, cleanSessionId));
  if (!record) return { pendingQuestion: null, pendingSteeringCount: 0, questions: [], messages: [] };
  const pending = record.questions.find(entry => entry?.status === 'pending') || null;
  return {
    pendingQuestion: pending
      ? {
          id: pending.id,
          question: pending.question,
          options: Array.isArray(pending.options) ? [...pending.options] : [],
          createdAt: Number(pending.createdAt) || 0
        }
      : null,
    pendingSteeringCount: pendingMessageList(record).length,
    questions: record.questions.map(entry => ({ ...entry })),
    messages: record.messages.map(entry => ({ ...entry }))
  };
}

/**
 * Resolves lingering pending questions when a run exits, crashes, or is aborted.
 */
export function resolveAbandonedQuestions({
  dataDir,
  sessionId,
  runId = '',
  status = 'aborted',
  now = Date.now
} = {}) {
  const cleanSessionId = normalizeCommsSessionId(sessionId);
  if (!cleanSessionId) {
    return failure('invalid-session-id', 'sessionId must be 3 to 128 letters, digits, dashes, or underscores');
  }
  const resolvedStatus = ABORTED_RESOLUTION_STATUSES.has(status) ? status : 'aborted';
  const filePath = commsFilePath(dataDir, cleanSessionId);
  if (!filePath || !existsSync(filePath)) {
    return { ok: true, sessionId: cleanSessionId, resolvedQuestionIds: [] };
  }
  const lockPath = commsLockPath(dataDir, cleanSessionId);
  const cleanRunId = typeof runId === 'string' ? runId.trim() : '';
  const nowMs = nowValue(now);

  return withFileLock(lockPath, () => {
    const record = readCommsUnlocked(filePath);
    if (!record) return { ok: true, sessionId: cleanSessionId, resolvedQuestionIds: [] };
    const resolvedQuestionIds = [];
    for (const entry of record.questions) {
      if (!entry || entry.status !== 'pending') continue;
      if (cleanRunId && entry.runId && entry.runId !== cleanRunId) continue;
      entry.status = resolvedStatus;
      entry.resolvedAt = nowMs;
      resolvedQuestionIds.push(entry.id);
    }
    if (resolvedQuestionIds.length) {
      record.updatedAt = nowMs;
      writeCommsUnlocked(filePath, record);
    }
    return { ok: true, sessionId: cleanSessionId, resolvedQuestionIds };
  });
}

/**
 * Removes the comms file and lock when a worker session is deleted.
 */
export function deleteWorkerComms({ dataDir, sessionId } = {}) {
  const cleanSessionId = normalizeCommsSessionId(sessionId);
  if (!cleanSessionId) return { ok: true, deleted: false };
  let deleted = false;
  for (const filePath of [commsFilePath(dataDir, cleanSessionId), commsLockPath(dataDir, cleanSessionId)]) {
    if (!filePath || !existsSync(filePath)) continue;
    try {
      unlinkSync(filePath);
      deleted = true;
    } catch {}
  }
  return { ok: true, sessionId: cleanSessionId, deleted };
}
