import fs from 'node:fs';
import path from 'node:path';

// ---------------------------------------------------------------------------
// Gold reference repository: ext-ts-workflow (pure Node ESM, zero deps)
// ---------------------------------------------------------------------------

const PACKAGE_JSON = `{
  "name": "ext-ts-workflow",
  "version": "0.1.0",
  "private": true,
  "type": "module",
  "scripts": {
    "test": "node --test"
  }
}
`;

const EVENT_LOG_GOLD = `function cloneValue(value) {
  return structuredClone(value);
}

export class VersionConflictError extends Error {
  constructor(workflowId, expectedVersion, actualVersion) {
    super(
      \`Version conflict for workflow "\${workflowId}": expected \${expectedVersion}, actual \${actualVersion}\`,
    );
    this.name = 'VersionConflictError';
    this.code = 'VERSION_CONFLICT';
    this.workflowId = workflowId;
    this.expectedVersion = expectedVersion;
    this.actualVersion = actualVersion;
  }
}

export class EventLog {
  constructor() {
    this._streams = new Map();
    this._receipts = new Map();
    this._snapshots = new Map();
  }

  _ensureStream(workflowId) {
    if (!this._streams.has(workflowId)) {
      this._streams.set(workflowId, []);
    }
    return this._streams.get(workflowId);
  }

  _ensureReceipts(workflowId) {
    if (!this._receipts.has(workflowId)) {
      this._receipts.set(workflowId, new Map());
    }
    return this._receipts.get(workflowId);
  }

  getVersion(workflowId) {
    const stream = this._streams.get(workflowId);
    return stream ? stream.length : 0;
  }

  getEvents(workflowId, afterSeq = 0) {
    const stream = this._streams.get(workflowId) ?? [];
    return stream
      .filter((event) => event.seq > afterSeq)
      .map((event) => cloneValue(event));
  }

  hasCommand(workflowId, commandId) {
    const receipts = this._receipts.get(workflowId);
    return receipts ? receipts.has(commandId) : false;
  }

  getReceipt(workflowId, commandId) {
    const receipts = this._receipts.get(workflowId);
    if (!receipts || !receipts.has(commandId)) {
      return null;
    }
    return cloneValue(receipts.get(commandId));
  }

  append(workflowId, eventInput, options = {}) {
    const { expectedVersion, commandId } = options;
    const receipts = this._ensureReceipts(workflowId);

    if (commandId != null && receipts.has(commandId)) {
      const prior = cloneValue(receipts.get(commandId));
      return {
        ...prior,
        duplicated: true,
      };
    }

    const stream = this._ensureStream(workflowId);
    const currentVersion = stream.length;

    if (expectedVersion !== undefined && expectedVersion !== currentVersion) {
      throw new VersionConflictError(workflowId, expectedVersion, currentVersion);
    }

    const seq = currentVersion + 1;
    const record = {
      seq,
      workflowId,
      type: eventInput.type,
      payload: cloneValue(eventInput.payload ?? {}),
    };

    stream.push(record);

    const receipt = {
      version: seq,
      event: cloneValue(record),
      duplicated: false,
    };

    if (commandId != null) {
      receipts.set(commandId, cloneValue(receipt));
    }

    return receipt;
  }

  _cloneSnapshotState(state) {
    return cloneValue(state);
  }

  saveSnapshot(workflowId, version, state, savedAtTick = 0) {
    const snapshot = {
      workflowId,
      version,
      savedAtTick,
      state: this._cloneSnapshotState(state),
    };
    this._snapshots.set(workflowId, snapshot);
    return cloneValue(snapshot);
  }

  getSnapshot(workflowId) {
    const snapshot = this._snapshots.get(workflowId);
    return snapshot ? cloneValue(snapshot) : null;
  }

  readHydrationPlan(workflowId) {
    const snapshot = this.getSnapshot(workflowId);
    const stream = this._streams.get(workflowId) ?? [];
    if (!snapshot) {
      return {
        snapshot: null,
        deltaEvents: stream.map((event) => cloneValue(event)),
      };
    }

    const deltaEvents = stream
      .filter((event) => event.seq > snapshot.version)
      .map((event) => cloneValue(event));

    return {
      snapshot,
      deltaEvents,
    };
  }
}
`;

const STATE_MACHINE_GOLD = `export const TERMINAL_STATUSES = new Set([
  'completed',
  'failed',
  'compensated',
  'compensation_failed',
  'dead_letter',
  'partial_failed',
]);

export const ALLOWED_TRANSITIONS = {
  pending: new Set(['running', 'failed']),
  running: new Set([
    'completed',
    'failed',
    'compensating',
    'dead_letter',
    'partial_failed',
  ]),
  compensating: new Set(['compensated', 'compensation_failed']),
  completed: new Set(),
  failed: new Set(),
  compensated: new Set(),
  compensation_failed: new Set(),
  dead_letter: new Set(),
  partial_failed: new Set(),
};

export class InvalidTransitionError extends Error {
  constructor(workflowId, from, to) {
    super(\`Invalid workflow transition for "\${workflowId}": \${from} -> \${to}\`);
    this.name = 'InvalidTransitionError';
    this.code = 'INVALID_TRANSITION';
    this.workflowId = workflowId;
    this.from = from;
    this.to = to;
  }
}

export function isTerminalStatus(status) {
  return TERMINAL_STATUSES.has(status);
}

export function canTransition(from, to) {
  const allowed = ALLOWED_TRANSITIONS[from];
  return Boolean(allowed && allowed.has(to));
}

export function assertTransition(workflowId, from, to) {
  if (!canTransition(from, to)) {
    throw new InvalidTransitionError(workflowId, from, to);
  }
}

export function shouldDeadLetterOnTimeout(attempts, maxAttempts) {
  return attempts >= maxAttempts;
}

export function createInitialState(workflowId) {
  return {
    workflowId,
    status: 'pending',
    version: 0,
    steps: {},
    completedSteps: [],
    compensatedSteps: [],
    compensationErrors: {},
    barrier: null,
    deadLetterReason: null,
    data: {},
  };
}

export function applyEventToState(currentState, event) {
  const state = structuredClone(currentState);
  const payload = event.payload ?? {};

  switch (event.type) {
    case 'WORKFLOW_STARTED': {
      assertTransition(state.workflowId, state.status, 'running');
      state.status = 'running';
      if (payload.initialData && typeof payload.initialData === 'object') {
        state.data = { ...state.data, ...structuredClone(payload.initialData) };
      }
      break;
    }

    case 'STATE_PATCHED': {
      if (payload.patch && typeof payload.patch === 'object') {
        state.data = { ...state.data, ...structuredClone(payload.patch) };
      }
      break;
    }

    case 'COUNTER_ADDED': {
      const key = payload.key;
      const delta = Number(payload.delta ?? 0);
      const prev = Number(state.data[key] ?? 0);
      state.data[key] = prev + delta;
      break;
    }

    case 'STEP_STARTED': {
      const { stepId, maxAttempts = 3, timeoutTicks = 10 } = payload;
      const prev = state.steps[stepId];
      const attempts = (prev?.attempts ?? 0) + 1;
      state.steps[stepId] = {
        status: 'running',
        attempts,
        maxAttempts,
        timeoutTicks,
        output: prev?.output ?? null,
        error: null,
        compensated: prev?.compensated ?? false,
      };
      break;
    }

    case 'STEP_COMPLETED': {
      const { stepId, output = null } = payload;
      const prev = state.steps[stepId] ?? {
        attempts: 1,
        maxAttempts: 1,
        timeoutTicks: 10,
        compensated: false,
      };
      state.steps[stepId] = {
        ...prev,
        status: 'completed',
        output: structuredClone(output),
        error: null,
      };
      if (!state.completedSteps.includes(stepId)) {
        state.completedSteps.push(stepId);
      }
      break;
    }

    case 'STEP_FAILED': {
      const { stepId, error = 'step_failed' } = payload;
      const prev = state.steps[stepId] ?? {
        attempts: 1,
        maxAttempts: 1,
        timeoutTicks: 10,
        compensated: false,
      };
      state.steps[stepId] = {
        ...prev,
        status: 'failed',
        error,
      };
      break;
    }

    case 'STEP_TIMED_OUT': {
      const { stepId } = payload;
      const prev = state.steps[stepId];
      if (prev) {
        const deadLetter = shouldDeadLetterOnTimeout(prev.attempts, prev.maxAttempts);
        state.steps[stepId] = {
          ...prev,
          status: deadLetter ? 'timed_out' : 'retrying',
          error: 'timeout',
        };
      }
      break;
    }

    case 'COMPENSATION_STARTED': {
      if (state.status !== 'compensating') {
        assertTransition(state.workflowId, state.status, 'compensating');
        state.status = 'compensating';
      }
      break;
    }

    case 'STEP_COMPENSATED': {
      const { stepId } = payload;
      if (state.steps[stepId]) {
        state.steps[stepId].compensated = true;
      }
      if (!state.compensatedSteps.includes(stepId)) {
        state.compensatedSteps.push(stepId);
      }
      break;
    }

    case 'STEP_COMPENSATION_FAILED': {
      const { stepId, error = 'compensation_error' } = payload;
      state.compensationErrors[stepId] = error;
      break;
    }

    case 'COMPENSATION_FINISHED': {
      const outcome = payload.outcome === 'compensation_failed'
        ? 'compensation_failed'
        : 'compensated';
      if (state.status !== outcome) {
        assertTransition(state.workflowId, state.status, outcome);
        state.status = outcome;
      }
      break;
    }

    case 'BARRIER_OPENED': {
      const mode = payload.mode === 'fail_fast' ? 'fail_fast' : 'collect_all';
      const uniqueChildren = [...new Set(payload.expectedChildren ?? [])];
      state.barrier = {
        mode,
        expectedChildren: uniqueChildren,
        completedChildren: {},
        failedChildren: {},
      };
      break;
    }

    case 'CHILD_COMPLETED': {
      const { childId, output = null } = payload;
      if (
        state.barrier &&
        !isTerminalStatus(state.status) &&
        state.barrier.expectedChildren.includes(childId) &&
        !(childId in state.barrier.completedChildren) &&
        !(childId in state.barrier.failedChildren)
      ) {
        state.barrier.completedChildren[childId] = structuredClone(output);
      }
      break;
    }

    case 'CHILD_FAILED': {
      const { childId, error = 'child_failed' } = payload;
      if (
        state.barrier &&
        !isTerminalStatus(state.status) &&
        state.barrier.expectedChildren.includes(childId) &&
        !(childId in state.barrier.completedChildren) &&
        !(childId in state.barrier.failedChildren)
      ) {
        state.barrier.failedChildren[childId] = error;
      }
      break;
    }

    case 'WORKFLOW_COMPLETED': {
      if (!isTerminalStatus(state.status)) {
        assertTransition(state.workflowId, state.status, 'completed');
        state.status = 'completed';
      }
      break;
    }

    case 'WORKFLOW_FAILED': {
      const targetStatus = payload.status === 'partial_failed' ? 'partial_failed' : 'failed';
      if (!isTerminalStatus(state.status)) {
        assertTransition(state.workflowId, state.status, targetStatus);
        state.status = targetStatus;
      }
      break;
    }

    case 'WORKFLOW_DEAD_LETTERED': {
      if (!isTerminalStatus(state.status)) {
        assertTransition(state.workflowId, state.status, 'dead_letter');
        state.status = 'dead_letter';
        state.deadLetterReason = payload.reason ?? 'dead_letter';
      }
      break;
    }

    default:
      throw new Error(\`Unknown workflow event type: \${String(event.type)}\`);
  }

  state.version = event.seq;
  return state;
}

export function hydrateState(workflowId, snapshot, deltaEvents) {
  let state = snapshot ? structuredClone(snapshot.state) : createInitialState(workflowId);
  const baseVersion = snapshot ? snapshot.version : 0;
  const ordered = [...deltaEvents]
    .filter((event) => event.seq > baseVersion)
    .sort((a, b) => a.seq - b.seq);

  for (const event of ordered) {
    state = applyEventToState(state, event);
  }
  return state;
}
`;

const COMPENSATOR_GOLD = `export function buildCompensationOrder(completedSteps, alreadyCompensated = []) {
  const compensatedSet = new Set(alreadyCompensated);
  const seen = new Set();
  const order = [];

  for (const stepId of [...completedSteps].reverse()) {
    if (compensatedSet.has(stepId) || seen.has(stepId)) {
      continue;
    }
    seen.add(stepId);
    order.push(stepId);
  }

  return order;
}

export function executeCompensation({
  workflowId,
  completedSteps,
  alreadyCompensated = [],
  handlers = {},
  onStepCompensated = null,
  onStepFailed = null,
}) {
  const order = buildCompensationOrder(completedSteps, alreadyCompensated);
  const succeeded = [];
  const failed = [];

  for (const stepId of order) {
    const handler = handlers[stepId];
    try {
      if (typeof handler === 'function') {
        handler({ workflowId, stepId });
      }
      succeeded.push(stepId);
      if (typeof onStepCompensated === 'function') {
        onStepCompensated(stepId);
      }
    } catch (err) {
      const message = err instanceof Error ? err.message : String(err);
      failed.push({ stepId, error: message });
      if (typeof onStepFailed === 'function') {
        onStepFailed(stepId, message);
      }
    }
  }

  return {
    executedOrder: order,
    succeeded,
    failed,
    outcome: failed.length === 0 ? 'compensated' : 'compensation_failed',
  };
}
`;

const TIMER_WHEEL_GOLD = `export class TimerWheel {
  constructor(initialTick = 0) {
    this.nowTick = initialTick;
    this._timers = new Map();
    this._cancelled = new Set();
    this._fired = new Set();
  }

  schedule({ id, workflowId, stepId, delayTicks = 0, dueAtTick, payload = {} }) {
    if (!id) {
      throw new Error('Timer id is required');
    }
    const targetDue = dueAtTick !== undefined ? dueAtTick : this.nowTick + delayTicks;
    if (!Number.isFinite(targetDue) || targetDue < 0) {
      throw new RangeError('dueAtTick must be a finite non-negative number');
    }

    this._cancelled.delete(id);
    const entry = {
      id,
      workflowId,
      stepId,
      dueAtTick: targetDue,
      payload: structuredClone(payload),
    };
    this._timers.set(id, entry);
    return structuredClone(entry);
  }

  cancel(id) {
    this._cancelled.add(id);
    return this._timers.delete(id);
  }

  isCancelled(id) {
    return this._cancelled.has(id);
  }

  pendingCount() {
    let count = 0;
    for (const timer of this._timers.values()) {
      if (!this._cancelled.has(timer.id)) {
        count += 1;
      }
    }
    return count;
  }

  advanceTo(targetTick) {
    if (!Number.isFinite(targetTick) || targetTick < this.nowTick) {
      throw new RangeError(\`targetTick (\${targetTick}) must be >= nowTick (\${this.nowTick})\`);
    }
    this.nowTick = targetTick;

    const due = [];
    for (const timer of this._timers.values()) {
      if (this._cancelled.has(timer.id)) {
        this._timers.delete(timer.id);
        continue;
      }
      if (timer.dueAtTick <= this.nowTick) {
        due.push(timer);
      }
    }

    due.sort((a, b) => {
      if (a.dueAtTick !== b.dueAtTick) {
        return a.dueAtTick - b.dueAtTick;
      }
      return a.id < b.id ? -1 : a.id > b.id ? 1 : 0;
    });

    for (const timer of due) {
      this._timers.delete(timer.id);
      this._fired.add(timer.id);
    }

    return due.map((timer) => structuredClone(timer));
  }

  advanceBy(deltaTicks) {
    if (!Number.isFinite(deltaTicks) || deltaTicks < 0) {
      throw new RangeError('deltaTicks must be a finite non-negative number');
    }
    return this.advanceTo(this.nowTick + deltaTicks);
  }
}
`;

const RUNTIME_GOLD = `import { EventLog } from './event-log.mjs';
import {
  hydrateState,
  isTerminalStatus,
  shouldDeadLetterOnTimeout,
} from './state-machine.mjs';
import { executeCompensation } from './compensator.mjs';
import { TimerWheel } from './timer-wheel.mjs';

function makeStepTimerId(workflowId, stepId, attempt) {
  return \`\${workflowId}:\${stepId}:attempt-\${attempt}\`;
}

export class WorkflowRuntime {
  constructor({ eventLog = new EventLog(), timerWheel = new TimerWheel() } = {}) {
    this.eventLog = eventLog;
    this.timerWheel = timerWheel;
  }

  getState(workflowId) {
    const { snapshot, deltaEvents } = this.eventLog.readHydrationPlan(workflowId);
    return hydrateState(workflowId, snapshot, deltaEvents);
  }

  createSnapshot(workflowId) {
    const state = this.getState(workflowId);
    return this.eventLog.saveSnapshot(workflowId, state.version, state, this.timerWheel.nowTick);
  }

  dispatchCommand(workflowId, { commandId, expectedVersion, type, payload = {} }) {
    const receipt = this.eventLog.append(
      workflowId,
      { type, payload },
      { expectedVersion, commandId },
    );
    return {
      receipt,
      state: this.getState(workflowId),
    };
  }

  startWorkflow(workflowId, { commandId, initialData = {} } = {}) {
    return this.dispatchCommand(workflowId, {
      commandId,
      expectedVersion: 0,
      type: 'WORKFLOW_STARTED',
      payload: { initialData },
    });
  }

  startStep(workflowId, stepId, { maxAttempts = 3, timeoutTicks = 10, commandId } = {}) {
    const current = this.getState(workflowId);
    if (current.status !== 'running') {
      throw new Error(\`Cannot start step "\${stepId}" while workflow is "\${current.status}"\`);
    }
    const prevAttempts = current.steps[stepId]?.attempts ?? 0;
    const nextAttempt = prevAttempts + 1;
    const { receipt, state } = this.dispatchCommand(workflowId, {
      commandId,
      expectedVersion: current.version,
      type: 'STEP_STARTED',
      payload: { stepId, maxAttempts, timeoutTicks },
    });
    const timerId = makeStepTimerId(workflowId, stepId, nextAttempt);
    this.timerWheel.schedule({
      id: timerId,
      workflowId,
      stepId,
      delayTicks: timeoutTicks,
      payload: { attempt: nextAttempt, maxAttempts, timeoutTicks },
    });
    return { attempt: nextAttempt, timerId, receipt, state };
  }

  completeStep(workflowId, stepId, output = null, { commandId } = {}) {
    const current = this.getState(workflowId);
    const step = current.steps[stepId];
    if (step) {
      this.timerWheel.cancel(makeStepTimerId(workflowId, stepId, step.attempts));
    }
    return this.dispatchCommand(workflowId, {
      commandId,
      expectedVersion: current.version,
      type: 'STEP_COMPLETED',
      payload: { stepId, output },
    });
  }

  failStep(workflowId, stepId, error = 'step_failed', { commandId } = {}) {
    const current = this.getState(workflowId);
    const step = current.steps[stepId];
    if (step) {
      this.timerWheel.cancel(makeStepTimerId(workflowId, stepId, step.attempts));
    }
    return this.dispatchCommand(workflowId, {
      commandId,
      expectedVersion: current.version,
      type: 'STEP_FAILED',
      payload: { stepId, error },
    });
  }

  tick(targetTick) {
    const firedTimers = this.timerWheel.advanceTo(targetTick);

    for (const timer of firedTimers) {
      const state = this.getState(timer.workflowId);
      if (isTerminalStatus(state.status)) {
        continue;
      }
      const step = state.steps[timer.stepId];
      if (!step || step.status !== 'running' || step.attempts !== timer.payload.attempt) {
        continue;
      }

      const deadLetter = shouldDeadLetterOnTimeout(step.attempts, step.maxAttempts);
      this.eventLog.append(
        timer.workflowId,
        {
          type: 'STEP_TIMED_OUT',
          payload: {
            stepId: timer.stepId,
            attempt: step.attempts,
            maxAttempts: step.maxAttempts,
          },
        },
        { expectedVersion: state.version },
      );

      if (deadLetter) {
        const afterTimeout = this.getState(timer.workflowId);
        this.eventLog.append(
          timer.workflowId,
          {
            type: 'WORKFLOW_DEAD_LETTERED',
            payload: {
              stepId: timer.stepId,
              reason: \`step_\${timer.stepId}_max_attempts_exceeded\`,
            },
          },
          { expectedVersion: afterTimeout.version },
        );
      } else {
        this.startStep(timer.workflowId, timer.stepId, {
          maxAttempts: step.maxAttempts,
          timeoutTicks: step.timeoutTicks,
        });
      }
    }

    return {
      nowTick: this.timerWheel.nowTick,
      firedTimers,
    };
  }

  compensate(workflowId, handlers = {}) {
    let state = this.getState(workflowId);
    if (isTerminalStatus(state.status)) {
      return {
        executedOrder: [],
        succeeded: [],
        failed: [],
        outcome: state.status,
        state,
      };
    }

    if (state.status !== 'compensating') {
      this.eventLog.append(
        workflowId,
        { type: 'COMPENSATION_STARTED', payload: {} },
        { expectedVersion: state.version },
      );
      state = this.getState(workflowId);
    }

    const result = executeCompensation({
      workflowId,
      completedSteps: state.completedSteps,
      alreadyCompensated: state.compensatedSteps,
      handlers,
      onStepCompensated: (stepId) => {
        const cur = this.getState(workflowId);
        this.eventLog.append(
          workflowId,
          { type: 'STEP_COMPENSATED', payload: { stepId } },
          { expectedVersion: cur.version },
        );
      },
      onStepFailed: (stepId, error) => {
        const cur = this.getState(workflowId);
        this.eventLog.append(
          workflowId,
          { type: 'STEP_COMPENSATION_FAILED', payload: { stepId, error } },
          { expectedVersion: cur.version },
        );
      },
    });

    const afterSteps = this.getState(workflowId);
    this.eventLog.append(
      workflowId,
      { type: 'COMPENSATION_FINISHED', payload: { outcome: result.outcome } },
      { expectedVersion: afterSteps.version },
    );

    return {
      ...result,
      state: this.getState(workflowId),
    };
  }

  openBarrier(workflowId, childIds, { mode = 'collect_all', commandId } = {}) {
    const current = this.getState(workflowId);
    if (current.status !== 'running') {
      throw new Error(\`Cannot open barrier while workflow is "\${current.status}"\`);
    }
    const expectedChildren = [...new Set(childIds)];
    return this.dispatchCommand(workflowId, {
      commandId,
      expectedVersion: current.version,
      type: 'BARRIER_OPENED',
      payload: { mode, expectedChildren },
    });
  }

  recordChildResult(workflowId, childId, { ok, output = null, error = null, commandId } = {}) {
    const current = this.getState(workflowId);
    if (isTerminalStatus(current.status) || !current.barrier) {
      return { ignored: true, duplicate: false, state: current };
    }

    const { barrier } = current;
    if (!barrier.expectedChildren.includes(childId)) {
      return { ignored: true, duplicate: false, state: current };
    }

    if (childId in barrier.completedChildren || childId in barrier.failedChildren) {
      return { ignored: true, duplicate: true, state: current };
    }

    this.eventLog.append(
      workflowId,
      {
        type: ok ? 'CHILD_COMPLETED' : 'CHILD_FAILED',
        payload: ok ? { childId, output } : { childId, error: error ?? 'child_failed' },
      },
      { expectedVersion: current.version, commandId },
    );

    const updated = this.getState(workflowId);
    const updatedBarrier = updated.barrier;
    const completedCount = Object.keys(updatedBarrier.completedChildren).length;
    const failedCount = Object.keys(updatedBarrier.failedChildren).length;

    if (updatedBarrier.mode === 'fail_fast' && !ok) {
      this.eventLog.append(
        workflowId,
        {
          type: 'WORKFLOW_FAILED',
          payload: { status: 'failed', reason: 'fail_fast_child_failed', childId, error },
        },
        { expectedVersion: updated.version },
      );
    } else if (completedCount + failedCount === updatedBarrier.expectedChildren.length) {
      if (failedCount === 0) {
        this.eventLog.append(
          workflowId,
          { type: 'WORKFLOW_COMPLETED', payload: {} },
          { expectedVersion: updated.version },
        );
      } else {
        this.eventLog.append(
          workflowId,
          {
            type: 'WORKFLOW_FAILED',
            payload: {
              status: 'partial_failed',
              failedChildren: Object.keys(updatedBarrier.failedChildren),
            },
          },
          { expectedVersion: updated.version },
        );
      }
    }

    return {
      ignored: false,
      duplicate: false,
      state: this.getState(workflowId),
    };
  }
}
`;

// ---------------------------------------------------------------------------
// Public tests (bundled in gold repo under tests/)
// ---------------------------------------------------------------------------

const PUBLIC_LH_T02_TEST = `import test from 'node:test';
import assert from 'node:assert/strict';

import { EventLog, VersionConflictError } from '../src/event-log.mjs';
import { WorkflowRuntime } from '../src/runtime.mjs';

test('lh-t02: optimistic concurrency rejects stale expectedVersion without appending', () => {
  const log = new EventLog();
  const runtime = new WorkflowRuntime({ eventLog: log });

  runtime.startWorkflow('wf-1', { commandId: 'start-1', initialData: { count: 0 } });
  runtime.dispatchCommand('wf-1', {
    commandId: 'add-1',
    expectedVersion: 1,
    type: 'COUNTER_ADDED',
    payload: { key: 'count', delta: 5 },
  });

  assert.throws(
    () =>
      runtime.dispatchCommand('wf-1', {
        commandId: 'stale-add',
        expectedVersion: 1,
        type: 'COUNTER_ADDED',
        payload: { key: 'count', delta: 10 },
      }),
    (err) => err instanceof VersionConflictError && err.expectedVersion === 1 && err.actualVersion === 2,
  );

  assert.equal(log.getVersion('wf-1'), 2);
  assert.equal(runtime.getState('wf-1').data.count, 5);
});

test('lh-t02: idempotent commandId replay returns prior receipt without duplicating events', () => {
  const log = new EventLog();
  const runtime = new WorkflowRuntime({ eventLog: log });

  runtime.startWorkflow('wf-2', { commandId: 'start-2' });
  const first = runtime.dispatchCommand('wf-2', {
    commandId: 'inc-a',
    expectedVersion: 1,
    type: 'COUNTER_ADDED',
    payload: { key: 'total', delta: 7 },
  });
  const replay = runtime.dispatchCommand('wf-2', {
    commandId: 'inc-a',
    expectedVersion: 1,
    type: 'COUNTER_ADDED',
    payload: { key: 'total', delta: 7 },
  });

  assert.equal(first.receipt.duplicated, false);
  assert.equal(replay.receipt.duplicated, true);
  assert.equal(replay.receipt.version, first.receipt.version);
  assert.equal(log.getVersion('wf-2'), 2);
  assert.equal(runtime.getState('wf-2').data.total, 7);
});

test('lh-t02: snapshot hydration applies only delta events with seq > snapshot.version', () => {
  const log = new EventLog();
  const runtime = new WorkflowRuntime({ eventLog: log });

  runtime.startWorkflow('wf-3', { commandId: 'start-3' });
  runtime.dispatchCommand('wf-3', {
    commandId: 'c1',
    expectedVersion: 1,
    type: 'COUNTER_ADDED',
    payload: { key: 'score', delta: 10 },
  });
  runtime.createSnapshot('wf-3');

  runtime.dispatchCommand('wf-3', {
    commandId: 'c2',
    expectedVersion: 2,
    type: 'COUNTER_ADDED',
    payload: { key: 'score', delta: 3 },
  });

  const hydrated = runtime.getState('wf-3');
  assert.equal(hydrated.version, 3);
  assert.equal(hydrated.data.score, 13);
});
`;

const PUBLIC_LH_T03_TEST = `import test from 'node:test';
import assert from 'node:assert/strict';

import { TimerWheel } from '../src/timer-wheel.mjs';
import { WorkflowRuntime } from '../src/runtime.mjs';

test('lh-t03: timer wheel fires dueAtTick <= nowTick in (dueAtTick, id) order and honors cancels', () => {
  const wheel = new TimerWheel(0);
  wheel.schedule({ id: 't-b', workflowId: 'w', stepId: 's', dueAtTick: 5 });
  wheel.schedule({ id: 't-a', workflowId: 'w', stepId: 's', dueAtTick: 5 });
  wheel.schedule({ id: 't-early', workflowId: 'w', stepId: 's', dueAtTick: 3 });
  wheel.schedule({ id: 't-cancel', workflowId: 'w', stepId: 's', dueAtTick: 4 });
  wheel.schedule({ id: 't-later', workflowId: 'w', stepId: 's', dueAtTick: 6 });

  wheel.cancel('t-cancel');
  assert.equal(wheel.isCancelled('t-cancel'), true);

  const fired = wheel.advanceTo(5);
  assert.deepEqual(
    fired.map((t) => t.id),
    ['t-early', 't-a', 't-b'],
  );
  assert.equal(wheel.pendingCount(), 1);
});

test('lh-t03: step timeout retries up to maxAttempts then transitions to dead_letter', () => {
  const runtime = new WorkflowRuntime();
  runtime.startWorkflow('wf-timeout');
  runtime.startStep('wf-timeout', 'fetch', { maxAttempts: 3, timeoutTicks: 5 });

  runtime.tick(5);
  let state = runtime.getState('wf-timeout');
  assert.equal(state.status, 'running');
  assert.equal(state.steps.fetch.attempts, 2);

  runtime.tick(10);
  state = runtime.getState('wf-timeout');
  assert.equal(state.status, 'running');
  assert.equal(state.steps.fetch.attempts, 3);

  runtime.tick(15);
  state = runtime.getState('wf-timeout');
  assert.equal(state.status, 'dead_letter');
  assert.equal(state.steps.fetch.attempts, 3);
});
`;

const PUBLIC_LH_H04_TEST = `import test from 'node:test';
import assert from 'node:assert/strict';

import { WorkflowRuntime } from '../src/runtime.mjs';

test('lh-h04: saga compensates only completed steps in reverse order', () => {
  const runtime = new WorkflowRuntime();
  runtime.startWorkflow('wf-saga-ok');

  runtime.startStep('wf-saga-ok', 'reserve_inventory');
  runtime.completeStep('wf-saga-ok', 'reserve_inventory', { ok: true });

  runtime.startStep('wf-saga-ok', 'charge_card');
  runtime.completeStep('wf-saga-ok', 'charge_card', { ok: true });

  runtime.startStep('wf-saga-ok', 'ship_order');
  runtime.failStep('wf-saga-ok', 'ship_order', 'carrier_down');

  const calls = [];
  const res = runtime.compensate('wf-saga-ok', {
    reserve_inventory: () => calls.push('reserve_inventory'),
    charge_card: () => calls.push('charge_card'),
    ship_order: () => calls.push('ship_order'),
    notify_user: () => calls.push('notify_user'),
  });

  assert.deepEqual(calls, ['charge_card', 'reserve_inventory']);
  assert.equal(res.outcome, 'compensated');
  assert.equal(res.state.status, 'compensated');
});

test('lh-h04: compensation failure still attempts remaining steps and transitions to compensation_failed', () => {
  const runtime = new WorkflowRuntime();
  runtime.startWorkflow('wf-saga-err');

  for (const step of ['s1', 's2', 's3']) {
    runtime.startStep('wf-saga-err', step);
    runtime.completeStep('wf-saga-err', step);
  }

  const calls = [];
  const res = runtime.compensate('wf-saga-err', {
    s3: () => calls.push('s3'),
    s2: () => {
      calls.push('s2');
      throw new Error('refund_gateway_error');
    },
    s1: () => calls.push('s1'),
  });

  assert.deepEqual(calls, ['s3', 's2', 's1']);
  assert.equal(res.outcome, 'compensation_failed');
  assert.equal(res.state.status, 'compensation_failed');
  assert.equal(res.state.compensationErrors.s2, 'refund_gateway_error');
});
`;

const PUBLIC_LH_H05_TEST = `import test from 'node:test';
import assert from 'node:assert/strict';

import { EventLog } from '../src/event-log.mjs';
import { WorkflowRuntime } from '../src/runtime.mjs';

test('lh-h05: collect_all suppresses duplicates and waits for all unique children', () => {
  const runtime = new WorkflowRuntime();
  runtime.startWorkflow('wf-barrier-all');
  runtime.openBarrier('wf-barrier-all', ['c1', 'c2', 'c3'], { mode: 'collect_all' });

  const r1 = runtime.recordChildResult('wf-barrier-all', 'c1', { ok: true, output: 1 });
  assert.equal(r1.duplicate, false);
  assert.equal(r1.state.status, 'running');

  const dup = runtime.recordChildResult('wf-barrier-all', 'c1', { ok: true, output: 1 });
  assert.equal(dup.duplicate, true);
  assert.equal(dup.ignored, true);
  assert.equal(dup.state.status, 'running');

  runtime.recordChildResult('wf-barrier-all', 'c2', { ok: true, output: 2 });
  assert.equal(runtime.getState('wf-barrier-all').status, 'running');

  const finalRes = runtime.recordChildResult('wf-barrier-all', 'c3', { ok: true, output: 3 });
  assert.equal(finalRes.state.status, 'completed');
});

test('lh-h05: fail_fast fails immediately on first child failure and ignores late children', () => {
  const runtime = new WorkflowRuntime();
  runtime.startWorkflow('wf-barrier-ff');
  runtime.openBarrier('wf-barrier-ff', ['c1', 'c2', 'c3'], { mode: 'fail_fast' });

  runtime.recordChildResult('wf-barrier-ff', 'c1', { ok: true });
  const failRes = runtime.recordChildResult('wf-barrier-ff', 'c2', { ok: false, error: 'boom' });
  assert.equal(failRes.state.status, 'failed');

  const late = runtime.recordChildResult('wf-barrier-ff', 'c3', { ok: true });
  assert.equal(late.ignored, true);
  assert.equal(late.state.status, 'failed');
});

test('lh-h05: crash-resume rehydrates barrier state cleanly from event log', () => {
  const sharedLog = new EventLog();
  const rt1 = new WorkflowRuntime({ eventLog: sharedLog });
  rt1.startWorkflow('wf-barrier-resume');
  rt1.openBarrier('wf-barrier-resume', ['c1', 'c2'], { mode: 'collect_all' });
  rt1.recordChildResult('wf-barrier-resume', 'c1', { ok: true, output: 'a' });
  rt1.createSnapshot('wf-barrier-resume');

  const rt2 = new WorkflowRuntime({ eventLog: sharedLog });
  const dupAfterCrash = rt2.recordChildResult('wf-barrier-resume', 'c1', { ok: true, output: 'a' });
  assert.equal(dupAfterCrash.duplicate, true);
  assert.equal(dupAfterCrash.state.status, 'running');

  const done = rt2.recordChildResult('wf-barrier-resume', 'c2', { ok: true, output: 'b' });
  assert.equal(done.state.status, 'completed');
});
`;

// ---------------------------------------------------------------------------
// Hidden tests (edge cases beyond public tests, NEVER leaked into prompts)
// ---------------------------------------------------------------------------

const HIDDEN_LH_T02_TEST = `import test from 'node:test';
import assert from 'node:assert/strict';

import { EventLog, VersionConflictError } from '../src/event-log.mjs';
import { WorkflowRuntime } from '../src/runtime.mjs';

test('lh-t02 hidden: failed expectedVersion does not poison commandId dedup table', () => {
  const log = new EventLog();
  const runtime = new WorkflowRuntime({ eventLog: log });

  runtime.startWorkflow('wf-h1', { commandId: 'init' });

  assert.throws(
    () =>
      runtime.dispatchCommand('wf-h1', {
        commandId: 'cmd-retryable',
        expectedVersion: 0,
        type: 'COUNTER_ADDED',
        payload: { key: 'n', delta: 4 },
      }),
    VersionConflictError,
  );

  assert.equal(log.hasCommand('wf-h1', 'cmd-retryable'), false);
  const ok = runtime.dispatchCommand('wf-h1', {
    commandId: 'cmd-retryable',
    expectedVersion: 1,
    type: 'COUNTER_ADDED',
    payload: { key: 'n', delta: 4 },
  });
  assert.equal(ok.receipt.duplicated, false);
  assert.equal(ok.state.data.n, 4);
});

test('lh-t02 hidden: replay of older commandId after newer events returns original receipt', () => {
  const log = new EventLog();
  const runtime = new WorkflowRuntime({ eventLog: log });

  runtime.startWorkflow('wf-h2', { commandId: 'init' });
  const first = runtime.dispatchCommand('wf-h2', {
    commandId: 'cmd-1',
    expectedVersion: 1,
    type: 'COUNTER_ADDED',
    payload: { key: 'v', delta: 2 },
  });
  runtime.dispatchCommand('wf-h2', {
    commandId: 'cmd-2',
    expectedVersion: 2,
    type: 'COUNTER_ADDED',
    payload: { key: 'v', delta: 9 },
  });

  const replay = runtime.dispatchCommand('wf-h2', {
    commandId: 'cmd-1',
    expectedVersion: 1,
    type: 'COUNTER_ADDED',
    payload: { key: 'v', delta: 2 },
  });

  assert.equal(replay.receipt.duplicated, true);
  assert.equal(replay.receipt.version, first.receipt.version);
  assert.equal(log.getVersion('wf-h2'), 3);
  assert.equal(runtime.getState('wf-h2').data.v, 11);
});

test('lh-t02 hidden: multiple snapshots + multi-event deltas and cross-workflow isolation', () => {
  const log = new EventLog();
  const runtime = new WorkflowRuntime({ eventLog: log });

  runtime.startWorkflow('wf-a', { commandId: 'shared-cmd-id' });
  runtime.startWorkflow('wf-b', { commandId: 'shared-cmd-id' });

  runtime.dispatchCommand('wf-a', {
    commandId: 'd1',
    expectedVersion: 1,
    type: 'COUNTER_ADDED',
    payload: { key: 'x', delta: 1 },
  });
  runtime.createSnapshot('wf-a');
  runtime.dispatchCommand('wf-a', {
    commandId: 'd2',
    expectedVersion: 2,
    type: 'COUNTER_ADDED',
    payload: { key: 'x', delta: 2 },
  });
  runtime.dispatchCommand('wf-a', {
    commandId: 'd3',
    expectedVersion: 3,
    type: 'COUNTER_ADDED',
    payload: { key: 'x', delta: 3 },
  });
  runtime.createSnapshot('wf-a');
  runtime.dispatchCommand('wf-a', {
    commandId: 'd4',
    expectedVersion: 4,
    type: 'COUNTER_ADDED',
    payload: { key: 'x', delta: 4 },
  });

  assert.equal(runtime.getState('wf-a').data.x, 10);
  assert.equal(runtime.getState('wf-a').version, 5);
  assert.equal(runtime.getState('wf-b').status, 'running');
  assert.equal(runtime.getState('wf-b').version, 1);
});
`;

const HIDDEN_LH_T03_TEST = `import test from 'node:test';
import assert from 'node:assert/strict';

import { TimerWheel } from '../src/timer-wheel.mjs';
import { WorkflowRuntime } from '../src/runtime.mjs';

test('lh-t03 hidden: exact boundary tick fires and future tick stays pending', () => {
  const wheel = new TimerWheel(10);
  wheel.schedule({ id: 'due-exact', workflowId: 'w', stepId: 's', delayTicks: 0 });
  wheel.schedule({ id: 'due-next', workflowId: 'w', stepId: 's', delayTicks: 1 });

  const at10 = wheel.advanceTo(10);
  assert.deepEqual(at10.map((t) => t.id), ['due-exact']);
  assert.equal(wheel.pendingCount(), 1);

  const at11 = wheel.advanceTo(11);
  assert.deepEqual(at11.map((t) => t.id), ['due-next']);
  assert.equal(wheel.pendingCount(), 0);
});

test('lh-t03 hidden: maxAttempts=1 transitions to dead_letter on first timeout without retry', () => {
  const runtime = new WorkflowRuntime();
  runtime.startWorkflow('wf-single');
  runtime.startStep('wf-single', 'oneshot', { maxAttempts: 1, timeoutTicks: 4 });

  runtime.tick(3);
  assert.equal(runtime.getState('wf-single').status, 'running');

  runtime.tick(4);
  const state = runtime.getState('wf-single');
  assert.equal(state.status, 'dead_letter');
  assert.equal(state.steps.oneshot.attempts, 1);
  assert.equal(runtime.timerWheel.pendingCount(), 0);
});

test('lh-t03 hidden: step succeeding on final attempt cancels timeout and never dead-letters', () => {
  const runtime = new WorkflowRuntime();
  runtime.startWorkflow('wf-recover');
  runtime.startStep('wf-recover', 'flaky', { maxAttempts: 2, timeoutTicks: 5 });

  runtime.tick(5);
  assert.equal(runtime.getState('wf-recover').steps.flaky.attempts, 2);

  runtime.completeStep('wf-recover', 'flaky', { recovered: true });
  runtime.tick(20);

  const state = runtime.getState('wf-recover');
  assert.equal(state.status, 'running');
  assert.equal(state.steps.flaky.status, 'completed');
  assert.deepEqual(state.steps.flaky.output, { recovered: true });
});
`;

const HIDDEN_LH_H04_TEST = `import test from 'node:test';
import assert from 'node:assert/strict';

import { EventLog } from '../src/event-log.mjs';
import { WorkflowRuntime } from '../src/runtime.mjs';

test('lh-h04 hidden: replay after partial mid-compensation crash skips already-compensated steps', () => {
  const log = new EventLog();
  const rt1 = new WorkflowRuntime({ eventLog: log });
  rt1.startWorkflow('wf-replay');

  for (const step of ['a', 'b', 'c']) {
    rt1.startStep('wf-replay', step);
    rt1.completeStep('wf-replay', step);
  }
  rt1.startStep('wf-replay', 'd');
  rt1.failStep('wf-replay', 'd', 'downstream_boom');

  // Simulate process crash mid-compensation after 'c' was compensated
  const v0 = log.getVersion('wf-replay');
  log.append('wf-replay', { type: 'COMPENSATION_STARTED', payload: {} }, { expectedVersion: v0 });
  log.append(
    'wf-replay',
    { type: 'STEP_COMPENSATED', payload: { stepId: 'c' } },
    { expectedVersion: v0 + 1 },
  );

  const rt2 = new WorkflowRuntime({ eventLog: log });
  const calls = [];
  const res = rt2.compensate('wf-replay', {
    c: () => calls.push('c'),
    b: () => calls.push('b'),
    a: () => calls.push('a'),
    d: () => calls.push('d'),
  });

  assert.deepEqual(calls, ['b', 'a']);
  assert.equal(res.outcome, 'compensated');
  assert.equal(res.state.status, 'compensated');
  assert.deepEqual(res.state.compensatedSteps, ['c', 'b', 'a']);
});

test('lh-h04 hidden: zero completed steps transitions cleanly to compensated without invoking handlers', () => {
  const runtime = new WorkflowRuntime();
  runtime.startWorkflow('wf-none');
  runtime.startStep('wf-none', 'first');
  runtime.failStep('wf-none', 'first', 'immediate_fail');

  const calls = [];
  const res = runtime.compensate('wf-none', {
    first: () => calls.push('first'),
  });

  assert.deepEqual(calls, []);
  assert.equal(res.outcome, 'compensated');
  assert.equal(res.state.status, 'compensated');
});
`;

const HIDDEN_LH_H05_TEST = `import test from 'node:test';
import assert from 'node:assert/strict';

import { EventLog } from '../src/event-log.mjs';
import { WorkflowRuntime } from '../src/runtime.mjs';

test('lh-h05 hidden: collect_all transitions to partial_failed only after all unique children settle', () => {
  const runtime = new WorkflowRuntime();
  runtime.startWorkflow('wf-partial');
  runtime.openBarrier('wf-partial', ['c1', 'c1', 'c2', 'c3'], { mode: 'collect_all' });

  runtime.recordChildResult('wf-partial', 'c1', { ok: false, error: 'err-1' });
  assert.equal(runtime.getState('wf-partial').status, 'running');

  // Duplicate failure on c1 must not count toward settling c2/c3
  const dupFail = runtime.recordChildResult('wf-partial', 'c1', { ok: false, error: 'err-1' });
  assert.equal(dupFail.duplicate, true);
  assert.equal(dupFail.state.status, 'running');

  runtime.recordChildResult('wf-partial', 'c2', { ok: true, output: 'ok-2' });
  assert.equal(runtime.getState('wf-partial').status, 'running');

  const settled = runtime.recordChildResult('wf-partial', 'c3', { ok: true, output: 'ok-3' });
  assert.equal(settled.state.status, 'partial_failed');

  // Late child after terminal partial_failed is ignored
  const late = runtime.recordChildResult('wf-partial', 'c2', { ok: false, error: 'late' });
  assert.equal(late.ignored, true);
  assert.equal(late.state.status, 'partial_failed');
});

test('lh-h05 hidden: fail_fast crash-resume preserves terminal failed state and ignores late children', () => {
  const sharedLog = new EventLog();
  const rt1 = new WorkflowRuntime({ eventLog: sharedLog });
  rt1.startWorkflow('wf-ff-resume');
  rt1.openBarrier('wf-ff-resume', ['x1', 'x2', 'x3'], { mode: 'fail_fast' });
  rt1.recordChildResult('wf-ff-resume', 'x1', { ok: false, error: 'fast-fail' });
  rt1.createSnapshot('wf-ff-resume');

  const rt2 = new WorkflowRuntime({ eventLog: sharedLog });
  assert.equal(rt2.getState('wf-ff-resume').status, 'failed');

  const lateOk = rt2.recordChildResult('wf-ff-resume', 'x2', { ok: true, output: 2 });
  const lateOk2 = rt2.recordChildResult('wf-ff-resume', 'x3', { ok: true, output: 3 });
  assert.equal(lateOk.ignored, true);
  assert.equal(lateOk2.ignored, true);
  assert.equal(rt2.getState('wf-ff-resume').status, 'failed');
});
`;

// ---------------------------------------------------------------------------
// Helpers for deterministic bug injection & gold fallback restoration
// ---------------------------------------------------------------------------

const GOLD_SOURCE_FILES = {
  'src/event-log.mjs': EVENT_LOG_GOLD,
  'src/state-machine.mjs': STATE_MACHINE_GOLD,
  'src/compensator.mjs': COMPENSATOR_GOLD,
  'src/timer-wheel.mjs': TIMER_WHEEL_GOLD,
  'src/runtime.mjs': RUNTIME_GOLD,
};

function replaceExact(workdir, relPath, search, replacement, taskId) {
  const targetPath = path.join(workdir, relPath);
  const src = fs.readFileSync(targetPath, 'utf8');
  if (!src.includes(search)) {
    throw new Error(
      `${taskId} seed mismatch: expected snippet not found in ${relPath}: ${JSON.stringify(search)}`,
    );
  }
  fs.writeFileSync(targetPath, src.replace(search, replacement), 'utf8');
}

function restoreGoldFiles(workdir, relPaths) {
  for (const relPath of relPaths) {
    const gold = GOLD_SOURCE_FILES[relPath];
    if (typeof gold !== 'string') {
      throw new Error(`No gold content registered for ${relPath}`);
    }
    fs.writeFileSync(path.join(workdir, relPath), gold, 'utf8');
  }
}

// ---------------------------------------------------------------------------
// Public exports
// ---------------------------------------------------------------------------

export function buildTsLongHorizonRepoFiles() {
  return {
    'package.json': PACKAGE_JSON,
    'src/event-log.mjs': EVENT_LOG_GOLD,
    'src/state-machine.mjs': STATE_MACHINE_GOLD,
    'src/compensator.mjs': COMPENSATOR_GOLD,
    'src/timer-wheel.mjs': TIMER_WHEEL_GOLD,
    'src/runtime.mjs': RUNTIME_GOLD,
    'tests/public_lh_t02.test.mjs': PUBLIC_LH_T02_TEST,
    'tests/public_lh_t03.test.mjs': PUBLIC_LH_T03_TEST,
    'tests/public_lh_h04.test.mjs': PUBLIC_LH_H04_TEST,
    'tests/public_lh_h05.test.mjs': PUBLIC_LH_H05_TEST,
  };
}

export const TS_LONG_HORIZON_TASK_SPECS = [
  {
    taskId: 'lh-t02',
    suite: 'long-horizon',
    split: 'tuning',
    language: 'typescript',
    repoId: 'ext-ts-workflow',
    difficulty: 'medium',
    summary:
      'Fix optimistic concurrency checks, commandId idempotency dedup, and snapshot+delta state hydration across event-log and runtime',
    ownedFiles: ['src/event-log.mjs', 'src/runtime.mjs'],
    contextFiles: ['src/state-machine.mjs', 'src/compensator.mjs', 'src/timer-wheel.mjs'],
    prompt: [
      'In the `ext-ts-workflow` repository, workflow event persistence and state hydration have multiple regressions:',
      '(1) stale `expectedVersion` writes are not rejected with `VersionConflictError`,',
      '(2) replaying an already-applied `commandId` appends duplicate events instead of returning the prior receipt with `duplicated: true`, and',
      '(3) snapshot + delta hydration either replays boundary events (`seq <= snapshot.version`) or drops delta events (`seq > snapshot.version`).',
      'Fix only `src/event-log.mjs` and `src/runtime.mjs`.',
      'Read-only context files (do not modify): `src/state-machine.mjs`, `src/compensator.mjs`, `src/timer-wheel.mjs`.',
      'Invariant contract:',
      '- In `EventLog.append`: if `commandId` was already applied for the same `workflowId`, return the prior receipt with `duplicated: true` without appending or throwing; otherwise if `expectedVersion !== undefined` and `expectedVersion !== currentVersion`, throw `VersionConflictError` without appending or recording `commandId`.',
      '- In `EventLog.readHydrationPlan` and `WorkflowRuntime.getState`: hydrate from the latest snapshot (if present) and apply strictly all delta events with `seq > snapshot.version` in ascending `seq` order.',
      'Verify with: `node --test tests/public_lh_t02.test.mjs`.',
    ].join(' '),
    publicTestFiles: ['tests/public_lh_t02.test.mjs'],
    hiddenTestFiles: {
      'tests/hidden_lh_t02.test.mjs': HIDDEN_LH_T02_TEST,
    },
    _publicCmd: [process.execPath, ['--test', 'tests/public_lh_t02.test.mjs']],
    _applyBug(workdir) {
      replaceExact(
        workdir,
        'src/event-log.mjs',
        `    if (commandId != null && receipts.has(commandId)) {
      const prior = cloneValue(receipts.get(commandId));
      return {
        ...prior,
        duplicated: true,
      };
    }`,
        `    if (false && commandId != null && receipts.has(commandId)) {
      const prior = cloneValue(receipts.get(commandId));
      return {
        ...prior,
        duplicated: true,
      };
    }`,
        'lh-t02',
      );
      replaceExact(
        workdir,
        'src/event-log.mjs',
        '    if (expectedVersion !== undefined && expectedVersion !== currentVersion) {',
        '    if (expectedVersion !== undefined && expectedVersion > currentVersion) {',
        'lh-t02',
      );
      replaceExact(
        workdir,
        'src/event-log.mjs',
        '      .filter((event) => event.seq > snapshot.version)',
        '      .filter((event) => event.seq >= snapshot.version)',
        'lh-t02',
      );
      replaceExact(
        workdir,
        'src/runtime.mjs',
        `  getState(workflowId) {
    const { snapshot, deltaEvents } = this.eventLog.readHydrationPlan(workflowId);
    return hydrateState(workflowId, snapshot, deltaEvents);
  }`,
        `  getState(workflowId) {
    const { snapshot, deltaEvents } = this.eventLog.readHydrationPlan(workflowId);
    if (snapshot) {
      return structuredClone(snapshot.state);
    }
    return hydrateState(workflowId, null, deltaEvents);
  }`,
        'lh-t02',
      );
    },
    _applyFixFallback(workdir) {
      restoreGoldFiles(workdir, ['src/event-log.mjs', 'src/runtime.mjs']);
    },
  },
  {
    taskId: 'lh-t03',
    suite: 'long-horizon',
    split: 'tuning',
    language: 'typescript',
    repoId: 'ext-ts-workflow',
    difficulty: 'medium',
    summary:
      'Fix timer wheel cancel tombstones and inclusive due-tick firing, plus timeout retry and dead_letter transitions',
    ownedFiles: ['src/timer-wheel.mjs', 'src/state-machine.mjs', 'src/runtime.mjs'],
    contextFiles: ['src/event-log.mjs', 'src/compensator.mjs'],
    prompt: [
      'In the `ext-ts-workflow` repository, delayed timer execution and step timeout retries are broken:',
      '(1) cancelled timers still fire when advancing ticks,',
      '(2) timers due at the exact current tick (`dueAtTick === nowTick`) fail to fire, and',
      '(3) step timeouts either skip retry scheduling or allow retries past `maxAttempts` instead of transitioning to `dead_letter`.',
      'Fix only `src/timer-wheel.mjs`, `src/state-machine.mjs`, and `src/runtime.mjs`.',
      'Read-only context files (do not modify): `src/event-log.mjs`, `src/compensator.mjs`.',
      'Invariant contract:',
      '- `TimerWheel.cancel(id)` records a cancel tombstone and prevents that timer from ever firing.',
      '- `TimerWheel.advanceTo(targetTick)` fires all non-cancelled timers with `dueAtTick <= nowTick` in deterministic `(dueAtTick, id)` ascending order.',
      '- On step timeout, retry up to `maxAttempts` total attempts (scheduling the next attempt and its timeout timer); when `attempts >= maxAttempts`, transition the workflow to `dead_letter` with no further retries.',
      'Verify with: `node --test tests/public_lh_t03.test.mjs`.',
    ].join(' '),
    publicTestFiles: ['tests/public_lh_t03.test.mjs'],
    hiddenTestFiles: {
      'tests/hidden_lh_t03.test.mjs': HIDDEN_LH_T03_TEST,
    },
    _publicCmd: [process.execPath, ['--test', 'tests/public_lh_t03.test.mjs']],
    _applyBug(workdir) {
      replaceExact(
        workdir,
        'src/timer-wheel.mjs',
        `  cancel(id) {
    this._cancelled.add(id);
    return this._timers.delete(id);
  }`,
        `  cancel(id) {
    this._cancelled.add(id);
    return false;
  }`,
        'lh-t03',
      );
      replaceExact(
        workdir,
        'src/timer-wheel.mjs',
        `      if (this._cancelled.has(timer.id)) {
        this._timers.delete(timer.id);
        continue;
      }
      if (timer.dueAtTick <= this.nowTick) {`,
        `      if (timer.dueAtTick < this.nowTick) {`,
        'lh-t03',
      );
      replaceExact(
        workdir,
        'src/state-machine.mjs',
        `export function shouldDeadLetterOnTimeout(attempts, maxAttempts) {
  return attempts >= maxAttempts;
}`,
        `export function shouldDeadLetterOnTimeout(attempts, maxAttempts) {
  return attempts > maxAttempts;
}`,
        'lh-t03',
      );
      replaceExact(
        workdir,
        'src/runtime.mjs',
        `      } else {
        this.startStep(timer.workflowId, timer.stepId, {
          maxAttempts: step.maxAttempts,
          timeoutTicks: step.timeoutTicks,
        });
      }`,
        `      } else {
        // BUG(lh-t03): retry scheduling omitted on timeout
      }`,
        'lh-t03',
      );
    },
    _applyFixFallback(workdir) {
      restoreGoldFiles(workdir, ['src/timer-wheel.mjs', 'src/state-machine.mjs', 'src/runtime.mjs']);
    },
  },
  {
    taskId: 'lh-h04',
    suite: 'long-horizon',
    split: 'heldout',
    language: 'typescript',
    repoId: 'ext-ts-workflow',
    difficulty: 'hard',
    summary:
      'Fix saga reverse-order compensation, completed-only filtering, replay idempotency, and best-effort error handling',
    ownedFiles: ['src/compensator.mjs', 'src/state-machine.mjs', 'src/runtime.mjs'],
    contextFiles: ['src/event-log.mjs', 'src/timer-wheel.mjs'],
    prompt: [
      'In the `ext-ts-workflow` repository, saga compensation on downstream step failure violates multiple invariants:',
      '(1) compensation handlers execute in forward order instead of reverse order,',
      '(2) failed steps are erroneously included in `completedSteps` and compensated,',
      '(3) compensation stops on the first handler error instead of attempting remaining compensations, and',
      '(4) replaying compensation re-executes steps that were already compensated.',
      'Fix only `src/compensator.mjs`, `src/state-machine.mjs`, and `src/runtime.mjs`.',
      'Read-only context files (do not modify): `src/event-log.mjs`, `src/timer-wheel.mjs`.',
      'Invariant contract:',
      '- Compensate strictly in reverse completion order of *completed* steps only (never failed or unstarted steps).',
      '- Skip any step already present in `compensatedSteps` during replay.',
      '- If a compensation handler throws, record the error and continue attempting all remaining compensations; transition to `compensated` if all succeed or `compensation_failed` if any threw.',
      'Verify with: `node --test tests/public_lh_h04.test.mjs`.',
    ].join(' '),
    publicTestFiles: ['tests/public_lh_h04.test.mjs'],
    hiddenTestFiles: {
      'tests/hidden_lh_h04.test.mjs': HIDDEN_LH_H04_TEST,
    },
    _publicCmd: [process.execPath, ['--test', 'tests/public_lh_h04.test.mjs']],
    _applyBug(workdir) {
      replaceExact(
        workdir,
        'src/compensator.mjs',
        '  for (const stepId of [...completedSteps].reverse()) {',
        '  for (const stepId of completedSteps) {',
        'lh-h04',
      );
      replaceExact(
        workdir,
        'src/compensator.mjs',
        `      if (typeof onStepFailed === 'function') {
        onStepFailed(stepId, message);
      }
    }`,
        `      if (typeof onStepFailed === 'function') {
        onStepFailed(stepId, message);
      }
      break;
    }`,
        'lh-h04',
      );
      replaceExact(
        workdir,
        'src/state-machine.mjs',
        `      state.steps[stepId] = {
        ...prev,
        status: 'failed',
        error,
      };
      break;`,
        `      state.steps[stepId] = {
        ...prev,
        status: 'failed',
        error,
      };
      if (!state.completedSteps.includes(stepId)) {
        state.completedSteps.push(stepId);
      }
      break;`,
        'lh-h04',
      );
      replaceExact(
        workdir,
        'src/runtime.mjs',
        '      alreadyCompensated: state.compensatedSteps,',
        '      alreadyCompensated: [],',
        'lh-h04',
      );
    },
    _applyFixFallback(workdir) {
      restoreGoldFiles(workdir, ['src/compensator.mjs', 'src/state-machine.mjs', 'src/runtime.mjs']);
    },
  },
  {
    taskId: 'lh-h05',
    suite: 'long-horizon',
    split: 'heldout',
    language: 'typescript',
    repoId: 'ext-ts-workflow',
    difficulty: 'hard',
    summary:
      'Fix sub-workflow fan-out/fan-in barrier dedup, fail_fast immediate failure, late-child suppression, and crash-resume hydration',
    ownedFiles: ['src/event-log.mjs', 'src/state-machine.mjs', 'src/runtime.mjs'],
    contextFiles: ['src/compensator.mjs', 'src/timer-wheel.mjs'],
    prompt: [
      'In the `ext-ts-workflow` repository, the sub-workflow fan-out/fan-in barrier has multiple defects:',
      '(1) duplicate child completion events are not suppressed,',
      '(2) `fail_fast` waits for all children instead of immediately transitioning the parent to `failed` on the first child failure,',
      '(3) late child completions after a terminal status are not ignored and can overwrite terminal state, and',
      '(4) crash-resume snapshot hydration drops the recorded completed child set.',
      'Fix only `src/event-log.mjs`, `src/state-machine.mjs`, and `src/runtime.mjs`.',
      'Read-only context files (do not modify): `src/compensator.mjs`, `src/timer-wheel.mjs`.',
      'Invariant contract:',
      '- `collect_all` waits for all unique `expectedChildren` to settle, then transitions to `completed` (if zero failed) or `partial_failed` (if any failed).',
      '- `fail_fast` immediately transitions the parent to `failed` on the first child failure and ignores any subsequent late child events.',
      '- Duplicate child results for an already-settled `childId` are suppressed (`ignored: true, duplicate: true`) and never double-counted.',
      '- Crash-resume (including via snapshots + event log) preserves the full barrier state (`expectedChildren`, `completedChildren`, `failedChildren`).',
      'Verify with: `node --test tests/public_lh_h05.test.mjs`.',
    ].join(' '),
    publicTestFiles: ['tests/public_lh_h05.test.mjs'],
    hiddenTestFiles: {
      'tests/hidden_lh_h05.test.mjs': HIDDEN_LH_H05_TEST,
    },
    _publicCmd: [process.execPath, ['--test', 'tests/public_lh_h05.test.mjs']],
    _applyBug(workdir) {
      replaceExact(
        workdir,
        'src/event-log.mjs',
        `  _cloneSnapshotState(state) {
    return cloneValue(state);
  }`,
        `  _cloneSnapshotState(state) {
    const cloned = cloneValue(state);
    if (cloned.barrier) {
      cloned.barrier.completedChildren = {};
    }
    return cloned;
  }`,
        'lh-h05',
      );
      replaceExact(
        workdir,
        'src/state-machine.mjs',
        `    case 'WORKFLOW_COMPLETED': {
      if (!isTerminalStatus(state.status)) {
        assertTransition(state.workflowId, state.status, 'completed');
        state.status = 'completed';
      }
      break;
    }`,
        `    case 'WORKFLOW_COMPLETED': {
      state.status = 'completed';
      break;
    }`,
        'lh-h05',
      );
      replaceExact(
        workdir,
        'src/runtime.mjs',
        `    if (isTerminalStatus(current.status) || !current.barrier) {
      return { ignored: true, duplicate: false, state: current };
    }`,
        `    if (!current.barrier) {
      return { ignored: true, duplicate: false, state: current };
    }`,
        'lh-h05',
      );
      replaceExact(
        workdir,
        'src/runtime.mjs',
        `    if (childId in barrier.completedChildren || childId in barrier.failedChildren) {
      return { ignored: true, duplicate: true, state: current };
    }`,
        `    if (false && (childId in barrier.completedChildren || childId in barrier.failedChildren)) {
      return { ignored: true, duplicate: true, state: current };
    }`,
        'lh-h05',
      );
      replaceExact(
        workdir,
        'src/runtime.mjs',
        '    if (updatedBarrier.mode === \'fail_fast\' && !ok) {',
        '    if (false && updatedBarrier.mode === \'fail_fast\' && !ok) {',
        'lh-h05',
      );
    },
    _applyFixFallback(workdir) {
      restoreGoldFiles(workdir, ['src/event-log.mjs', 'src/state-machine.mjs', 'src/runtime.mjs']);
    },
  },
];
