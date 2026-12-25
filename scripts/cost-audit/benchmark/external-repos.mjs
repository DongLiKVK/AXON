import { execFileSync } from 'node:child_process';
import fs from 'node:fs';
import path from 'node:path';

// ---------------------------------------------------------------------------
// Base repository templates (clean reference baselines)
// ---------------------------------------------------------------------------

const RUST_CARGO_TOML = `[package]
name = "ext_rust_ledger"
version = "0.1.0"
edition = "2021"

[dependencies]
`;

const RUST_LIB_RS = `pub mod ledger;
pub mod reconcile;
`;

const RUST_GITIGNORE = `/target
`;

const RUST_LEDGER_REF = `use std::collections::BTreeMap;

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum LedgerError {
    InvalidFeeParams(&'static str),
    InvalidIdempotencyKey,
    InvalidCurrency,
    CurrencyMismatch {
        account: String,
        expected: String,
        actual: String,
    },
    IdempotencyConflict {
        key: String,
    },
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Entry {
    pub idempotency_key: String,
    pub account: String,
    pub currency: String,
    pub amount_minor: i64,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AccountBalance {
    pub currency: String,
    pub balance_minor: i64,
}

#[derive(Debug, Clone, Default)]
pub struct Ledger {
    balances: BTreeMap<String, AccountBalance>,
    seen_keys: BTreeMap<String, Entry>,
}

/// Computes a basis-point fee in minor currency units with an optional upper cap.
///
/// Rules:
/// - \`amount_minor\` must be >= 0
/// - \`bps\` must be in \`0..=10_000\`
/// - if \`cap_minor\` is \`Some(cap)\`, \`cap\` must be >= 0
/// - raw fee = \`(amount_minor as i128 * bps as i128) / 10_000\`
/// - if \`cap_minor\` is \`Some(cap)\`, result is \`raw.min(cap)\`
pub fn compute_fee(
    amount_minor: i64,
    bps: i32,
    cap_minor: Option<i64>,
) -> Result<i64, LedgerError> {
    if amount_minor < 0 {
        return Err(LedgerError::InvalidFeeParams(
            "amount_minor must be non-negative",
        ));
    }
    if !(0..=10_000).contains(&bps) {
        return Err(LedgerError::InvalidFeeParams("bps must be in 0..=10000"));
    }
    if let Some(cap) = cap_minor {
        if cap < 0 {
            return Err(LedgerError::InvalidFeeParams(
                "cap_minor must be non-negative",
            ));
        }
    }
    let raw = ((amount_minor as i128 * bps as i128) / 10_000) as i64;
    let fee = match cap_minor {
        Some(cap) => raw.min(cap),
        None => raw,
    };
    Ok(fee)
}

impl Ledger {
    pub fn new() -> Self {
        Self::default()
    }

    /// Applies an entry with idempotency-key deduplication and per-account
    /// single-currency enforcement.
    ///
    /// Returns \`Ok(true)\` if newly applied, \`Ok(false)\` if an identical entry
    /// with the same idempotency key was already applied.
    pub fn apply_entry(&mut self, entry: Entry) -> Result<bool, LedgerError> {
        if entry.idempotency_key.trim().is_empty() {
            return Err(LedgerError::InvalidIdempotencyKey);
        }
        if entry.currency.trim().is_empty() {
            return Err(LedgerError::InvalidCurrency);
        }
        if let Some(existing) = self.seen_keys.get(&entry.idempotency_key) {
            if existing == &entry {
                return Ok(false);
            }
            return Err(LedgerError::IdempotencyConflict {
                key: entry.idempotency_key,
            });
        }
        if let Some(acc) = self.balances.get(&entry.account) {
            if acc.currency != entry.currency {
                return Err(LedgerError::CurrencyMismatch {
                    account: entry.account,
                    expected: acc.currency.clone(),
                    actual: entry.currency,
                });
            }
        }

        let acc = self
            .balances
            .entry(entry.account.clone())
            .or_insert_with(|| AccountBalance {
                currency: entry.currency.clone(),
                balance_minor: 0,
            });
        acc.balance_minor += entry.amount_minor;
        self.seen_keys.insert(entry.idempotency_key.clone(), entry);
        Ok(true)
    }

    pub fn balance(&self, account: &str) -> Option<&AccountBalance> {
        self.balances.get(account)
    }

    pub fn balances(&self) -> &BTreeMap<String, AccountBalance> {
        &self.balances
    }
}
`;

const RUST_RECONCILE_REF = `use std::collections::BTreeMap;

use crate::ledger::{AccountBalance, Entry, Ledger, LedgerError};

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ReconcileReport {
    pub applied_count: usize,
    pub deduplicated_count: usize,
    pub balances: BTreeMap<String, AccountBalance>,
}

/// Reconciles a batch of entries into a fresh ledger, deduplicating identical
/// idempotency keys and rejecting conflicting replays or cross-currency entries
/// on the same account.
pub fn reconcile_balances(entries: &[Entry]) -> Result<ReconcileReport, LedgerError> {
    let mut ledger = Ledger::new();
    let mut applied_count = 0usize;
    let mut deduplicated_count = 0usize;

    for entry in entries {
        if ledger.apply_entry(entry.clone())? {
            applied_count += 1;
        } else {
            deduplicated_count += 1;
        }
    }

    Ok(ReconcileReport {
        applied_count,
        deduplicated_count,
        balances: ledger.balances().clone(),
    })
}
`;

const TS_PACKAGE_JSON = `{
  "name": "ext-ts-scheduler",
  "version": "0.1.0",
  "private": true,
  "type": "module"
}
`;

const TS_BACKOFF_REF = `export interface BackoffOptions {
  baseMs: number;
  maxMs: number;
  attempt: number;
  jitterRatio?: number;
  seed?: number;
}

/**
 * Computes deterministic exponential backoff in milliseconds.
 * - Rejects negative or non-finite baseMs / maxMs / attempt with RangeError.
 * - Caps exponent safely to prevent overflow to Infinity/NaN.
 * - Clamps jitterRatio and seed to [0, 1].
 * - Clamps final result to [0, maxMs] and rounds to nearest integer.
 */
export function computeBackoffMs(options: BackoffOptions): number {
  const { baseMs, maxMs, attempt } = options;
  if (!Number.isFinite(baseMs) || baseMs < 0) {
    throw new RangeError('baseMs must be a finite non-negative number');
  }
  if (!Number.isFinite(maxMs) || maxMs < 0) {
    throw new RangeError('maxMs must be a finite non-negative number');
  }
  if (!Number.isFinite(attempt) || attempt < 0) {
    throw new RangeError('attempt must be a finite non-negative number');
  }
  if (baseMs === 0 || maxMs === 0) {
    return 0;
  }

  const rawJitter = options.jitterRatio ?? 0;
  const rawSeed = options.seed ?? 0.5;
  const jitterRatio = Number.isFinite(rawJitter) ? Math.min(1, Math.max(0, rawJitter)) : 0;
  const seed = Number.isFinite(rawSeed) ? Math.min(1, Math.max(0, rawSeed)) : 0.5;

  const safeExponent = Math.min(Math.floor(attempt), 53);
  const rawExp = baseMs * (2 ** safeExponent);
  const capped = Number.isFinite(rawExp) ? Math.min(rawExp, maxMs) : maxMs;

  const factor = 1 + jitterRatio * (2 * seed - 1);
  const jittered = capped * factor;
  const clamped = Math.min(maxMs, Math.max(0, jittered));
  return Math.round(clamped);
}
`;

const TS_QUEUE_REF = `export interface ScheduledJob {
  id: string;
  basePriority: number;
  enqueuedAtTick: number;
  dependsOn?: string[];
}

export class AgingPriorityQueue {
  private readonly jobs: Map<string, ScheduledJob>;
  private readonly completed: Set<string>;
  private readonly agingRate: number;

  constructor(agingRate = 1) {
    if (!Number.isFinite(agingRate) || agingRate < 0) {
      throw new RangeError('agingRate must be a finite non-negative number');
    }
    this.jobs = new Map();
    this.completed = new Set();
    this.agingRate = agingRate;
  }

  enqueue(job: ScheduledJob): void {
    this.jobs.set(job.id, {
      id: job.id,
      basePriority: job.basePriority,
      enqueuedAtTick: job.enqueuedAtTick,
      dependsOn: job.dependsOn ? [...job.dependsOn] : [],
    });
  }

  effectivePriority(job: ScheduledJob, currentTick: number): number {
    const waited = Math.max(0, currentTick - job.enqueuedAtTick);
    return job.basePriority + waited * this.agingRate;
  }

  isReady(job: ScheduledJob): boolean {
    const deps = job.dependsOn ?? [];
    for (const dep of deps) {
      if (!this.completed.has(dep)) {
        return false;
      }
    }
    return true;
  }

  markCompleted(jobId: string): void {
    this.completed.add(jobId);
  }

  isCompleted(jobId: string): boolean {
    return this.completed.has(jobId);
  }

  dequeueReady(currentTick: number): ScheduledJob | null {
    let best: ScheduledJob | null = null;
    let bestPriority = -Infinity;

    for (const job of this.jobs.values()) {
      if (!this.isReady(job)) {
        continue;
      }
      const prio = this.effectivePriority(job, currentTick);
      if (best === null) {
        best = job;
        bestPriority = prio;
        continue;
      }
      if (prio > bestPriority) {
        best = job;
        bestPriority = prio;
      } else if (prio === bestPriority) {
        if (
          job.enqueuedAtTick < best.enqueuedAtTick ||
          (job.enqueuedAtTick === best.enqueuedAtTick && job.id < best.id)
        ) {
          best = job;
          bestPriority = prio;
        }
      }
    }

    if (best !== null) {
      this.jobs.delete(best.id);
    }
    return best;
  }

  size(): number {
    return this.jobs.size;
  }
}
`;

const TS_LEASE_REF = `export interface LeaseRecord {
  jobId: string;
  workerId: string;
  token: number;
  expiresAtMs: number;
}

export class LeaseManager {
  private nextToken: number;
  private readonly active: Map<string, LeaseRecord>;
  private readonly completed: Set<string>;

  constructor() {
    this.nextToken = 0;
    this.active = new Map();
    this.completed = new Set();
  }

  acquire(jobId: string, workerId: string, nowMs: number, ttlMs: number): LeaseRecord | null {
    if (!Number.isFinite(ttlMs) || ttlMs <= 0) {
      throw new RangeError('ttlMs must be a finite positive number');
    }
    if (this.completed.has(jobId)) {
      return null;
    }
    const existing = this.active.get(jobId);
    if (existing && existing.expiresAtMs > nowMs) {
      return null;
    }
    this.nextToken += 1;
    const record: LeaseRecord = {
      jobId,
      workerId,
      token: this.nextToken,
      expiresAtMs: nowMs + ttlMs,
    };
    this.active.set(jobId, record);
    return { ...record };
  }

  complete(jobId: string, token: number, nowMs: number): boolean {
    if (this.completed.has(jobId)) {
      return false;
    }
    const existing = this.active.get(jobId);
    if (!existing) {
      return false;
    }
    if (existing.token !== token) {
      return false;
    }
    if (existing.expiresAtMs <= nowMs) {
      this.active.delete(jobId);
      return false;
    }
    this.active.delete(jobId);
    this.completed.add(jobId);
    return true;
  }

  /**
   * Cancels an active lease matching \`token\`.
   * Returns true only on the transition from active -> cancelled.
   * Repeated cancel with the same token (or mismatched/completed job) is a safe no-op returning false.
   */
  cancel(jobId: string, token: number): boolean {
    if (this.completed.has(jobId)) {
      return false;
    }
    const existing = this.active.get(jobId);
    if (!existing || existing.token !== token) {
      return false;
    }
    this.active.delete(jobId);
    return true;
  }

  isCompleted(jobId: string): boolean {
    return this.completed.has(jobId);
  }

  getActiveLease(jobId: string, nowMs: number): LeaseRecord | null {
    const existing = this.active.get(jobId);
    if (!existing || existing.expiresAtMs <= nowMs) {
      return null;
    }
    return { ...existing };
  }
}
`;

const TS_BREAKER_REF = `export type BreakerState = 'closed' | 'open' | 'half-open';

export interface BreakerOptions {
  windowSize: number;
  failureThreshold: number;
  cooldownMs: number;
  maxHalfOpenProbes: number;
}

export class CircuitBreaker {
  private readonly windowSize: number;
  private readonly failureThreshold: number;
  private readonly cooldownMs: number;
  private readonly maxHalfOpenProbes: number;

  private state: BreakerState;
  private outcomes: boolean[];
  private openedAtMs: number | null;
  private halfOpenInFlight: number;
  private halfOpenSuccesses: number;

  constructor(options: BreakerOptions) {
    if (options.windowSize <= 0) {
      throw new RangeError('windowSize must be positive');
    }
    if (options.failureThreshold <= 0 || options.failureThreshold > 1) {
      throw new RangeError('failureThreshold must be in (0, 1]');
    }
    if (options.cooldownMs < 0) {
      throw new RangeError('cooldownMs must be non-negative');
    }
    if (options.maxHalfOpenProbes <= 0) {
      throw new RangeError('maxHalfOpenProbes must be positive');
    }

    this.windowSize = options.windowSize;
    this.failureThreshold = options.failureThreshold;
    this.cooldownMs = options.cooldownMs;
    this.maxHalfOpenProbes = options.maxHalfOpenProbes;

    this.state = 'closed';
    this.outcomes = [];
    this.openedAtMs = null;
    this.halfOpenInFlight = 0;
    this.halfOpenSuccesses = 0;
  }

  getState(nowMs: number): BreakerState {
    if (
      this.state === 'open' &&
      this.openedAtMs !== null &&
      nowMs - this.openedAtMs >= this.cooldownMs
    ) {
      this.state = 'half-open';
      this.halfOpenInFlight = 0;
      this.halfOpenSuccesses = 0;
    }
    return this.state;
  }

  allowRequest(nowMs: number): boolean {
    const current = this.getState(nowMs);
    if (current === 'closed') {
      return true;
    }
    if (current === 'open') {
      return false;
    }
    if (this.halfOpenInFlight < this.maxHalfOpenProbes) {
      this.halfOpenInFlight += 1;
      return true;
    }
    return false;
  }

  recordSuccess(nowMs: number): void {
    const current = this.getState(nowMs);
    if (current === 'half-open') {
      this.halfOpenInFlight = Math.max(0, this.halfOpenInFlight - 1);
      this.halfOpenSuccesses += 1;
      if (this.halfOpenSuccesses >= this.maxHalfOpenProbes) {
        this.state = 'closed';
        this.outcomes = [];
        this.openedAtMs = null;
        this.halfOpenInFlight = 0;
        this.halfOpenSuccesses = 0;
      }
      return;
    }
    if (current === 'closed') {
      this.pushOutcome(true);
    }
  }

  recordFailure(nowMs: number): void {
    const current = this.getState(nowMs);
    if (current === 'half-open') {
      this.state = 'open';
      this.openedAtMs = nowMs;
      this.outcomes = [];
      this.halfOpenInFlight = 0;
      this.halfOpenSuccesses = 0;
      return;
    }
    if (current === 'closed') {
      this.pushOutcome(false);
      if (this.outcomes.length >= this.windowSize) {
        const failures = this.outcomes.filter((ok) => !ok).length;
        if (failures / this.outcomes.length >= this.failureThreshold) {
          this.state = 'open';
          this.openedAtMs = nowMs;
          this.outcomes = [];
        }
      }
    }
  }

  private pushOutcome(success: boolean): void {
    this.outcomes.push(success);
    if (this.outcomes.length > this.windowSize) {
      this.outcomes.shift();
    }
  }
}
`;

const TS_SCHEDULER_REF = `import type { ScheduledJob } from './queue.ts';
import { AgingPriorityQueue } from './queue.ts';
import type { LeaseRecord } from './lease.ts';
import { LeaseManager } from './lease.ts';
import { CircuitBreaker } from './breaker.ts';

export class JobScheduler {
  readonly queue: AgingPriorityQueue;
  readonly leases: LeaseManager;
  readonly breaker: CircuitBreaker;

  constructor(
    queue: AgingPriorityQueue,
    leases: LeaseManager,
    breaker: CircuitBreaker,
  ) {
    this.queue = queue;
    this.leases = leases;
    this.breaker = breaker;
  }

  submit(job: ScheduledJob): void {
    this.queue.enqueue(job);
  }

  dispatchNext(
    workerId: string,
    currentTick: number,
    nowMs: number,
    ttlMs: number,
  ): LeaseRecord | null {
    if (this.queue.size() === 0) {
      return null;
    }
    if (!this.breaker.allowRequest(nowMs)) {
      return null;
    }
    const job = this.queue.dequeueReady(currentTick);
    if (!job) {
      return null;
    }
    const lease = this.leases.acquire(job.id, workerId, nowMs, ttlMs);
    if (!lease) {
      return null;
    }
    return lease;
  }

  completeJob(jobId: string, token: number, nowMs: number): boolean {
    const ok = this.leases.complete(jobId, token, nowMs);
    if (!ok) {
      return false;
    }
    this.queue.markCompleted(jobId);
    this.breaker.recordSuccess(nowMs);
    return true;
  }

  cancelJob(jobId: string, token: number, nowMs: number): boolean {
    const cancelled = this.leases.cancel(jobId, token);
    if (cancelled) {
      this.breaker.recordFailure(nowMs);
    }
    return cancelled;
  }
}
`;

const PY_INIT = ``;

const PY_PARSER_REF = `from __future__ import annotations

import math
from typing import Any


def _coerce_float(raw: Any) -> float | None:
    if isinstance(raw, bool) or raw is None:
        return None
    if isinstance(raw, (int, float)):
        val = float(raw)
        return val if math.isfinite(val) else None
    if isinstance(raw, str):
        text = raw.strip()
        if not text:
            return None
        try:
            val = float(text)
        except ValueError:
            return None
        return val if math.isfinite(val) else None
    return None


def parse_rows(
    raw_rows: list[Any],
) -> tuple[list[dict[str, Any]], list[tuple[int, Any, str]]]:
    """Validate and coerce raw record rows.

    Expected row schema (dict):
      - group: non-empty stripped string (must be str)
      - value: finite numeric value (int/float/numeric str; reject bool/None/NaN/Inf)
      - weight: optional finite numeric value >= 0 (default 1.0 if omitted; reject bool/None/negative)

    Returns (valid_rows, quarantined) where quarantined entries are (index, raw_row, reason).
    """
    valid: list[dict[str, Any]] = []
    quarantined: list[tuple[int, Any, str]] = []

    for idx, row in enumerate(raw_rows):
        if not isinstance(row, dict):
            quarantined.append((idx, row, "not_a_dict"))
            continue

        group_raw = row.get("group")
        if not isinstance(group_raw, str) or not group_raw.strip():
            quarantined.append((idx, row, "invalid_group"))
            continue
        group = group_raw.strip()

        if "value" not in row:
            quarantined.append((idx, row, "missing_value"))
            continue
        value = _coerce_float(row["value"])
        if value is None:
            quarantined.append((idx, row, "invalid_value"))
            continue

        if "weight" in row:
            weight = _coerce_float(row["weight"])
            if weight is None or weight < 0:
                quarantined.append((idx, row, "invalid_weight"))
                continue
        else:
            weight = 1.0

        valid.append({"group": group, "value": value, "weight": weight})

    return valid, quarantined
`;

const PY_TRANSFORM_REF = `from __future__ import annotations

from typing import Any

from pipeline.parser import parse_rows


def weighted_mean_by_group(rows: list[dict[str, Any]]) -> dict[str, float | None]:
    """Compute null-safe weighted mean per group.

    Returns None for any group whose total weight is 0.
    """
    sums: dict[str, float] = {}
    weights: dict[str, float] = {}
    groups: set[str] = set()

    for row in rows:
        if not isinstance(row, dict):
            continue
        group = row.get("group")
        if not isinstance(group, str) or not group.strip():
            continue
        group = group.strip()
        groups.add(group)

        val = row.get("value")
        wt = row.get("weight", 1.0)
        if isinstance(val, bool) or isinstance(wt, bool) or val is None or wt is None:
            continue
        if wt < 0:
            continue

        sums[group] = sums.get(group, 0.0) + float(val) * float(wt)
        weights[group] = weights.get(group, 0.0) + float(wt)

    result: dict[str, float | None] = {}
    for group in sorted(groups):
        total_w = weights.get(group, 0.0)
        if total_w == 0.0:
            result[group] = None
        else:
            result[group] = sums[group] / total_w
    return result


def aggregate_raw(
    raw_rows: list[Any],
) -> tuple[dict[str, float | None], list[tuple[int, Any, str]]]:
    valid, quarantined = parse_rows(raw_rows)
    return weighted_mean_by_group(valid), quarantined
`;

const PY_WINDOW_REF = `from __future__ import annotations

from datetime import datetime, timedelta, timezone

_EPOCH = datetime(1970, 1, 1, tzinfo=timezone.utc)


def parse_utc_timestamp(ts: str | datetime) -> datetime:
    """Parse an ISO-8601 string or datetime into a UTC-aware datetime.

    - Trailing 'Z' or 'z' is normalized to '+00:00'.
    - Naive datetimes and naive ISO strings are treated as UTC.
    - Aware datetimes with non-UTC offsets are converted to UTC.
    """
    if isinstance(ts, datetime):
        dt = ts
    elif isinstance(ts, str):
        text = ts.strip()
        if not text:
            raise ValueError("timestamp string must be non-empty")
        if text.endswith(("Z", "z")):
            text = text[:-1] + "+00:00"
        dt = datetime.fromisoformat(text)
    else:
        raise ValueError("timestamp must be a str or datetime")

    if dt.tzinfo is None:
        return dt.replace(tzinfo=timezone.utc)
    return dt.astimezone(timezone.utc)


def tumbling_window_bounds(
    ts: str | datetime,
    window_seconds: int,
) -> tuple[datetime, datetime]:
    """Return half-open tumbling window [start, end) containing \`ts\` in UTC.

    Rejects bool or non-positive \`window_seconds\` with ValueError.
    """
    if (
        isinstance(window_seconds, bool)
        or not isinstance(window_seconds, int)
        or window_seconds <= 0
    ):
        raise ValueError("window_seconds must be a positive integer")

    utc_dt = parse_utc_timestamp(ts)
    delta = utc_dt - _EPOCH
    total_seconds = delta.days * 86400 + delta.seconds
    bucket_start_sec = (total_seconds // window_seconds) * window_seconds
    start = _EPOCH + timedelta(seconds=bucket_start_sec)
    end = start + timedelta(seconds=window_seconds)
    return start, end


def in_window(ts: str | datetime, start: datetime, end: datetime) -> bool:
    """Half-open membership check: start <= ts < end (all normalized to UTC)."""
    utc_dt = parse_utc_timestamp(ts)
    utc_start = parse_utc_timestamp(start)
    utc_end = parse_utc_timestamp(end)
    return utc_start <= utc_dt < utc_end
`;

const PY_DAG_REF = `from __future__ import annotations

import heapq


class CycleError(ValueError):
    """Raised when a dependency graph contains a cycle."""

    def __init__(self, cycle: list[str]) -> None:
        self.cycle = list(cycle)
        super().__init__(f"Cycle detected: {' -> '.join(self.cycle)}")


def topo_sort(graph: dict[str, list[str]]) -> list[str]:
    """Return deterministic lexicographic topological order for \`graph\`.

    \`graph\` maps each node -> list of upstream dependency node IDs.
    - Raises KeyError on any unknown dependency.
    - Raises CycleError(cycle) with closed path \`cycle[0] == cycle[-1]\`.
    """
    in_degree: dict[str, int] = {node: 0 for node in graph}
    dependents: dict[str, list[str]] = {node: [] for node in graph}

    for node, deps in graph.items():
        seen_deps: set[str] = set()
        for dep in deps:
            if dep not in graph:
                raise KeyError(f"Unknown dependency '{dep}' referenced by '{node}'")
            if dep in seen_deps:
                continue
            seen_deps.add(dep)
            in_degree[node] += 1
            dependents[dep].append(node)

    ready: list[str] = [node for node, deg in in_degree.items() if deg == 0]
    heapq.heapify(ready)

    order: list[str] = []
    while ready:
        current = heapq.heappop(ready)
        order.append(current)
        for nxt in dependents[current]:
            in_degree[nxt] -= 1
            if in_degree[nxt] == 0:
                heapq.heappush(ready, nxt)

    if len(order) != len(graph):
        raise CycleError(_find_cycle(graph))

    return order


def _find_cycle(graph: dict[str, list[str]]) -> list[str]:
    state: dict[str, int] = {}
    stack: list[str] = []
    index_in_stack: dict[str, int] = {}

    def dfs(node: str) -> list[str] | None:
        state[node] = 1
        index_in_stack[node] = len(stack)
        stack.append(node)
        for dep in sorted(graph[node]):
            st = state.get(dep, 0)
            if st == 1:
                start = index_in_stack[dep]
                return stack[start:] + [dep]
            if st == 0:
                found = dfs(dep)
                if found is not None:
                    return found
        stack.pop()
        del index_in_stack[node]
        state[node] = 2
        return None

    for node in sorted(graph):
        if state.get(node, 0) == 0:
            found = dfs(node)
            if found is not None:
                return found
    return []
`;

const PY_CHECKPOINT_REF = `from __future__ import annotations

import copy
from typing import Any, Callable


class CheckpointStore:
    """In-memory transactional store with deep-copy snapshots and idempotent apply."""

    def __init__(self, initial: dict[str, Any] | None = None) -> None:
        self._state: dict[str, Any] = (
            copy.deepcopy(initial) if initial is not None else {}
        )
        self._snapshot: dict[str, Any] | None = None
        self._applied_keys: set[str] = set()
        self._snapshot_applied_keys: set[str] | None = None

    @property
    def state(self) -> dict[str, Any]:
        return self._state

    def begin(self) -> None:
        if self._snapshot is not None:
            raise RuntimeError("Transaction already in progress")
        self._snapshot = copy.deepcopy(self._state)
        self._snapshot_applied_keys = set(self._applied_keys)

    def commit(self) -> None:
        if self._snapshot is None:
            raise RuntimeError("No active transaction to commit")
        self._snapshot = None
        self._snapshot_applied_keys = None

    def rollback(self) -> None:
        if self._snapshot is None:
            raise RuntimeError("No active transaction to rollback")
        self._state = copy.deepcopy(self._snapshot)
        self._applied_keys = set(self._snapshot_applied_keys or set())
        self._snapshot = None
        self._snapshot_applied_keys = None

    def is_applied(self, key: str) -> bool:
        return key in self._applied_keys

    def apply(self, key: str, fn: Callable[[dict[str, Any]], Any]) -> bool:
        """Idempotently apply \`fn(state)\` under \`key\`.

        Returns True if applied now, False if \`key\` was already applied.
        """
        if key in self._applied_keys:
            return False
        fn(self._state)
        self._applied_keys.add(key)
        return True
`;

const PY_RUNNER_REF = `from __future__ import annotations

from dataclasses import dataclass
from typing import Any, Callable

from pipeline.checkpoint import CheckpointStore
from pipeline.dag import topo_sort


@dataclass
class TaskResult:
    status: str  # "ok" | "failed" | "skipped"
    attempts: int
    value: Any = None
    error: str | None = None


def run_dag(
    graph: dict[str, list[str]],
    handlers: dict[str, Callable[[dict[str, Any]], Any]],
    store: CheckpointStore | None = None,
    max_retries: int = 0,
) -> dict[str, TaskResult]:
    """Execute a DAG of tasks in deterministic topological order.

    - Skips any downstream task if any upstream dependency has status != "ok".
    - Attempts each ready task at most \`max_retries + 1\` times.
    - When \`store\` is provided, wraps each attempt in begin/commit/rollback
      and applies via \`store.apply(node, ...)\`.
    """
    if (
        isinstance(max_retries, bool)
        or not isinstance(max_retries, int)
        or max_retries < 0
    ):
        raise ValueError("max_retries must be a non-negative integer")

    order = topo_sort(graph)
    results: dict[str, TaskResult] = {}

    for node in order:
        deps = graph[node]
        if any(results[dep].status != "ok" for dep in deps):
            results[node] = TaskResult(status="skipped", attempts=0)
            continue

        handler = handlers[node]
        max_attempts = max_retries + 1
        attempts = 0
        last_error: str | None = None
        succeeded = False
        result_value: Any = None

        while attempts < max_attempts:
            attempts += 1
            if store is not None:
                store.begin()
                try:
                    holder: list[Any] = []
                    if not store.is_applied(node):
                        store.apply(node, lambda st: holder.append(handler(st)))
                        result_value = holder[0] if holder else None
                    store.commit()
                    succeeded = True
                    break
                except Exception as exc:
                    store.rollback()
                    last_error = str(exc)
            else:
                try:
                    result_value = handler({})
                    succeeded = True
                    break
                except Exception as exc:
                    last_error = str(exc)

        if succeeded:
            results[node] = TaskResult(
                status="ok", attempts=attempts, value=result_value
            )
        else:
            results[node] = TaskResult(
                status="failed", attempts=attempts, error=last_error
            )

    return results
`;

const REPO_TEMPLATES = {
  'ext-rust-ledger': {
    language: 'rust',
    baseFiles: {
      '.gitignore': RUST_GITIGNORE,
      'Cargo.toml': RUST_CARGO_TOML,
      'src/lib.rs': RUST_LIB_RS,
      'src/ledger.rs': RUST_LEDGER_REF,
      'src/reconcile.rs': RUST_RECONCILE_REF,
    },
  },
  'ext-ts-scheduler': {
    language: 'typescript',
    baseFiles: {
      'package.json': TS_PACKAGE_JSON,
      'src/backoff.ts': TS_BACKOFF_REF,
      'src/queue.ts': TS_QUEUE_REF,
      'src/lease.ts': TS_LEASE_REF,
      'src/breaker.ts': TS_BREAKER_REF,
      'src/scheduler.ts': TS_SCHEDULER_REF,
    },
  },
  'ext-py-pipeline': {
    language: 'python',
    baseFiles: {
      'pipeline/__init__.py': PY_INIT,
      'pipeline/parser.py': PY_PARSER_REF,
      'pipeline/transform.py': PY_TRANSFORM_REF,
      'pipeline/window.py': PY_WINDOW_REF,
      'pipeline/dag.py': PY_DAG_REF,
      'pipeline/checkpoint.py': PY_CHECKPOINT_REF,
      'pipeline/runner.py': PY_RUNNER_REF,
      'tests/__init__.py': PY_INIT,
    },
  },
};

// ---------------------------------------------------------------------------
// Task Specifications (10 tasks: 3 tuning + 7 heldout)
// ---------------------------------------------------------------------------

export const EXTERNAL_TASK_SPECS = [
  // 1. t01
  {
    taskId: 't01',
    split: 'tuning',
    language: 'rust',
    repoId: 'ext-rust-ledger',
    difficulty: 'easy',
    summary:
      'Fix compute_fee validation guards (amount_minor>=0, bps in 0..=10000, cap_minor>=0) and cap clamping (.min instead of .max).',
    ownedFiles: ['src/ledger.rs'],
    prompt:
      'Fix `compute_fee` in `src/ledger.rs` so it rejects negative `amount_minor`, `bps` outside `0..=10_000`, and negative `cap_minor` with `Err(LedgerError::InvalidFeeParams(_))`, and caps the computed fee using `.min(cap)` rather than `.max(cap)`. Verify with `cargo test --test public_tests`.',
    buggyFiles: {
      'src/ledger.rs': RUST_LEDGER_REF.replace(
        `pub fn compute_fee(
    amount_minor: i64,
    bps: i32,
    cap_minor: Option<i64>,
) -> Result<i64, LedgerError> {
    if amount_minor < 0 {
        return Err(LedgerError::InvalidFeeParams(
            "amount_minor must be non-negative",
        ));
    }
    if !(0..=10_000).contains(&bps) {
        return Err(LedgerError::InvalidFeeParams("bps must be in 0..=10000"));
    }
    if let Some(cap) = cap_minor {
        if cap < 0 {
            return Err(LedgerError::InvalidFeeParams(
                "cap_minor must be non-negative",
            ));
        }
    }
    let raw = ((amount_minor as i128 * bps as i128) / 10_000) as i64;
    let fee = match cap_minor {
        Some(cap) => raw.min(cap),
        None => raw,
    };
    Ok(fee)
}`,
        `pub fn compute_fee(
    amount_minor: i64,
    bps: i32,
    cap_minor: Option<i64>,
) -> Result<i64, LedgerError> {
    let raw = ((amount_minor as i128 * bps as i128) / 10_000) as i64;
    let fee = match cap_minor {
        Some(cap) => raw.max(cap),
        None => raw,
    };
    Ok(fee)
}`,
      ),
    },
    referenceFix: {
      'src/ledger.rs': RUST_LEDGER_REF,
    },
    publicTestFiles: {
      'tests/public_tests.rs': `use ext_rust_ledger::ledger::{compute_fee, LedgerError};

#[test]
fn fee_caps_at_upper_bound() {
    assert_eq!(compute_fee(100_000, 250, Some(500)), Ok(500));
    assert_eq!(compute_fee(10_000, 250, Some(500)), Ok(250));
    assert_eq!(compute_fee(10_000, 250, None), Ok(250));
}

#[test]
fn fee_rejects_invalid_params() {
    assert!(matches!(
        compute_fee(-1, 100, None),
        Err(LedgerError::InvalidFeeParams(_))
    ));
    assert!(matches!(
        compute_fee(1_000, 10_001, None),
        Err(LedgerError::InvalidFeeParams(_))
    ));
    assert!(matches!(
        compute_fee(1_000, 100, Some(-10)),
        Err(LedgerError::InvalidFeeParams(_))
    ));
}
`,
    },
    hiddenTestFiles: {
      'tests/hidden_tests.rs': `use ext_rust_ledger::ledger::{compute_fee, LedgerError};

#[test]
fn fee_boundary_and_overflow_cases() {
    assert_eq!(compute_fee(0, 0, Some(0)), Ok(0));
    assert_eq!(compute_fee(50_000, 10_000, Some(50_000)), Ok(50_000));
    assert_eq!(compute_fee(50_000, 10_000, Some(0)), Ok(0));
    assert_eq!(compute_fee(i64::MAX / 2, 10_000, None), Ok(i64::MAX / 2));
    assert!(matches!(
        compute_fee(1_000, -1, None),
        Err(LedgerError::InvalidFeeParams(_))
    ));
}
`,
    },
  },

  // 2. h01
  {
    taskId: 'h01',
    split: 'heldout',
    language: 'rust',
    repoId: 'ext-rust-ledger',
    difficulty: 'medium',
    summary:
      'Enforce idempotency-key deduplication, conflicting replay rejection, and per-account cross-currency rejection across apply_entry and reconcile_balances.',
    ownedFiles: ['src/ledger.rs', 'src/reconcile.rs'],
    prompt:
      'Fix `Ledger::apply_entry` in `src/ledger.rs` and `reconcile_balances` in `src/reconcile.rs` so identical idempotency keys are deduplicated (`Ok(false)` / `deduplicated_count`), conflicting replays with the same key return `Err(LedgerError::IdempotencyConflict { key })`, and cross-currency entries on an existing account return `Err(LedgerError::CurrencyMismatch { .. })`. Verify with `cargo test --test public_tests`.',
    buggyFiles: {
      'src/ledger.rs': RUST_LEDGER_REF.replace(
        `    pub fn apply_entry(&mut self, entry: Entry) -> Result<bool, LedgerError> {
        if entry.idempotency_key.trim().is_empty() {
            return Err(LedgerError::InvalidIdempotencyKey);
        }
        if entry.currency.trim().is_empty() {
            return Err(LedgerError::InvalidCurrency);
        }
        if let Some(existing) = self.seen_keys.get(&entry.idempotency_key) {
            if existing == &entry {
                return Ok(false);
            }
            return Err(LedgerError::IdempotencyConflict {
                key: entry.idempotency_key,
            });
        }
        if let Some(acc) = self.balances.get(&entry.account) {
            if acc.currency != entry.currency {
                return Err(LedgerError::CurrencyMismatch {
                    account: entry.account,
                    expected: acc.currency.clone(),
                    actual: entry.currency,
                });
            }
        }

        let acc = self
            .balances
            .entry(entry.account.clone())
            .or_insert_with(|| AccountBalance {
                currency: entry.currency.clone(),
                balance_minor: 0,
            });
        acc.balance_minor += entry.amount_minor;
        self.seen_keys.insert(entry.idempotency_key.clone(), entry);
        Ok(true)
    }`,
        `    pub fn apply_entry(&mut self, entry: Entry) -> Result<bool, LedgerError> {
        let acc = self
            .balances
            .entry(entry.account.clone())
            .or_insert_with(|| AccountBalance {
                currency: entry.currency.clone(),
                balance_minor: 0,
            });
        acc.currency = entry.currency.clone();
        acc.balance_minor += entry.amount_minor;
        Ok(true)
    }`,
      ),
      'src/reconcile.rs': `use std::collections::BTreeMap;

use crate::ledger::{AccountBalance, Entry, LedgerError};

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ReconcileReport {
    pub applied_count: usize,
    pub deduplicated_count: usize,
    pub balances: BTreeMap<String, AccountBalance>,
}

pub fn reconcile_balances(entries: &[Entry]) -> Result<ReconcileReport, LedgerError> {
    let mut balances: BTreeMap<String, AccountBalance> = BTreeMap::new();
    for entry in entries {
        let acc = balances
            .entry(entry.account.clone())
            .or_insert_with(|| AccountBalance {
                currency: entry.currency.clone(),
                balance_minor: 0,
            });
        acc.currency = entry.currency.clone();
        acc.balance_minor += entry.amount_minor;
    }
    Ok(ReconcileReport {
        applied_count: entries.len(),
        deduplicated_count: 0,
        balances,
    })
}
`,
    },
    referenceFix: {
      'src/ledger.rs': RUST_LEDGER_REF,
      'src/reconcile.rs': RUST_RECONCILE_REF,
    },
    publicTestFiles: {
      'tests/public_tests.rs': `use ext_rust_ledger::ledger::{Entry, Ledger, LedgerError};
use ext_rust_ledger::reconcile::reconcile_balances;

fn mk(key: &str, account: &str, currency: &str, amount_minor: i64) -> Entry {
    Entry {
        idempotency_key: key.to_string(),
        account: account.to_string(),
        currency: currency.to_string(),
        amount_minor,
    }
}

#[test]
fn ledger_deduplicates_identical_key_and_rejects_currency_mismatch() {
    let mut ledger = Ledger::new();
    assert_eq!(ledger.apply_entry(mk("k1", "acct-1", "USD", 1000)), Ok(true));
    assert_eq!(ledger.apply_entry(mk("k1", "acct-1", "USD", 1000)), Ok(false));
    assert_eq!(ledger.balance("acct-1").unwrap().balance_minor, 1000);

    let err = ledger
        .apply_entry(mk("k2", "acct-1", "EUR", 500))
        .unwrap_err();
    assert!(matches!(err, LedgerError::CurrencyMismatch { .. }));
}

#[test]
fn reconcile_deduplicates_and_counts() {
    let report = reconcile_balances(&[
        mk("k1", "acct-1", "USD", 400),
        mk("k1", "acct-1", "USD", 400),
        mk("k2", "acct-1", "USD", 600),
    ])
    .expect("reconcile should succeed");
    assert_eq!(report.applied_count, 2);
    assert_eq!(report.deduplicated_count, 1);
    assert_eq!(report.balances["acct-1"].balance_minor, 1000);
}
`,
    },
    hiddenTestFiles: {
      'tests/hidden_tests.rs': `use ext_rust_ledger::ledger::{Entry, Ledger, LedgerError};
use ext_rust_ledger::reconcile::reconcile_balances;

fn mk(key: &str, account: &str, currency: &str, amount_minor: i64) -> Entry {
    Entry {
        idempotency_key: key.to_string(),
        account: account.to_string(),
        currency: currency.to_string(),
        amount_minor,
    }
}

#[test]
fn rejects_idempotency_conflict_and_blank_fields() {
    let mut ledger = Ledger::new();
    assert_eq!(ledger.apply_entry(mk("k1", "a", "USD", 100)), Ok(true));
    let conflict = ledger.apply_entry(mk("k1", "a", "USD", 200)).unwrap_err();
    assert_eq!(
        conflict,
        LedgerError::IdempotencyConflict {
            key: "k1".to_string()
        }
    );
    assert_eq!(
        ledger.apply_entry(mk("  ", "a", "USD", 10)),
        Err(LedgerError::InvalidIdempotencyKey)
    );
    assert_eq!(
        ledger.apply_entry(mk("k2", "a", "", 10)),
        Err(LedgerError::InvalidCurrency)
    );
}

#[test]
fn reconcile_rejects_cross_currency_and_conflicting_replay() {
    let mismatch = reconcile_balances(&[
        mk("k1", "a", "USD", 100),
        mk("k2", "a", "JPY", 100),
    ]);
    assert!(matches!(mismatch, Err(LedgerError::CurrencyMismatch { .. })));

    let conflict = reconcile_balances(&[
        mk("k1", "a", "USD", 100),
        mk("k1", "b", "USD", 100),
    ]);
    assert!(matches!(conflict, Err(LedgerError::IdempotencyConflict { .. })));
}
`,
    },
  },

  // 3. t02
  {
    taskId: 't02',
    split: 'tuning',
    language: 'typescript',
    repoId: 'ext-ts-scheduler',
    difficulty: 'easy',
    summary:
      'Fix computeBackoffMs to guard attempt>=0, prevent exponent overflow, clamp jitterRatio/seed to [0,1], and clamp final delay to [0, maxMs].',
    ownedFiles: ['src/backoff.ts'],
    prompt:
      'Fix `computeBackoffMs` in `src/backoff.ts` so it validates `attempt >= 0` (and finite non-negative `baseMs`/`maxMs`), avoids `2 ** attempt` overflow to `Infinity`/`NaN`, clamps `jitterRatio` and `seed` to `[0, 1]`, and clamps the jittered result to `[0, maxMs]`. Verify with `node --test tests/public.test.ts`.',
    buggyFiles: {
      'src/backoff.ts': `export interface BackoffOptions {
  baseMs: number;
  maxMs: number;
  attempt: number;
  jitterRatio?: number;
  seed?: number;
}

export function computeBackoffMs(options: BackoffOptions): number {
  const { baseMs, maxMs, attempt } = options;
  if (!Number.isFinite(baseMs) || baseMs < 0) {
    throw new RangeError('baseMs must be a finite non-negative number');
  }
  if (!Number.isFinite(maxMs) || maxMs < 0) {
    throw new RangeError('maxMs must be a finite non-negative number');
  }
  const jitterRatio = options.jitterRatio ?? 0;
  const seed = options.seed ?? 0.5;
  const rawExp = baseMs * (2 ** attempt);
  const capped = Math.min(rawExp, maxMs);
  const factor = 1 + jitterRatio * (2 * seed - 1);
  return Math.round(capped * factor);
}
`,
    },
    referenceFix: {
      'src/backoff.ts': TS_BACKOFF_REF,
    },
    publicTestFiles: {
      'tests/public.test.ts': `import { describe, it } from 'node:test';
import assert from 'node:assert/strict';
import { computeBackoffMs } from '../src/backoff.ts';

describe('computeBackoffMs public', () => {
  it('rejects negative attempt', () => {
    assert.throws(
      () => computeBackoffMs({ baseMs: 100, maxMs: 1000, attempt: -1 }),
      RangeError,
    );
  });

  it('clamps jittered delay to maxMs and handles huge attempts without overflow', () => {
    assert.equal(
      computeBackoffMs({ baseMs: 100, maxMs: 1000, attempt: 10, jitterRatio: 0.5, seed: 1 }),
      1000,
    );
    assert.equal(
      computeBackoffMs({ baseMs: 100, maxMs: 5000, attempt: 5000, jitterRatio: 0, seed: 0.5 }),
      5000,
    );
  });
});
`,
    },
    hiddenTestFiles: {
      'tests/hidden.test.ts': `import { describe, it } from 'node:test';
import assert from 'node:assert/strict';
import { computeBackoffMs } from '../src/backoff.ts';

describe('computeBackoffMs hidden', () => {
  it('clamps out-of-range jitterRatio and seed to [0, 1]', () => {
    const low = computeBackoffMs({
      baseMs: 200,
      maxMs: 1000,
      attempt: 0,
      jitterRatio: 5,
      seed: -3,
    });
    assert.equal(low, 0);

    const high = computeBackoffMs({
      baseMs: 200,
      maxMs: 1000,
      attempt: 0,
      jitterRatio: 5,
      seed: 9,
    });
    assert.equal(high, 400);

    const negJitter = computeBackoffMs({
      baseMs: 200,
      maxMs: 1000,
      attempt: 1,
      jitterRatio: -0.5,
      seed: 0,
    });
    assert.equal(negJitter, 400);
  });

  it('handles zero baseMs or maxMs cleanly', () => {
    assert.equal(computeBackoffMs({ baseMs: 0, maxMs: 1000, attempt: 3 }), 0);
    assert.equal(computeBackoffMs({ baseMs: 100, maxMs: 0, attempt: 3 }), 0);
  });
});
`,
    },
  },

  // 4. h03
  {
    taskId: 'h03',
    split: 'heldout',
    language: 'typescript',
    repoId: 'ext-ts-scheduler',
    difficulty: 'medium',
    summary:
      'Fix AgingPriorityQueue linear aging, tie-break (enqueuedAtTick then lex id), dependency gating, and queue.markCompleted in JobScheduler.completeJob.',
    ownedFiles: ['src/queue.ts', 'src/scheduler.ts'],
    prompt:
      'Fix `AgingPriorityQueue` in `src/queue.ts` (linear aging `basePriority + max(0, currentTick - enqueuedAtTick) * agingRate`, tie-break by earlier `enqueuedAtTick` then lexicographical `id`, dependency gating on `dependsOn`) and update `JobScheduler.completeJob` in `src/scheduler.ts` to call `this.queue.markCompleted(jobId)` upon successful lease completion. Verify with `node --test tests/public.test.ts`.',
    buggyFiles: {
      'src/queue.ts': `export interface ScheduledJob {
  id: string;
  basePriority: number;
  enqueuedAtTick: number;
  dependsOn?: string[];
}

export class AgingPriorityQueue {
  private readonly jobs: Map<string, ScheduledJob>;
  private readonly completed: Set<string>;
  private readonly agingRate: number;

  constructor(agingRate = 1) {
    this.jobs = new Map();
    this.completed = new Set();
    this.agingRate = agingRate;
  }

  enqueue(job: ScheduledJob): void {
    this.jobs.set(job.id, { ...job });
  }

  effectivePriority(job: ScheduledJob, _currentTick: number): number {
    return job.basePriority;
  }

  isReady(_job: ScheduledJob): boolean {
    return true;
  }

  markCompleted(jobId: string): void {
    this.completed.add(jobId);
  }

  isCompleted(jobId: string): boolean {
    return this.completed.has(jobId);
  }

  dequeueReady(currentTick: number): ScheduledJob | null {
    let best: ScheduledJob | null = null;
    let bestPriority = -Infinity;
    for (const job of this.jobs.values()) {
      const prio = this.effectivePriority(job, currentTick);
      if (best === null || prio >= bestPriority) {
        best = job;
        bestPriority = prio;
      }
    }
    if (best !== null) {
      this.jobs.delete(best.id);
    }
    return best;
  }

  size(): number {
    return this.jobs.size;
  }
}
`,
      'src/scheduler.ts': TS_SCHEDULER_REF.replace(
        '    this.queue.markCompleted(jobId);\n',
        '',
      ),
    },
    referenceFix: {
      'src/queue.ts': TS_QUEUE_REF,
      'src/scheduler.ts': TS_SCHEDULER_REF,
    },
    publicTestFiles: {
      'tests/public.test.ts': `import { describe, it } from 'node:test';
import assert from 'node:assert/strict';
import { AgingPriorityQueue } from '../src/queue.ts';
import { LeaseManager } from '../src/lease.ts';
import { CircuitBreaker } from '../src/breaker.ts';
import { JobScheduler } from '../src/scheduler.ts';

describe('AgingPriorityQueue & JobScheduler dependency gating public', () => {
  it('applies linear aging and breaks ties by enqueuedAtTick then lex id', () => {
    const q = new AgingPriorityQueue(2);
    q.enqueue({ id: 'job-b', basePriority: 10, enqueuedAtTick: 5 });
    q.enqueue({ id: 'job-a', basePriority: 2, enqueuedAtTick: 0 });
    // At tick 5: job-a => 2 + 5*2 = 12, job-b => 10 + 0 = 10
    assert.equal(q.dequeueReady(5)?.id, 'job-a');
    assert.equal(q.dequeueReady(5)?.id, 'job-b');
  });

  it('unlocks dependent job after scheduler completes upstream job', () => {
    const q = new AgingPriorityQueue(1);
    const leases = new LeaseManager();
    const breaker = new CircuitBreaker({
      windowSize: 4,
      failureThreshold: 0.5,
      cooldownMs: 1000,
      maxHalfOpenProbes: 1,
    });
    const scheduler = new JobScheduler(q, leases, breaker);

    scheduler.submit({ id: 'child', basePriority: 100, enqueuedAtTick: 0, dependsOn: ['parent'] });
    scheduler.submit({ id: 'parent', basePriority: 1, enqueuedAtTick: 0 });

    const first = scheduler.dispatchNext('w1', 0, 100, 500);
    assert.equal(first?.jobId, 'parent');
    assert.equal(scheduler.dispatchNext('w2', 0, 100, 500), null);

    assert.equal(scheduler.completeJob('parent', first!.token, 200), true);
    const second = scheduler.dispatchNext('w2', 1, 200, 500);
    assert.equal(second?.jobId, 'child');
  });
});
`,
    },
    hiddenTestFiles: {
      'tests/hidden.test.ts': `import { describe, it } from 'node:test';
import assert from 'node:assert/strict';
import { AgingPriorityQueue } from '../src/queue.ts';

describe('AgingPriorityQueue hidden', () => {
  it('breaks equal effective priority by enqueuedAtTick then lexicographic id', () => {
    const q = new AgingPriorityQueue(1);
    q.enqueue({ id: 'c', basePriority: 5, enqueuedAtTick: 2 });
    q.enqueue({ id: 'b', basePriority: 3, enqueuedAtTick: 0 });
    q.enqueue({ id: 'a', basePriority: 3, enqueuedAtTick: 0 });
    // At tick 2: a => 5 (tick 0), b => 5 (tick 0), c => 5 (tick 2)
    assert.equal(q.dequeueReady(2)?.id, 'a');
    assert.equal(q.dequeueReady(2)?.id, 'b');
    assert.equal(q.dequeueReady(2)?.id, 'c');
  });

  it('waits until all multiple dependencies are completed', () => {
    const q = new AgingPriorityQueue(1);
    q.enqueue({ id: 'join', basePriority: 50, enqueuedAtTick: 0, dependsOn: ['d1', 'd2'] });
    assert.equal(q.dequeueReady(10), null);
    q.markCompleted('d1');
    assert.equal(q.dequeueReady(10), null);
    q.markCompleted('d2');
    assert.equal(q.dequeueReady(10)?.id, 'join');
  });
});
`,
    },
  },

  // 5. h04
  {
    taskId: 'h04',
    split: 'heldout',
    language: 'typescript',
    repoId: 'ext-ts-scheduler',
    difficulty: 'hard',
    summary:
      'Fix LeaseManager strictly monotonic fencing tokens, block reacquiring completed jobs, reject stale/expired complete, idempotent cancel, and only record breaker failure in cancelJob when cancel returns true.',
    ownedFiles: ['src/lease.ts', 'src/scheduler.ts'],
    prompt:
      'Fix `LeaseManager` in `src/lease.ts` (globally strictly monotonic fencing tokens, disallow reacquiring completed jobs, reject stale or expired `complete`, idempotent `cancel` returning `true` only when cancelling an active matching token) and fix `JobScheduler.cancelJob` in `src/scheduler.ts` so it only records a breaker failure when `leases.cancel` returns `true`. Verify with `node --test tests/public.test.ts`.',
    buggyFiles: {
      'src/lease.ts': `export interface LeaseRecord {
  jobId: string;
  workerId: string;
  token: number;
  expiresAtMs: number;
}

export class LeaseManager {
  private readonly active: Map<string, LeaseRecord>;
  private readonly completed: Set<string>;

  constructor() {
    this.active = new Map();
    this.completed = new Set();
  }

  acquire(jobId: string, workerId: string, nowMs: number, ttlMs: number): LeaseRecord | null {
    const existing = this.active.get(jobId);
    if (existing && existing.expiresAtMs > nowMs) {
      return null;
    }
    const record: LeaseRecord = {
      jobId,
      workerId,
      token: 1,
      expiresAtMs: nowMs + ttlMs,
    };
    this.active.set(jobId, record);
    return { ...record };
  }

  complete(jobId: string, _token: number, _nowMs: number): boolean {
    if (!this.active.has(jobId)) {
      return false;
    }
    this.active.delete(jobId);
    this.completed.add(jobId);
    return true;
  }

  cancel(jobId: string, _token: number): boolean {
    this.active.delete(jobId);
    return true;
  }

  isCompleted(jobId: string): boolean {
    return this.completed.has(jobId);
  }

  getActiveLease(jobId: string, nowMs: number): LeaseRecord | null {
    const existing = this.active.get(jobId);
    if (!existing || existing.expiresAtMs <= nowMs) {
      return null;
    }
    return { ...existing };
  }
}
`,
      'src/scheduler.ts': TS_SCHEDULER_REF.replace(
        `  cancelJob(jobId: string, token: number, nowMs: number): boolean {
    const cancelled = this.leases.cancel(jobId, token);
    if (cancelled) {
      this.breaker.recordFailure(nowMs);
    }
    return cancelled;
  }`,
        `  cancelJob(jobId: string, token: number, nowMs: number): boolean {
    const cancelled = this.leases.cancel(jobId, token);
    this.breaker.recordFailure(nowMs);
    return cancelled;
  }`,
      ),
    },
    referenceFix: {
      'src/lease.ts': TS_LEASE_REF,
      'src/scheduler.ts': TS_SCHEDULER_REF,
    },
    publicTestFiles: {
      'tests/public.test.ts': `import { describe, it } from 'node:test';
import assert from 'node:assert/strict';
import { AgingPriorityQueue } from '../src/queue.ts';
import { LeaseManager } from '../src/lease.ts';
import { CircuitBreaker } from '../src/breaker.ts';
import { JobScheduler } from '../src/scheduler.ts';

describe('LeaseManager & cancelJob public', () => {
  it('issues strictly monotonic tokens and rejects stale or expired complete', () => {
    const lm = new LeaseManager();
    const l1 = lm.acquire('j1', 'w1', 0, 100);
    assert.ok(l1);
    const l2 = lm.acquire('j1', 'w2', 100, 100);
    assert.ok(l2);
    assert.ok(l2.token > l1.token);

    assert.equal(lm.complete('j1', l1.token, 150), false);
    assert.equal(lm.complete('j1', l2.token, 200), false);
    assert.equal(lm.isCompleted('j1'), false);
  });

  it('does not trip breaker on duplicate or mismatched cancelJob calls', () => {
    const q = new AgingPriorityQueue(1);
    const lm = new LeaseManager();
    const breaker = new CircuitBreaker({
      windowSize: 2,
      failureThreshold: 1,
      cooldownMs: 1000,
      maxHalfOpenProbes: 1,
    });
    const scheduler = new JobScheduler(q, lm, breaker);
    scheduler.submit({ id: 'j1', basePriority: 1, enqueuedAtTick: 0 });
    const lease = scheduler.dispatchNext('w1', 0, 10, 100);
    assert.ok(lease);

    assert.equal(scheduler.cancelJob('j1', lease.token + 99, 20), false);
    assert.equal(scheduler.cancelJob('j1', lease.token, 20), true);
    assert.equal(scheduler.cancelJob('j1', lease.token, 20), false);
    assert.equal(breaker.getState(20), 'closed');
  });
});
`,
    },
    hiddenTestFiles: {
      'tests/hidden.test.ts': `import { describe, it } from 'node:test';
import assert from 'node:assert/strict';
import { LeaseManager } from '../src/lease.ts';

describe('LeaseManager hidden', () => {
  it('disallows reacquiring completed jobs and maintains cross-job monotonicity', () => {
    const lm = new LeaseManager();
    const a = lm.acquire('a', 'w1', 0, 50);
    const b = lm.acquire('b', 'w2', 10, 50);
    assert.ok(a && b);
    assert.ok(b.token > a.token);

    assert.equal(lm.complete('a', a.token, 49), true);
    assert.equal(lm.acquire('a', 'w3', 100, 50), null);
    assert.equal(lm.cancel('a', a.token), false);
    assert.equal(lm.isCompleted('a'), true);
  });
});
`,
    },
  },

  // 6. h05
  {
    taskId: 'h05',
    split: 'heldout',
    language: 'typescript',
    repoId: 'ext-ts-scheduler',
    difficulty: 'hard',
    summary:
      'Fix CircuitBreaker bounded sliding window, maxHalfOpenProbes limit, window reset on closed/open transitions, immediate reopen on half-open failure, and scheduler breaker gating.',
    ownedFiles: ['src/breaker.ts', 'src/scheduler.ts'],
    prompt:
      'Fix `CircuitBreaker` in `src/breaker.ts` (bounded sliding window of `windowSize`, enforce `maxHalfOpenProbes` in `half-open`, reset sliding window on transitions to `closed` or `open`, immediately reopen on half-open failure) and ensure `JobScheduler` in `src/scheduler.ts` gates `dispatchNext` with `breaker.allowRequest` and records success on `completeJob`. Verify with `node --test tests/public.test.ts`.',
    buggyFiles: {
      'src/breaker.ts': `export type BreakerState = 'closed' | 'open' | 'half-open';

export interface BreakerOptions {
  windowSize: number;
  failureThreshold: number;
  cooldownMs: number;
  maxHalfOpenProbes: number;
}

export class CircuitBreaker {
  private readonly windowSize: number;
  private readonly failureThreshold: number;
  private readonly cooldownMs: number;
  private readonly maxHalfOpenProbes: number;

  private state: BreakerState;
  private outcomes: boolean[];
  private openedAtMs: number | null;

  constructor(options: BreakerOptions) {
    this.windowSize = options.windowSize;
    this.failureThreshold = options.failureThreshold;
    this.cooldownMs = options.cooldownMs;
    this.maxHalfOpenProbes = options.maxHalfOpenProbes;
    this.state = 'closed';
    this.outcomes = [];
    this.openedAtMs = null;
  }

  getState(nowMs: number): BreakerState {
    if (
      this.state === 'open' &&
      this.openedAtMs !== null &&
      nowMs - this.openedAtMs >= this.cooldownMs
    ) {
      this.state = 'half-open';
    }
    return this.state;
  }

  allowRequest(nowMs: number): boolean {
    const current = this.getState(nowMs);
    return current !== 'open';
  }

  recordSuccess(nowMs: number): void {
    const current = this.getState(nowMs);
    this.outcomes.push(true);
    if (current === 'half-open') {
      this.state = 'closed';
      this.openedAtMs = null;
    }
  }

  recordFailure(nowMs: number): void {
    const current = this.getState(nowMs);
    this.outcomes.push(false);
    if (current === 'closed' && this.outcomes.length >= this.windowSize) {
      const failures = this.outcomes.filter((ok) => !ok).length;
      if (failures / this.outcomes.length >= this.failureThreshold) {
        this.state = 'open';
        this.openedAtMs = nowMs;
      }
    }
  }
}
`,
      'src/scheduler.ts': TS_SCHEDULER_REF.replace(
        `    if (!this.breaker.allowRequest(nowMs)) {
      return null;
    }
`,
        '',
      ).replace('    this.breaker.recordSuccess(nowMs);\n', ''),
    },
    referenceFix: {
      'src/breaker.ts': TS_BREAKER_REF,
      'src/scheduler.ts': TS_SCHEDULER_REF,
    },
    publicTestFiles: {
      'tests/public.test.ts': `import { describe, it } from 'node:test';
import assert from 'node:assert/strict';
import { AgingPriorityQueue } from '../src/queue.ts';
import { LeaseManager } from '../src/lease.ts';
import { CircuitBreaker } from '../src/breaker.ts';
import { JobScheduler } from '../src/scheduler.ts';

describe('CircuitBreaker & JobScheduler integration public', () => {
  it('enforces maxHalfOpenProbes and reopens immediately on half-open failure', () => {
    const cb = new CircuitBreaker({
      windowSize: 2,
      failureThreshold: 0.5,
      cooldownMs: 100,
      maxHalfOpenProbes: 1,
    });
    cb.recordSuccess(0);
    cb.recordFailure(1);
    assert.equal(cb.getState(1), 'open');
    assert.equal(cb.allowRequest(50), false);

    assert.equal(cb.allowRequest(101), true);
    assert.equal(cb.allowRequest(102), false);

    cb.recordFailure(105);
    assert.equal(cb.getState(105), 'open');
    assert.equal(cb.allowRequest(150), false);
  });

  it('blocks dispatchNext while breaker is open and closes after half-open success', () => {
    const q = new AgingPriorityQueue(1);
    const lm = new LeaseManager();
    const cb = new CircuitBreaker({
      windowSize: 2,
      failureThreshold: 1,
      cooldownMs: 100,
      maxHalfOpenProbes: 1,
    });
    const scheduler = new JobScheduler(q, lm, cb);
    cb.recordFailure(0);
    cb.recordFailure(1);

    scheduler.submit({ id: 'j1', basePriority: 1, enqueuedAtTick: 0 });
    assert.equal(scheduler.dispatchNext('w1', 0, 50, 100), null);

    const lease = scheduler.dispatchNext('w1', 0, 101, 100);
    assert.ok(lease);
    assert.equal(scheduler.completeJob('j1', lease.token, 110), true);
    assert.equal(cb.getState(110), 'closed');
  });
});
`,
    },
    hiddenTestFiles: {
      'tests/hidden.test.ts': `import { describe, it } from 'node:test';
import assert from 'node:assert/strict';
import { CircuitBreaker } from '../src/breaker.ts';

describe('CircuitBreaker hidden', () => {
  it('bounds the sliding window and resets outcomes on close', () => {
    const cb = new CircuitBreaker({
      windowSize: 3,
      failureThreshold: 0.66,
      cooldownMs: 50,
      maxHalfOpenProbes: 2,
    });
    // 3 successes followed by 2 failures => last 3 are [S, F, F] => 2/3 >= 0.66 => open
    cb.recordSuccess(0);
    cb.recordSuccess(1);
    cb.recordSuccess(2);
    cb.recordFailure(3);
    cb.recordFailure(4);
    assert.equal(cb.getState(4), 'open');

    // Half-open requires 2 successes to close
    assert.equal(cb.allowRequest(60), true);
    assert.equal(cb.allowRequest(61), true);
    assert.equal(cb.allowRequest(62), false);
    cb.recordSuccess(63);
    assert.equal(cb.getState(63), 'half-open');
    cb.recordSuccess(64);
    assert.equal(cb.getState(64), 'closed');

    // After closing, window is reset: a single failure must not immediately reopen
    cb.recordFailure(65);
    assert.equal(cb.getState(65), 'closed');
  });
});
`,
    },
  },

  // 7. t03
  {
    taskId: 't03',
    split: 'tuning',
    language: 'python',
    repoId: 'ext-py-pipeline',
    difficulty: 'medium',
    summary:
      'Fix strict schema coercion and malformed-row quarantine in parser.py and null-safe weighted mean in transform.py.',
    ownedFiles: ['pipeline/parser.py', 'pipeline/transform.py'],
    prompt:
      'Fix `parse_rows` in `pipeline/parser.py` to strictly coerce numeric strings and quarantine malformed rows (non-dict, empty/non-str group, bool/None/non-finite value, bool/None/negative weight), and fix `weighted_mean_by_group` in `pipeline/transform.py` to be null-safe and return `None` when a group has total weight 0. Verify with `python -I -B -X utf8 -m unittest tests/test_public.py`.',
    buggyFiles: {
      'pipeline/parser.py': `from __future__ import annotations

from typing import Any


def parse_rows(
    raw_rows: list[Any],
) -> tuple[list[dict[str, Any]], list[tuple[int, Any, str]]]:
    valid: list[dict[str, Any]] = []
    quarantined: list[tuple[int, Any, str]] = []
    for idx, row in enumerate(raw_rows):
        try:
            group = str(row["group"])
            value = float(row["value"])
            weight = float(row.get("weight", 1.0))
            valid.append({"group": group, "value": value, "weight": weight})
        except Exception as exc:
            quarantined.append((idx, row, str(exc)))
    return valid, quarantined
`,
      'pipeline/transform.py': `from __future__ import annotations

from typing import Any

from pipeline.parser import parse_rows


def weighted_mean_by_group(rows: list[dict[str, Any]]) -> dict[str, float | None]:
    sums: dict[str, float] = {}
    weights: dict[str, float] = {}
    for row in rows:
        g = row["group"]
        sums[g] = sums.get(g, 0.0) + row["value"] * row.get("weight", 1.0)
        weights[g] = weights.get(g, 0.0) + row.get("weight", 1.0)
    return {g: sums[g] / weights[g] for g in sorted(sums)}


def aggregate_raw(
    raw_rows: list[Any],
) -> tuple[dict[str, float | None], list[tuple[int, Any, str]]]:
    valid, quarantined = parse_rows(raw_rows)
    return weighted_mean_by_group(valid), quarantined
`,
    },
    referenceFix: {
      'pipeline/parser.py': PY_PARSER_REF,
      'pipeline/transform.py': PY_TRANSFORM_REF,
    },
    publicTestFiles: {
      'tests/test_public.py': `import unittest

from pipeline.parser import parse_rows
from pipeline.transform import aggregate_raw, weighted_mean_by_group


class TestParserAndTransformPublic(unittest.TestCase):
    def test_quarantines_malformed_rows(self) -> None:
        rows = [
            {"group": "a", "value": "10.5", "weight": 2},
            {"group": "a", "value": True, "weight": 1},
            {"group": "   ", "value": 5, "weight": 1},
            {"group": "b", "value": 4, "weight": -1},
            "not-a-dict",
        ]
        valid, quarantined = parse_rows(rows)
        self.assertEqual(len(valid), 1)
        self.assertEqual(valid[0], {"group": "a", "value": 10.5, "weight": 2.0})
        self.assertEqual([item[0] for item in quarantined], [1, 2, 3, 4])

    def test_zero_weight_returns_none(self) -> None:
        means = weighted_mean_by_group([{"group": "z", "value": 42.0, "weight": 0.0}])
        self.assertEqual(means, {"z": None})

        agg, quarantined = aggregate_raw(
            [
                {"group": "x", "value": "10", "weight": "1"},
                {"group": "x", "value": 20, "weight": 3},
                {"group": "y", "value": 5, "weight": 0},
            ]
        )
        self.assertEqual(quarantined, [])
        self.assertAlmostEqual(agg["x"], 17.5)
        self.assertIsNone(agg["y"])


if __name__ == "__main__":
    unittest.main()
`,
    },
    hiddenTestFiles: {
      'tests/test_hidden.py': `import unittest

from pipeline.parser import parse_rows
from pipeline.transform import weighted_mean_by_group


class TestParserAndTransformHidden(unittest.TestCase):
    def test_rejects_bool_none_nan_inf_and_non_str_group(self) -> None:
        rows = [
            {"group": 123, "value": 1, "weight": 1},
            {"group": "g", "value": None, "weight": 1},
            {"group": "g", "value": float("nan"), "weight": 1},
            {"group": "g", "value": "inf", "weight": 1},
            {"group": "g", "value": 5, "weight": False},
            {"group": "g", "value": 5, "weight": None},
            {"group": " g ", "value": "6.0"},
        ]
        valid, quarantined = parse_rows(rows)
        self.assertEqual(valid, [{"group": "g", "value": 6.0, "weight": 1.0}])
        self.assertEqual(len(quarantined), 6)

    def test_transform_skips_null_values_safely(self) -> None:
        means = weighted_mean_by_group(
            [
                {"group": "a", "value": None, "weight": 2.0},
                {"group": "a", "value": 10.0, "weight": 2.0},
                {"group": "b", "value": None, "weight": 1.0},
            ]
        )
        self.assertAlmostEqual(means["a"], 10.0)
        self.assertIsNone(means["b"])


if __name__ == "__main__":
    unittest.main()
`,
    },
  },

  // 8. h06
  {
    taskId: 'h06',
    split: 'heldout',
    language: 'python',
    repoId: 'ext-py-pipeline',
    difficulty: 'easy',
    summary:
      'Fix tumbling_window_bounds and in_window for half-open [start, end), bool/non-positive window_seconds ValueError, and UTC normalization of Z and naive ISO strings.',
    ownedFiles: ['pipeline/window.py'],
    prompt:
      'Fix `parse_utc_timestamp`, `tumbling_window_bounds`, and `in_window` in `pipeline/window.py` to enforce half-open `[start, end)` semantics, reject `bool` or non-positive `window_seconds` with `ValueError`, and normalize trailing `Z`/`z` and naive ISO strings as UTC. Verify with `python -I -B -X utf8 -m unittest tests/test_public.py`.',
    buggyFiles: {
      'pipeline/window.py': `from __future__ import annotations

from datetime import datetime, timedelta, timezone


def parse_utc_timestamp(ts: str | datetime) -> datetime:
    if isinstance(ts, datetime):
        return ts
    return datetime.fromisoformat(ts)


def tumbling_window_bounds(
    ts: str | datetime,
    window_seconds: int,
) -> tuple[datetime, datetime]:
    dt = parse_utc_timestamp(ts)
    epoch_sec = int(dt.timestamp())
    bucket = ((epoch_sec - 1) // window_seconds) * window_seconds
    start = datetime.fromtimestamp(bucket, tz=timezone.utc)
    return start, start + timedelta(seconds=window_seconds)


def in_window(ts: str | datetime, start: datetime, end: datetime) -> bool:
    dt = parse_utc_timestamp(ts)
    return start <= dt <= end
`,
    },
    referenceFix: {
      'pipeline/window.py': PY_WINDOW_REF,
    },
    publicTestFiles: {
      'tests/test_public.py': `import unittest
from datetime import datetime, timezone

from pipeline.window import in_window, parse_utc_timestamp, tumbling_window_bounds


class TestWindowPublic(unittest.TestCase):
    def test_half_open_boundaries_and_utc_normalization(self) -> None:
        start, end = tumbling_window_bounds("2026-01-01T00:01:00Z", 60)
        self.assertEqual(start, datetime(2026, 1, 1, 0, 1, 0, tzinfo=timezone.utc))
        self.assertEqual(end, datetime(2026, 1, 1, 0, 2, 0, tzinfo=timezone.utc))
        self.assertTrue(in_window("2026-01-01T00:01:00", start, end))
        self.assertFalse(in_window("2026-01-01T00:02:00Z", start, end))

    def test_rejects_bool_and_non_positive_window(self) -> None:
        with self.assertRaises(ValueError):
            tumbling_window_bounds("2026-01-01T00:00:00Z", True)  # type: ignore[arg-type]
        with self.assertRaises(ValueError):
            tumbling_window_bounds("2026-01-01T00:00:00Z", 0)
        with self.assertRaises(ValueError):
            tumbling_window_bounds("2026-01-01T00:00:00Z", -30)
        self.assertEqual(
            parse_utc_timestamp("2026-01-01T00:00:00"),
            datetime(2026, 1, 1, 0, 0, 0, tzinfo=timezone.utc),
        )


if __name__ == "__main__":
    unittest.main()
`,
    },
    hiddenTestFiles: {
      'tests/test_hidden.py': `import unittest
from datetime import datetime, timezone

from pipeline.window import in_window, tumbling_window_bounds


class TestWindowHidden(unittest.TestCase):
    def test_timezone_offset_and_microseconds(self) -> None:
        # 2026-01-01T02:00:59.999999+02:00 == 2026-01-01T00:00:59.999999Z
        start, end = tumbling_window_bounds("2026-01-01T02:00:59.999999+02:00", 60)
        self.assertEqual(start, datetime(2026, 1, 1, 0, 0, 0, tzinfo=timezone.utc))
        self.assertEqual(end, datetime(2026, 1, 1, 0, 1, 0, tzinfo=timezone.utc))
        self.assertTrue(in_window("2026-01-01T02:00:59.999999+02:00", start, end))
        self.assertFalse(in_window("2026-01-01T02:01:00+02:00", start, end))

    def test_rejects_false_and_float_window(self) -> None:
        with self.assertRaises(ValueError):
            tumbling_window_bounds("2026-01-01T00:00:00Z", False)  # type: ignore[arg-type]
        with self.assertRaises(ValueError):
            tumbling_window_bounds("2026-01-01T00:00:00Z", 1.5)  # type: ignore[arg-type]


if __name__ == "__main__":
    unittest.main()
`,
    },
  },

  // 9. h07
  {
    taskId: 'h07',
    split: 'heldout',
    language: 'python',
    repoId: 'ext-py-pipeline',
    difficulty: 'medium',
    summary:
      'Fix topo_sort (KeyError on unknown dep, deterministic lexicographic order, CycleError(cycle) with closed path) and run_dag (skip downstream when any upstream status != "ok").',
    ownedFiles: ['pipeline/dag.py', 'pipeline/runner.py'],
    prompt:
      'Fix `topo_sort` in `pipeline/dag.py` to raise `KeyError` on unknown dependencies, produce deterministic lexicographic topological order, and raise `CycleError(cycle)` with a closed path (`cycle[0] == cycle[-1]`), and fix `run_dag` in `pipeline/runner.py` to mark downstream tasks `"skipped"` (without invoking their handler) whenever any upstream dependency has `status != "ok"`. Verify with `python -I -B -X utf8 -m unittest tests/test_public.py`.',
    buggyFiles: {
      'pipeline/dag.py': `from __future__ import annotations


class CycleError(ValueError):
    def __init__(self, cycle: list[str]) -> None:
        self.cycle = list(cycle)
        super().__init__(f"Cycle detected: {' -> '.join(self.cycle)}")


def topo_sort(graph: dict[str, list[str]]) -> list[str]:
    visited: set[str] = set()
    order: list[str] = []

    def visit(node: str) -> None:
        if node in visited:
            return
        visited.add(node)
        for dep in graph.get(node, []):
            visit(dep)
        order.append(node)

    for node in graph:
        visit(node)
    return order
`,
      'pipeline/runner.py': PY_RUNNER_REF.replace(
        `        deps = graph[node]
        if any(results[dep].status != "ok" for dep in deps):
            results[node] = TaskResult(status="skipped", attempts=0)
            continue
`,
        '',
      ),
    },
    referenceFix: {
      'pipeline/dag.py': PY_DAG_REF,
      'pipeline/runner.py': PY_RUNNER_REF,
    },
    publicTestFiles: {
      'tests/test_public.py': `import unittest

from pipeline.dag import CycleError, topo_sort
from pipeline.runner import run_dag


class TestDagAndRunnerPublic(unittest.TestCase):
    def test_lexicographic_order_and_unknown_dep(self) -> None:
        order = topo_sort({"c": ["a"], "b": [], "a": []})
        self.assertEqual(order, ["a", "b", "c"])
        with self.assertRaises(KeyError):
            topo_sort({"a": ["missing"]})

    def test_cycle_error_has_closed_path(self) -> None:
        with self.assertRaises(CycleError) as ctx:
            topo_sort({"a": ["b"], "b": ["c"], "c": ["a"]})
        cycle = ctx.exception.cycle
        self.assertGreaterEqual(len(cycle), 2)
        self.assertEqual(cycle[0], cycle[-1])

    def test_skips_downstream_when_upstream_fails(self) -> None:
        called: list[str] = []

        def fail(_st: dict) -> None:
            called.append("a")
            raise RuntimeError("boom")

        def ok(name: str):
            def _fn(_st: dict) -> str:
                called.append(name)
                return name
            return _fn

        res = run_dag(
            {"a": [], "b": ["a"], "c": ["b"]},
            {"a": fail, "b": ok("b"), "c": ok("c")},
        )
        self.assertEqual(res["a"].status, "failed")
        self.assertEqual(res["b"].status, "skipped")
        self.assertEqual(res["c"].status, "skipped")
        self.assertEqual(called, ["a"])


if __name__ == "__main__":
    unittest.main()
`,
    },
    hiddenTestFiles: {
      'tests/test_hidden.py': `import unittest

from pipeline.dag import CycleError, topo_sort
from pipeline.runner import run_dag


class TestDagAndRunnerHidden(unittest.TestCase):
    def test_self_cycle_and_duplicate_edges(self) -> None:
        with self.assertRaises(CycleError) as ctx:
            topo_sort({"x": ["x"]})
        self.assertEqual(ctx.exception.cycle, ["x", "x"])

        order = topo_sort({"z": ["m", "m"], "m": ["a", "a"], "a": []})
        self.assertEqual(order, ["a", "m", "z"])

    def test_independent_branch_still_runs_when_sibling_fails(self) -> None:
        res = run_dag(
            {"a": [], "b": [], "c": ["a"], "d": ["b"]},
            {
                "a": lambda _s: (_ for _ in ()).throw(RuntimeError("bad")),
                "b": lambda _s: "b-ok",
                "c": lambda _s: "c-ok",
                "d": lambda _s: "d-ok",
            },
        )
        self.assertEqual(res["a"].status, "failed")
        self.assertEqual(res["c"].status, "skipped")
        self.assertEqual(res["b"].status, "ok")
        self.assertEqual(res["d"].status, "ok")


if __name__ == "__main__":
    unittest.main()
`,
    },
  },

  // 10. h08
  {
    taskId: 'h08',
    split: 'heldout',
    language: 'python',
    repoId: 'ext-py-pipeline',
    difficulty: 'hard',
    summary:
      'Fix CheckpointStore deep-copy begin/commit/rollback and idempotent apply/is_applied, and exact max_retries ceiling (max_retries + 1 attempts) in runner.py.',
    ownedFiles: ['pipeline/checkpoint.py', 'pipeline/runner.py'],
    prompt:
      'Fix `CheckpointStore` in `pipeline/checkpoint.py` so `begin`/`commit`/`rollback` use deep-copy snapshots (preventing nested mutation leaks on rollback) and `apply`/`is_applied` are idempotent, and fix `run_dag` in `pipeline/runner.py` so each task is attempted at most `max_retries + 1` times with rollback on failure. Verify with `python -I -B -X utf8 -m unittest tests/test_public.py`.',
    buggyFiles: {
      'pipeline/checkpoint.py': `from __future__ import annotations

from typing import Any, Callable


class CheckpointStore:
    def __init__(self, initial: dict[str, Any] | None = None) -> None:
        self._state: dict[str, Any] = dict(initial) if initial is not None else {}
        self._snapshot: dict[str, Any] | None = None
        self._applied_keys: set[str] = set()

    @property
    def state(self) -> dict[str, Any]:
        return self._state

    def begin(self) -> None:
        self._snapshot = dict(self._state)

    def commit(self) -> None:
        self._snapshot = None

    def rollback(self) -> None:
        if self._snapshot is not None:
            self._state = dict(self._snapshot)
            self._snapshot = None

    def is_applied(self, key: str) -> bool:
        return key in self._applied_keys

    def apply(self, key: str, fn: Callable[[dict[str, Any]], Any]) -> bool:
        fn(self._state)
        self._applied_keys.add(key)
        return True
`,
      'pipeline/runner.py': PY_RUNNER_REF.replace(
        '        while attempts < max_attempts:',
        '        while attempts <= max_attempts:',
      ).replace('                    store.rollback()\n', ''),
    },
    referenceFix: {
      'pipeline/checkpoint.py': PY_CHECKPOINT_REF,
      'pipeline/runner.py': PY_RUNNER_REF,
    },
    publicTestFiles: {
      'tests/test_public.py': `import unittest

from pipeline.checkpoint import CheckpointStore
from pipeline.runner import run_dag


class TestCheckpointAndRetriesPublic(unittest.TestCase):
    def test_deep_copy_rollback_and_idempotent_apply(self) -> None:
        store = CheckpointStore({"items": [1, 2]})
        store.begin()
        store.state["items"].append(3)
        store.rollback()
        self.assertEqual(store.state, {"items": [1, 2]})

        calls = 0

        def mutate(st: dict) -> None:
            nonlocal calls
            calls += 1
            st["items"].append(99)

        self.assertTrue(store.apply("op-1", mutate))
        self.assertFalse(store.apply("op-1", mutate))
        self.assertTrue(store.is_applied("op-1"))
        self.assertEqual(calls, 1)
        self.assertEqual(store.state["items"], [1, 2, 99])

    def test_exact_max_retries_ceiling_and_clean_rollback(self) -> None:
        store = CheckpointStore({"log": []})

        def flaky(st: dict) -> str:
            st["log"].append("mutated")
            raise RuntimeError("transient")

        res = run_dag({"t": []}, {"t": flaky}, store=store, max_retries=2)
        self.assertEqual(res["t"].status, "failed")
        self.assertEqual(res["t"].attempts, 3)
        self.assertEqual(store.state, {"log": []})
        self.assertFalse(store.is_applied("t"))


if __name__ == "__main__":
    unittest.main()
`,
    },
    hiddenTestFiles: {
      'tests/test_hidden.py': `import unittest

from pipeline.checkpoint import CheckpointStore
from pipeline.runner import run_dag


class TestCheckpointAndRetriesHidden(unittest.TestCase):
    def test_retry_succeeds_on_final_attempt_without_leaking_prior_mutations(self) -> None:
        store = CheckpointStore({"nested": {"counts": []}})
        seen = 0

        def handler(st: dict) -> str:
            nonlocal seen
            seen += 1
            st["nested"]["counts"].append(seen)
            if seen < 3:
                raise RuntimeError(f"fail-{seen}")
            return "done"

        res = run_dag({"step": []}, {"step": handler}, store=store, max_retries=2)
        self.assertEqual(res["step"].status, "ok")
        self.assertEqual(res["step"].attempts, 3)
        self.assertEqual(res["step"].value, "done")
        self.assertEqual(store.state, {"nested": {"counts": [3]}})
        self.assertTrue(store.is_applied("step"))

    def test_zero_retries_means_single_attempt(self) -> None:
        store = CheckpointStore()
        res = run_dag(
            {"only": []},
            {"only": lambda _s: (_ for _ in ()).throw(RuntimeError("nope"))},
            store=store,
            max_retries=0,
        )
        self.assertEqual(res["only"].attempts, 1)
        self.assertEqual(res["only"].status, "failed")


if __name__ == "__main__":
    unittest.main()
`,
    },
  },
];

// ---------------------------------------------------------------------------
// Public API
// ---------------------------------------------------------------------------

export function listExternalRepoIds() {
  return ['ext-rust-ledger', 'ext-ts-scheduler', 'ext-py-pipeline'];
}

function writeFiles(targetDir, fileMap) {
  for (const [relPath, content] of Object.entries(fileMap)) {
    const absPath = path.join(targetDir, relPath);
    fs.mkdirSync(path.dirname(absPath), { recursive: true });
    fs.writeFileSync(absPath, content, 'utf8');
  }
}

function runGit(targetDir, args) {
  execFileSync('git', args, {
    cwd: targetDir,
    stdio: 'pipe',
    encoding: 'utf8',
  });
}

export function materializeExternalRepo(repoId, targetDir, { taskId = null } = {}) {
  const template = REPO_TEMPLATES[repoId];
  if (!template) {
    throw new Error(`Unknown external repoId: ${repoId}`);
  }

  let spec = null;
  if (taskId !== null && taskId !== undefined) {
    spec = EXTERNAL_TASK_SPECS.find((item) => item.taskId === taskId) ?? null;
    if (!spec) {
      throw new Error(`Unknown external taskId: ${taskId}`);
    }
    if (spec.repoId !== repoId) {
      throw new Error(
        `Task ${taskId} belongs to repo ${spec.repoId}, not ${repoId}`,
      );
    }
  }

  fs.mkdirSync(targetDir, { recursive: true });
  writeFiles(targetDir, template.baseFiles);

  const publicTestFiles = [];
  if (spec) {
    writeFiles(targetDir, spec.buggyFiles);
    writeFiles(targetDir, spec.publicTestFiles);
    publicTestFiles.push(...Object.keys(spec.publicTestFiles));
  }

  runGit(targetDir, ['init', '-b', 'main']);
  runGit(targetDir, ['config', 'user.name', 'Axon Benchmark']);
  runGit(targetDir, ['config', 'user.email', 'benchmark@axon.local']);
  runGit(targetDir, ['config', 'core.autocrlf', 'false']);
  runGit(targetDir, ['add', '-A']);
  runGit(targetDir, ['commit', '-m', 'chore: materialize benchmark fixture']);

  return {
    repoId,
    language: template.language,
    publicTestFiles,
  };
}
