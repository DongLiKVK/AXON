import { mkdirSync, writeFileSync } from 'node:fs';
import { dirname, join } from 'node:path';

const FIXED_TS = `import { rollupSeries } from './rollup.ts';
import { execFileSync } from 'node:child_process';

export type AlertDigestInput = { service: string; samples: Array<{ tsSec: number; value: number }>; windowSec: number; watermarkSec: number; maxLateSec: number; zThreshold: number; critZ: number; silences: Array<{ fingerprint: string; start: number; end: number }>; cooldownSec: number };

type Severity = 'crit' | 'warn' | 'info' | 'none';
const SEV_RANK: Record<string, number> = { none: 0, info: 1, warn: 2, crit: 3 };

export function buildAlertDigest(input: AlertDigestInput) {
  const buckets = rollupSeries(input.samples, input.windowSec, input.watermarkSec, input.maxLateSec);
  const pyCode = 'import json,sys; from py.anomaly import detect_anomalies; from py.dedup import filter_alerts; p=json.load(sys.stdin); pts=[{"ts":b["bucketStart"],"value":b["p95"]} for b in p["buckets"]]; an=detect_anomalies(pts, p["zThreshold"]); alerts=[{"fingerprint":p["service"],"ts":a["ts"],"severity":"crit" if a["z"]>=p["critZ"] else "warn"} for a in an]; print(json.dumps({"anomalies":an,"alerts":filter_alerts(alerts,p["silences"],p["cooldownSec"])}))';
  const raw = execFileSync('python', ['-B', '-X', 'utf8', '-c', pyCode], {
    cwd: new URL('..', import.meta.url),
    input: JSON.stringify({ buckets, service: input.service, zThreshold: input.zThreshold, critZ: input.critZ, silences: input.silences, cooldownSec: input.cooldownSec }),
    encoding: 'utf8',
  });
  const parsed = JSON.parse(raw) as { anomalies: Array<{ ts: number; z: number }>; alerts: Array<{ fingerprint: string; ts: number; severity: string }> };
  const emitted = [...parsed.alerts].sort((a, b) => a.ts - b.ts || a.fingerprint.localeCompare(b.fingerprint) || (SEV_RANK[b.severity] ?? 0) - (SEV_RANK[a.severity] ?? 0));
  let highestSeverity: Severity = 'none';
  for (const alert of emitted) {
    if ((SEV_RANK[alert.severity] ?? 0) > SEV_RANK[highestSeverity]) highestSeverity = alert.severity as Severity;
  }
  return { service: input.service, bucketCount: buckets.length, anomalyCount: parsed.anomalies.length, emitted, highestSeverity };
}
`;

// Seeded bugs: (1) forwards b["avg"] instead of b["p95"], (2) appends severity to fingerprint breaking dedup/silences, (3) picks first emitted severity instead of max rank.
const buggyTs = FIXED_TS
  .replace('b["p95"]', 'b["avg"]')
  .replace('"fingerprint":p["service"]', '"fingerprint":p["service"]+":"+("crit" if a["z"]>=p["critZ"] else "warn")')
  .replace(
    `  let highestSeverity: Severity = 'none';\n  for (const alert of emitted) {\n    if ((SEV_RANK[alert.severity] ?? 0) > SEV_RANK[highestSeverity]) highestSeverity = alert.severity as Severity;\n  }`,
    `  const highestSeverity = (emitted[0]?.severity ?? 'info') as Severity;`,
  );

const TEST_HELPERS = `import test from 'node:test';
import assert from 'node:assert/strict';
import { buildAlertDigest } from '../ts/alert_dispatch.ts';

function makeBaseline(count, step = 60) {
  const out = [];
  for (let i = 0; i < count; i++) out.push({ tsSec: i * step, value: i % 2 === 0 ? 10 : 20 });
  return out;
}
function makeTailSpikeBucket(tsSec, baseVal, spikeVal) {
  const out = [];
  for (let i = 0; i < 18; i++) out.push({ tsSec: tsSec + i, value: baseVal });
  for (let i = 18; i < 20; i++) out.push({ tsSec: tsSec + i, value: spikeVal });
  return out;
}
`;

const publicTestTs = `${TEST_HELPERS}
test('forwards p95 anomalies, keeps stable fingerprint on escalation, and reports highestSeverity', () => {
  const samples = [...makeBaseline(40), ...makeTailSpikeBucket(2400, 15, 55), ...makeTailSpikeBucket(2460, 15, 110)];
  const digest = buildAlertDigest({ service: 'checkout', samples, windowSec: 60, watermarkSec: 3000, maxLateSec: 3000, zThreshold: 2.0, critZ: 4.0, silences: [], cooldownSec: 300 });
  assert.equal(digest.service, 'checkout');
  assert.equal(digest.bucketCount, 42);
  assert.ok(digest.anomalyCount >= 2);
  assert.equal(digest.emitted.length, 2);
  assert.ok(digest.emitted.every((a) => a.fingerprint === 'checkout'));
  assert.deepEqual(digest.emitted.map((a) => a.severity), ['warn', 'crit']);
  assert.ok(digest.emitted[0].ts <= digest.emitted[1].ts);
  assert.equal(digest.highestSeverity, 'crit');
});

test('non-anomalous series emits no alerts and returns highestSeverity none', () => {
  const digest = buildAlertDigest({ service: 'checkout', samples: makeBaseline(20), windowSec: 60, watermarkSec: 2000, maxLateSec: 2000, zThreshold: 2.5, critZ: 4.0, silences: [], cooldownSec: 300 });
  assert.equal(digest.emitted.length, 0);
  assert.equal(digest.highestSeverity, 'none');
});
`;

const hiddenTestTs = `${TEST_HELPERS}
test('hidden: p95 tail spike detected even when bucket avg stays near baseline', () => {
  const samples = [...makeBaseline(20), ...makeTailSpikeBucket(1200, 15, 120)];
  const digest = buildAlertDigest({ service: 'payments', samples, windowSec: 60, watermarkSec: 2000, maxLateSec: 2000, zThreshold: 2.5, critZ: 4.0, silences: [], cooldownSec: 300 });
  assert.equal(digest.anomalyCount, 1);
  assert.equal(digest.emitted.length, 1);
  assert.equal(digest.emitted[0].fingerprint, 'payments');
  assert.equal(digest.highestSeverity, 'crit');
});

test('hidden: silence on service fingerprint suppresses alerts across severities', () => {
  const samples = [...makeBaseline(40), ...makeTailSpikeBucket(2400, 15, 55), ...makeTailSpikeBucket(2460, 15, 110)];
  const digest = buildAlertDigest({ service: 'payments', samples, windowSec: 60, watermarkSec: 3000, maxLateSec: 3000, zThreshold: 2.0, critZ: 4.0, silences: [{ fingerprint: 'payments', start: 2300, end: 2600 }], cooldownSec: 300 });
  assert.ok(digest.anomalyCount >= 2);
  assert.equal(digest.emitted.length, 0);
  assert.equal(digest.highestSeverity, 'none');
});

test('hidden: stable fingerprint allows warn->crit escalation and suppresses trailing warn in cooldown', () => {
  const samples = [...makeBaseline(40), ...makeTailSpikeBucket(2400, 15, 55), ...makeTailSpikeBucket(2460, 15, 110), ...makeTailSpikeBucket(2520, 15, 55)];
  const digest = buildAlertDigest({ service: 'orders', samples, windowSec: 60, watermarkSec: 3000, maxLateSec: 3000, zThreshold: 2.0, critZ: 4.0, silences: [], cooldownSec: 100 });
  assert.equal(digest.emitted.length, 2);
  assert.ok(digest.emitted.every((a) => a.fingerprint === 'orders'));
  assert.deepEqual(digest.emitted.map((a) => a.severity), ['warn', 'crit']);
  assert.equal(digest.highestSeverity, 'crit');
});
`;

const LOW_HINT_PROMPT = `Alert digest tests fail: p95 tail spikes are missed, severity escalation / silence deduplication breaks on fingerprint mismatch, and highestSeverity is misreported.

Directory layout:
  ts/rollup.ts
  ts/alert_dispatch.ts
  py/anomaly.py
  py/dedup.py
  tests/test_alert_dispatch.test.ts

Contract for buildAlertDigest(input) in ts/alert_dispatch.ts:
- Call rollupSeries(input.samples, input.windowSec, input.watermarkSec, input.maxLateSec).
- Forward { ts: b.bucketStart, value: b.p95 } points to py.anomaly.detect_anomalies(pts, zThreshold), map anomalies to alerts with stable fingerprint = input.service and severity = "crit" if z >= critZ else "warn", and filter via py.dedup.filter_alerts(alerts, silences, cooldownSec).
- Return { service, bucketCount, anomalyCount, emitted, highestSeverity } with emitted deterministically ordered by ts ascending and highestSeverity ranked "crit" > "warn" > "info" > "none" ("none" when emitted is empty).`;

export const U204_FILES = {
  'ts/alert_dispatch.ts': buggyTs,
  'tests/test_alert_dispatch.test.ts': publicTestTs,
};

export const U204_TASK = {
  taskId: 'u2-04',
  stage: 2,
  dependsOn: ['u2-01', 'u2-02', 'u2-03'],
  language: 'typescript',
  ownedFiles: ['ts/alert_dispatch.ts'],
  publicTestFiles: ['tests/test_alert_dispatch.test.ts'],
  publicVerifyCmd: 'node --test tests/test_alert_dispatch.test.ts',
  hiddenTests: { 'tests/hidden_alert_dispatch.test.ts': hiddenTestTs },
  hiddenVerifyCmd: 'node --test tests/hidden_alert_dispatch.test.ts',
  summary: 'Fix cross-module alert digest pipeline severity classification, anomaly forwarding, and deterministic ordering',
  prompt: LOW_HINT_PROMPT,
  applyReferenceFix(workdir) {
    const dest = join(workdir, 'ts', 'alert_dispatch.ts');
    mkdirSync(dirname(dest), { recursive: true });
    writeFileSync(dest, FIXED_TS, 'utf8');
  },
};
