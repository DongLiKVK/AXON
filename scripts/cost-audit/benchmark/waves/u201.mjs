import { writeFileSync } from 'node:fs';
import { join } from 'node:path';

const buggyTs = `import { readFileSync } from 'node:fs';

export interface Sample { tsSec: number; value: number; }
export interface RollupBucket { bucketStart: number; count: number; avg: number; p95: number; }

export function rollupSeries(
  samples: Sample[], windowSec: number, watermarkSec: number, maxLateSec: number,
): RollupBucket[] {
  const groups = new Map<number, number[]>();
  for (const s of samples) {
    if (s.tsSec < watermarkSec) continue;
    const bucketStart = Math.round(s.tsSec / windowSec) * windowSec;
    const arr = groups.get(bucketStart) ?? [];
    arr.push(s.value);
    groups.set(bucketStart, arr);
  }
  return [...groups.entries()].sort((a, b) => a[0] - b[0]).map(([bucketStart, vals]) => {
    const sorted = [...vals].sort((a, b) => a - b);
    const n = sorted.length;
    const sum = sorted.reduce((acc, v) => acc + v, 0);
    return {
      bucketStart, count: n,
      avg: Math.round((sum / n) * 100) / 100,
      p95: sorted[Math.floor(0.95 * n)],
    };
  });
}

if (process.argv[1]?.endsWith('rollup.ts') && process.argv.includes('--json')) {
  const input = JSON.parse(readFileSync(0, 'utf8'));
  const buckets = rollupSeries(input.samples, input.windowSec, input.watermarkSec, input.maxLateSec);
  console.log(JSON.stringify({ buckets }));
}
`;

const fixedTs = `import { readFileSync } from 'node:fs';

export interface Sample { tsSec: number; value: number; }
export interface RollupBucket { bucketStart: number; count: number; avg: number; p95: number; }

export function rollupSeries(
  samples: Sample[], windowSec: number, watermarkSec: number, maxLateSec: number,
): RollupBucket[] {
  const cutoff = watermarkSec - maxLateSec;
  const groups = new Map<number, number[]>();
  for (const s of samples) {
    if (s.tsSec < cutoff) continue;
    const bucketStart = Math.floor(s.tsSec / windowSec) * windowSec;
    const arr = groups.get(bucketStart) ?? [];
    arr.push(s.value);
    groups.set(bucketStart, arr);
  }
  return [...groups.entries()].sort((a, b) => a[0] - b[0]).map(([bucketStart, vals]) => {
    const sorted = [...vals].sort((a, b) => a - b);
    const n = sorted.length;
    const sum = sorted.reduce((acc, v) => acc + v, 0);
    return {
      bucketStart, count: n,
      avg: Math.round((sum / n) * 100) / 100,
      p95: sorted[Math.max(1, Math.ceil(0.95 * n)) - 1],
    };
  });
}

if (process.argv[1]?.endsWith('rollup.ts') && process.argv.includes('--json')) {
  const input = JSON.parse(readFileSync(0, 'utf8'));
  const buckets = rollupSeries(input.samples, input.windowSec, input.watermarkSec, input.maxLateSec);
  console.log(JSON.stringify({ buckets }));
}
`;

const publicTestTs = `import test from 'node:test';
import assert from 'node:assert/strict';
import { rollupSeries } from '../ts/rollup.ts';

test('tumbling window floor alignment and late sample cutoff', () => {
  const samples = [
    { tsSec: 119, value: 999 },
    { tsSec: 120, value: 10 },
    { tsSec: 175, value: 20 },
    { tsSec: 235, value: 30 },
  ];
  assert.deepEqual(rollupSeries(samples, 60, 180, 60), [
    { bucketStart: 120, count: 2, avg: 15, p95: 20 },
    { bucketStart: 180, count: 1, avg: 30, p95: 30 },
  ]);
});

test('nearest-rank p95 on 20 samples', () => {
  const samples = Array.from({ length: 20 }, (_, i) => ({ tsSec: 60 + i, value: 20 - i }));
  const [bucket] = rollupSeries(samples, 60, 100, 60);
  assert.deepEqual(bucket, { bucketStart: 60, count: 20, avg: 10.5, p95: 19 });
});
`;

const hiddenTestTs = `import test from 'node:test';
import assert from 'node:assert/strict';
import { execFileSync } from 'node:child_process';
import { fileURLToPath } from 'node:url';
import { rollupSeries } from '../ts/rollup.ts';

test('out-of-order buckets, rounding, empty and single-sample p95', () => {
  assert.deepEqual(rollupSeries([], 60, 100, 30), []);
  const samples = [
    { tsSec: 299, value: 1 }, { tsSec: 250, value: 2 }, { tsSec: 240, value: 2 },
    { tsSec: 179, value: 7 }, { tsSec: 119, value: 500 },
  ];
  assert.deepEqual(rollupSeries(samples, 60, 200, 80), [
    { bucketStart: 120, count: 1, avg: 7, p95: 7 },
    { bucketStart: 240, count: 3, avg: 1.67, p95: 2 },
  ]);
});

test('cli --json mode outputs rolled up buckets', () => {
  const script = fileURLToPath(new URL('../ts/rollup.ts', import.meta.url));
  const payload = {
    samples: Array.from({ length: 20 }, (_, i) => ({ tsSec: 300 + (i % 59), value: i + 1 })),
    windowSec: 60, watermarkSec: 360, maxLateSec: 60,
  };
  const out = execFileSync(process.execPath, [script, '--json'], { input: JSON.stringify(payload), encoding: 'utf8' });
  assert.deepEqual(JSON.parse(out), { buckets: [{ bucketStart: 300, count: 20, avg: 10.5, p95: 19 }] });
});
`;

const LOW_HINT_PROMPT = `Mini Time-Series Metrics & Alerting Engine (u2-01)
Directory:
- ts/rollup.ts (owned)
- tests/test_rollup.test.ts (public test)

Symptom:
Running \`node --test tests/test_rollup.test.ts\` fails on tumbling-window bucket boundaries, p95 percentile calculation, and late-arriving sample retention.

Contract:
- Export \`rollupSeries(samples, windowSec, watermarkSec, maxLateSec)\` from \`ts/rollup.ts\`.
- Drop samples with \`tsSec < watermarkSec - maxLateSec\`; retain samples at or above that cutoff.
- Bucket each kept sample by \`bucketStart = Math.floor(tsSec / windowSec) * windowSec\`.
- Return non-empty buckets sorted ascending by \`bucketStart\` with \`{ bucketStart, count, avg, p95 }\`, where \`avg\` is rounded to 2 decimal places and \`p95\` is the nearest-rank 95th percentile on ascending sorted values.
- When invoked directly with \`--json\`, read stdin JSON \`{ samples, windowSec, watermarkSec, maxLateSec }\` and print \`{ buckets }\`.`;

export const U201_FILES = {
  'ts/rollup.ts': buggyTs,
  'tests/test_rollup.test.ts': publicTestTs,
};

export const U201_TASK = {
  taskId: 'u2-01',
  stage: 1,
  dependsOn: [],
  language: 'typescript',
  ownedFiles: ['ts/rollup.ts'],
  publicTestFiles: ['tests/test_rollup.test.ts'],
  publicVerifyCmd: 'node --test tests/test_rollup.test.ts',
  hiddenTests: { 'tests/hidden_rollup.test.ts': hiddenTestTs },
  hiddenVerifyCmd: 'node --test tests/hidden_rollup.test.ts',
  summary: 'Fix tumbling window bucketing, nearest-rank p95, and out-of-order late sample cutoff',
  prompt: LOW_HINT_PROMPT,
  applyReferenceFix(workdir) {
    writeFileSync(join(workdir, 'ts/rollup.ts'), fixedTs, 'utf8');
  },
};
