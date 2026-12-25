import { mkdirSync, writeFileSync } from 'node:fs';
import { dirname, join } from 'node:path';

const FIXED_TS = `import { resolveOrder } from './graph.ts';
import { execFileSync } from 'node:child_process';

export type BuildTarget = { id: string; deps: string[]; inputs: Record<string, string>; cmd: string; durationMs: number };

export type PlanBuildInput = { targets: BuildTarget[]; env: Record<string, string>; ignoreEnvPrefixes: string[]; existingCache: Record<string, string>; maxConcurrency: number; failedTargets?: string[]; keepGoing?: boolean };

export type BuildPlan = { ok: boolean; cycle: string[]; order: string[]; cacheKeys: Record<string, string>; cacheHits: string[]; cacheMisses: string[]; waves: string[][]; skipped: string[] };

function emptyFailure(cycle: string[]): BuildPlan {
  return { ok: false, cycle, order: [], cacheKeys: {}, cacheHits: [], cacheMisses: [], waves: [], skipped: [] };
}

export function planBuild(input: PlanBuildInput): BuildPlan {
  const ids = input.targets.map((t) => t.id).sort();
  const byId: Record<string, BuildTarget> = {};
  for (const target of input.targets) byId[target.id] = target;
  const edges: Array<[string, string]> = [];
  for (const target of input.targets) {
    for (const dep of target.deps) edges.push([dep, target.id]);
  }
  const topo = resolveOrder(ids, edges);
  if (!topo.ok) return emptyFailure(topo.cycle);
  const ordered = ids.map((id) => byId[id]);
  const pyTargets = ordered.map((t) => ({ id: t.id, deps: [...t.deps].sort(), inputs: t.inputs, cmd: t.cmd }));
  const schedTargets = ordered.map((t) => ({ id: t.id, deps: [...t.deps].sort(), duration_ms: t.durationMs }));
  const pyCode = 'import json,sys; from py.cache_key import compute_cache_keys; from py.scheduler import plan_waves; p=json.load(sys.stdin); keys=compute_cache_keys(p["targets"], p["env"], p["ignoreEnvPrefixes"]); sched=plan_waves(p["schedTargets"], p["maxConcurrency"], p["failedTargets"], p["keepGoing"]); print(json.dumps({"cacheKeys":keys,"waves":sched["waves"],"skipped":sched["skipped"]}))';
  const raw = execFileSync('python', ['-B', '-X', 'utf8', '-c', pyCode], {
    cwd: new URL('..', import.meta.url),
    input: JSON.stringify({ targets: pyTargets, schedTargets, env: input.env, ignoreEnvPrefixes: input.ignoreEnvPrefixes, maxConcurrency: input.maxConcurrency, failedTargets: input.failedTargets ?? [], keepGoing: input.keepGoing ?? false }),
    encoding: 'utf8',
  });
  const parsed = JSON.parse(raw) as { cacheKeys: Record<string, string>; waves: string[][]; skipped: string[] };
  const cacheKeys: Record<string, string> = {};
  for (const id of ids) cacheKeys[id] = parsed.cacheKeys[id];
  const cacheHits: string[] = [];
  const cacheMisses: string[] = [];
  for (const id of ids) {
    const cached = input.existingCache[id];
    if (cached !== undefined && cached === cacheKeys[id]) cacheHits.push(id);
    else cacheMisses.push(id);
  }
  return { ok: true, cycle: [], order: topo.order, cacheKeys, cacheHits, cacheMisses, waves: parsed.waves, skipped: parsed.skipped };
}
`;

// Seeded bugs: (1) reports ok:true and drops the cycle when resolveOrder detects a cycle, (2) forwards an empty ignoreEnvPrefixes list so ignored env vars leak into cache keys, (3) inverts the cache hit/miss classification.
const buggyTs = FIXED_TS
  .replace(
    '  if (!topo.ok) return emptyFailure(topo.cycle);',
    '  if (!topo.ok) return { ok: true, cycle: [], order: topo.order, cacheKeys: {}, cacheHits: [], cacheMisses: [], waves: [], skipped: [] };',
  )
  .replace('ignoreEnvPrefixes: input.ignoreEnvPrefixes,', 'ignoreEnvPrefixes: [],')
  .replace(
    '    if (cached !== undefined && cached === cacheKeys[id]) cacheHits.push(id);\n    else cacheMisses.push(id);',
    '    if (cached === undefined || cached !== cacheKeys[id]) cacheHits.push(id);\n    else cacheMisses.push(id);',
  );

const TEST_HELPERS = `import test from 'node:test';
import assert from 'node:assert/strict';
import { planBuild } from '../ts/build_runner.ts';

function makeTargets() {
  return [
    { id: 'test', deps: ['bundle', 'lint'], inputs: { 'src/test.ts': 'v1' }, cmd: 'node --test', durationMs: 4000 },
    { id: 'lint', deps: [], inputs: { '.eslintrc': 'v1' }, cmd: 'node lint.mjs', durationMs: 1000 },
    { id: 'bundle', deps: ['compile'], inputs: { 'src/main.ts': 'v1' }, cmd: 'node bundle.mjs', durationMs: 2000 },
    { id: 'compile', deps: [], inputs: { 'src/main.ts': 'v1', 'tsconfig.json': 'v1' }, cmd: 'tsc -p .', durationMs: 3000 },
  ];
}
function makeInput(overrides) {
  return {
    targets: makeTargets(),
    env: { PATH: '/usr/bin', CI: '1' },
    ignoreEnvPrefixes: [],
    existingCache: {},
    maxConcurrency: 2,
    failedTargets: [],
    keepGoing: false,
    ...(overrides ?? {}),
  };
}
function assertTopological(order, targets) {
  const pos = new Map(order.map((id, index) => [id, index]));
  for (const target of targets) {
    for (const dep of target.deps) {
      assert.ok(pos.has(dep), \`missing dependency \${dep} in order\`);
      assert.ok(pos.get(dep) < pos.get(target.id), \`\${target.id} ordered before its dependency \${dep}\`);
    }
  }
}
`;

const publicTestTs = `${TEST_HELPERS}
test('planBuild returns a deterministic topological order for the build graph', () => {
  const input = makeInput();
  const plan = planBuild(input);
  assert.equal(plan.ok, true);
  assert.deepEqual(plan.cycle, []);
  assert.equal(plan.order.length, 4);
  assert.deepEqual([...plan.order].sort(), ['bundle', 'compile', 'lint', 'test']);
  assertTopological(plan.order, input.targets);
});

test('planBuild classifies cache hits and misses in sorted order', () => {
  const input = makeInput();
  const cold = planBuild(input);
  assert.deepEqual(Object.keys(cold.cacheKeys).sort(), ['bundle', 'compile', 'lint', 'test']);
  assert.deepEqual(cold.cacheHits, []);
  assert.deepEqual(cold.cacheMisses, ['bundle', 'compile', 'lint', 'test']);

  const warm = planBuild({ ...input, existingCache: { ...cold.cacheKeys } });
  assert.deepEqual(warm.cacheKeys, cold.cacheKeys);
  assert.deepEqual(warm.cacheHits, ['bundle', 'compile', 'lint', 'test']);
  assert.deepEqual(warm.cacheMisses, []);

  const partial = planBuild({ ...input, existingCache: { compile: cold.cacheKeys.compile, test: 'stale-key' } });
  assert.deepEqual(partial.cacheHits, ['compile']);
  assert.deepEqual(partial.cacheMisses, ['bundle', 'lint', 'test']);
});

test('planBuild schedules dependency waves bounded by maxConcurrency', () => {
  const input = makeInput({ maxConcurrency: 2 });
  const plan = planBuild(input);
  assert.equal(plan.ok, true);
  assert.deepEqual(plan.skipped, []);
  assert.deepEqual(plan.waves.map((wave) => [...wave].sort()), [['compile', 'lint'], ['bundle'], ['test']]);
  assert.ok(plan.waves.every((wave) => wave.length <= 2));
  assert.deepEqual(plan.waves.flat().sort(), ['bundle', 'compile', 'lint', 'test']);
  const waveOf = new Map();
  plan.waves.forEach((wave, index) => {
    for (const id of wave) waveOf.set(id, index);
  });
  for (const target of input.targets) {
    for (const dep of target.deps) assert.ok(waveOf.get(dep) < waveOf.get(target.id));
  }
});
`;

const hiddenTestTs = `${TEST_HELPERS}
test('hidden: cyclic graphs fail fast with empty plan collections', () => {
  const input = makeInput({
    targets: [
      { id: 'a', deps: ['b'], inputs: { 'a.txt': '1' }, cmd: 'run-a', durationMs: 5 },
      { id: 'b', deps: ['a'], inputs: { 'b.txt': '1' }, cmd: 'run-b', durationMs: 5 },
    ],
  });
  const plan = planBuild(input);
  assert.equal(plan.ok, false);
  assert.deepEqual([...new Set(plan.cycle)].sort(), ['a', 'b']);
  assert.deepEqual(plan.order, []);
  assert.deepEqual(plan.cacheKeys, {});
  assert.deepEqual(plan.cacheHits, []);
  assert.deepEqual(plan.cacheMisses, []);
  assert.deepEqual(plan.waves, []);
  assert.deepEqual(plan.skipped, []);
});

test('hidden: ignored env prefixes keep cache keys stable while other env changes invalidate them', () => {
  const base = makeInput({ env: { PATH: '/usr/bin', CI: '1', SECRET_TOKEN: 'alpha' }, ignoreEnvPrefixes: ['SECRET_'] });
  const plan = planBuild(base);
  const rotated = planBuild({ ...base, env: { PATH: '/usr/bin', CI: '1', SECRET_TOKEN: 'beta', SECRET_ROTATION: '7' } });
  assert.deepEqual(rotated.cacheKeys, plan.cacheKeys);

  const changed = planBuild({ ...base, env: { PATH: '/usr/local/bin', CI: '1', SECRET_TOKEN: 'alpha' } });
  assert.notDeepEqual(changed.cacheKeys, plan.cacheKeys);
});

test('hidden: failed targets skip downstream work under both scheduling modes', () => {
  const input = makeInput({ failedTargets: ['compile'], keepGoing: true, maxConcurrency: 2 });
  const plan = planBuild(input);
  assert.equal(plan.ok, true);
  const scheduled = plan.waves.flat();
  assert.ok(!scheduled.includes('bundle'));
  assert.ok(!scheduled.includes('test'));
  assert.ok(scheduled.includes('lint'));
  assert.ok(plan.skipped.includes('bundle'));
  assert.ok(plan.skipped.includes('test'));

  const strict = planBuild({ ...input, keepGoing: false });
  assert.equal(strict.ok, true);
  const strictScheduled = strict.waves.flat();
  assert.ok(!strictScheduled.includes('bundle'));
  assert.ok(!strictScheduled.includes('test'));
  assert.ok(strict.skipped.includes('bundle'));
  assert.ok(strict.skipped.includes('test'));
});
`;

const LOW_HINT_PROMPT = `Build plan tests fail: cyclic graphs are reported as successful plans, ignored environment prefixes leak into cache keys, and cache hit/miss classification is inverted.

Directory layout:
  ts/graph.ts
  ts/build_runner.ts
  py/cache_key.py
  py/scheduler.py
  tests/test_build_runner.test.ts

Contract for planBuild(input) in ts/build_runner.ts (Node strip-types mode: .ts import extensions, no enums, use import type where needed):
- input is { targets: Array<{ id, deps, inputs, cmd, durationMs }>; env; ignoreEnvPrefixes; existingCache; maxConcurrency; failedTargets?; keepGoing? }.
- Derive edges [dep, target.id] for every declared dependency and call resolveOrder(nodes, edges) from ts/graph.ts.
- When the graph is cyclic (!topo.ok) return { ok: false, cycle: topo.cycle, order: [], cacheKeys: {}, cacheHits: [], cacheMisses: [], waves: [], skipped: [] } without touching Python.
- Otherwise spawn python -B -X utf8 -c ... (cwd = new URL('..', import.meta.url)) to call py.cache_key.compute_cache_keys(targets, env, ignoreEnvPrefixes) with the caller's ignoreEnvPrefixes and py.scheduler.plan_waves(schedTargets, maxConcurrency, failedTargets, keepGoing) over all targets, where schedTargets entries are { id, deps, duration_ms }.
- Classify caching by comparing existingCache[id] against the freshly computed key: matching ids go into sorted cacheHits, all other ids into sorted cacheMisses.
- Return { ok: true, cycle: [], order: topo.order, cacheKeys, cacheHits, cacheMisses, waves, skipped }.`;

export const U304_FILES = {
  'ts/build_runner.ts': buggyTs,
  'tests/test_build_runner.test.ts': publicTestTs,
};

export const U304_TASK = {
  taskId: 'u3-04',
  stage: 2,
  dependsOn: ['u3-01', 'u3-02', 'u3-03'],
  language: 'typescript',
  ownedFiles: ['ts/build_runner.ts'],
  publicTestFiles: ['tests/test_build_runner.test.ts'],
  publicVerifyCmd: 'node --test tests/test_build_runner.test.ts',
  hiddenTests: { 'tests/hidden_build_runner.test.ts': hiddenTestTs },
  hiddenVerifyCmd: 'node --test tests/hidden_build_runner.test.ts',
  summary: 'Fix cross-module build planner cycle handling, cache key env filtering, and cache hit/miss classification',
  prompt: LOW_HINT_PROMPT,
  applyReferenceFix(workdir) {
    const dest = join(workdir, 'ts', 'build_runner.ts');
    mkdirSync(dirname(dest), { recursive: true });
    writeFileSync(dest, FIXED_TS, 'utf8');
  },
};
