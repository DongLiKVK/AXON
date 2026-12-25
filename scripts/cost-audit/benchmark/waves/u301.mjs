import { writeFileSync } from 'node:fs';
import { join } from 'node:path';

const buggyTs = `import { readFileSync } from 'node:fs';

export interface ResolveOk { ok: true; order: string[]; }
export interface ResolveCycle { ok: false; cycle: string[]; }
export type ResolveResult = ResolveOk | ResolveCycle;

export function resolveOrder(nodes: string[], edges: Array<[string, string]>): ResolveResult {
  const unique = [...new Set(nodes)];
  const known = new Set(unique);
  const adj = new Map<string, string[]>();
  const indegree = new Map<string, number>();
  for (const n of unique) {
    adj.set(n, []);
    indegree.set(n, 0);
  }
  for (const [dep, target] of edges) {
    if (!known.has(dep) || !known.has(target)) continue;
    const list = adj.get(dep);
    if (!list) continue;
    list.push(target);
    indegree.set(target, (indegree.get(target) ?? 0) + 1);
  }
  const queue: string[] = [];
  for (const n of unique) {
    if ((indegree.get(n) ?? 0) === 0) queue.push(n);
  }
  const order: string[] = [];
  const pending = new Map(indegree);
  while (queue.length > 0) {
    const next = queue.shift();
    if (next === undefined) break;
    order.push(next);
    for (const target of adj.get(next) ?? []) {
      const left = (pending.get(target) ?? 0) - 1;
      pending.set(target, left);
      if (left === 0) queue.push(target);
    }
  }
  if (order.length === unique.length) return { ok: true, order };
  const stuck = unique.filter((n) => (pending.get(n) ?? 0) > 0);
  return { ok: false, cycle: stuck };
}

if (process.argv[1]?.endsWith('graph.ts') && process.argv.includes('--json')) {
  const input = JSON.parse(readFileSync(0, 'utf8'));
  console.log(JSON.stringify(resolveOrder(input.nodes, input.edges)));
}
`;

const fixedTs = `import { readFileSync } from 'node:fs';

export interface ResolveOk { ok: true; order: string[]; }
export interface ResolveCycle { ok: false; cycle: string[]; }
export type ResolveResult = ResolveOk | ResolveCycle;

const cmp = (a: string, b: string): number => (a < b ? -1 : a > b ? 1 : 0);

export function resolveOrder(nodes: string[], edges: Array<[string, string]>): ResolveResult {
  const unique = [...new Set(nodes)];
  const known = new Set(unique);
  const adj = new Map<string, string[]>();
  const indegree = new Map<string, number>();
  for (const n of unique) {
    adj.set(n, []);
    indegree.set(n, 0);
  }
  const seenTargets = new Map<string, Set<string>>();
  for (const [dep, target] of edges) {
    if (!known.has(dep) || !known.has(target)) continue;
    let seenForDep = seenTargets.get(dep);
    if (!seenForDep) {
      seenForDep = new Set<string>();
      seenTargets.set(dep, seenForDep);
    }
    if (seenForDep.has(target)) continue;
    seenForDep.add(target);
    const list = adj.get(dep);
    if (!list) continue;
    list.push(target);
    indegree.set(target, (indegree.get(target) ?? 0) + 1);
  }
  const ready: string[] = [];
  for (const n of unique) {
    if ((indegree.get(n) ?? 0) === 0) ready.push(n);
  }
  const pending = new Map(indegree);
  const order: string[] = [];
  while (ready.length > 0) {
    ready.sort(cmp);
    const next = ready.shift();
    if (next === undefined) break;
    order.push(next);
    for (const target of adj.get(next) ?? []) {
      const left = (pending.get(target) ?? 0) - 1;
      pending.set(target, left);
      if (left === 0) ready.push(target);
    }
  }
  if (order.length === unique.length) return { ok: true, order };
  const stuck = unique.filter((n) => (pending.get(n) ?? 0) > 0).sort(cmp);
  const stuckSet = new Set(stuck);
  for (const start of stuck) {
    const path: string[] = [start];
    const visited = new Set<string>([start]);
    const walk = (cur: string): boolean => {
      const neighbors = (adj.get(cur) ?? []).filter((n) => stuckSet.has(n)).sort(cmp);
      for (const nb of neighbors) {
        if (nb === start) {
          path.push(start);
          return true;
        }
        if (visited.has(nb)) continue;
        visited.add(nb);
        path.push(nb);
        if (walk(nb)) return true;
        path.pop();
      }
      return false;
    };
    if (walk(start)) return { ok: false, cycle: path };
  }
  return { ok: false, cycle: stuck };
}

if (process.argv[1]?.endsWith('graph.ts') && process.argv.includes('--json')) {
  const input = JSON.parse(readFileSync(0, 'utf8'));
  console.log(JSON.stringify(resolveOrder(input.nodes, input.edges)));
}
`;

const publicTestTs = `import test from 'node:test';
import assert from 'node:assert/strict';
import { resolveOrder } from '../ts/graph.ts';

test('lexicographically smallest ready node wins over input order', () => {
  const nodes = ['zeta', 'alpha', 'mid'];
  const edges: Array<[string, string]> = [['zeta', 'mid']];
  assert.deepEqual(resolveOrder(nodes, edges), {
    ok: true,
    order: ['alpha', 'zeta', 'mid'],
  });
});

test('duplicate node ids and duplicate edges are collapsed', () => {
  const edges: Array<[string, string]> = [['a', 'b'], ['a', 'b']];
  assert.deepEqual(resolveOrder(['b', 'a', 'b'], edges), {
    ok: true,
    order: ['a', 'b'],
  });
});

test('cycles are reported as a closed path from the smallest node', () => {
  const nodes = ['c', 'a', 'b', 'd'];
  const edges: Array<[string, string]> = [['c', 'a'], ['a', 'b'], ['b', 'c'], ['d', 'a']];
  assert.deepEqual(resolveOrder(nodes, edges), {
    ok: false,
    cycle: ['a', 'b', 'c', 'a'],
  });
});
`;

const hiddenTestTs = `import test from 'node:test';
import assert from 'node:assert/strict';
import { execFileSync } from 'node:child_process';
import { fileURLToPath } from 'node:url';
import { resolveOrder } from '../ts/graph.ts';

test('empty graph, unknown-node edges, and dedupe', () => {
  assert.deepEqual(resolveOrder([], []), { ok: true, order: [] });
  assert.deepEqual(resolveOrder(['x'], [['ghost', 'x'], ['x', 'phantom']]), {
    ok: true,
    order: ['x'],
  });
  assert.deepEqual(
    resolveOrder(['root', 'leaf', 'leaf'], [['root', 'leaf'], ['root', 'leaf']]),
    { ok: true, order: ['root', 'leaf'] },
  );
});

test('priority selection interleaves independent chains', () => {
  const nodes = ['e', 'd', 'c', 'b', 'a'];
  const edges: Array<[string, string]> = [['a', 'e'], ['b', 'e'], ['c', 'd']];
  assert.deepEqual(resolveOrder(nodes, edges), {
    ok: true,
    order: ['a', 'b', 'c', 'd', 'e'],
  });
});

test('cycles include self loops and exclude downstream nodes', () => {
  assert.deepEqual(resolveOrder(['solo'], [['solo', 'solo']]), {
    ok: false,
    cycle: ['solo', 'solo'],
  });
  assert.deepEqual(
    resolveOrder(['b', 'a', 'c'], [['a', 'b'], ['b', 'c'], ['c', 'a']]),
    { ok: false, cycle: ['a', 'b', 'c', 'a'] },
  );
  assert.deepEqual(
    resolveOrder(['a', 'x', 'y'], [['x', 'y'], ['y', 'x'], ['x', 'a']]),
    { ok: false, cycle: ['x', 'y', 'x'] },
  );
});

test('cli --json mode outputs the resolved schedule', () => {
  const script = fileURLToPath(new URL('../ts/graph.ts', import.meta.url));
  const payload = {
    nodes: ['deploy', 'compile', 'fetch'],
    edges: [['fetch', 'compile'], ['compile', 'deploy'], ['fetch', 'deploy']],
  };
  const out = execFileSync(process.execPath, [script, '--json'], { input: JSON.stringify(payload), encoding: 'utf8' });
  assert.deepEqual(JSON.parse(out), { ok: true, order: ['fetch', 'compile', 'deploy'] });
});
`;

const LOW_HINT_PROMPT = `Mini Dependency Graph & Build Scheduler (u3-01)
Directory:
- ts/graph.ts (owned)
- tests/test_graph.test.ts (public test)

Symptom:
Running \`node --test tests/test_graph.test.ts\` fails on build ordering, duplicate edge handling, and cycle reporting.

Contract:
- Export \`resolveOrder(nodes, edges)\` from \`ts/graph.ts\`.
- \`nodes: string[]\` may repeat ids; treat them as unique node ids.
- \`edges: Array<[string, string]>\` where \`[dep, target]\` means \`dep\` must run before \`target\`; collapse duplicate edges and ignore edges that mention a node id absent from \`nodes\`.
- Acyclic graphs return \`{ ok: true, order }\` where \`order\` is the Kahn topological order that always consumes the lexicographically smallest ready node id (compare with \`a < b ? -1 : a > b ? 1 : 0\`).
- Graphs with a cycle return \`{ ok: false, cycle }\` where \`cycle\` is a closed directed path \`[start, ..., start]\` following \`dep -> target\` edges and starting at the lexicographically smallest node on that cycle; nodes that merely depend on a cycle are not part of the reported path.
- When invoked directly with \`--json\`, read stdin JSON \`{ nodes, edges }\` and print the result object.`;

export const U301_FILES = {
  'ts/graph.ts': buggyTs,
  'tests/test_graph.test.ts': publicTestTs,
};

export const U301_TASK = {
  taskId: 'u3-01',
  stage: 1,
  dependsOn: [],
  language: 'typescript',
  ownedFiles: ['ts/graph.ts'],
  publicTestFiles: ['tests/test_graph.test.ts'],
  publicVerifyCmd: 'node --test tests/test_graph.test.ts',
  hiddenTests: { 'tests/hidden_graph.test.ts': hiddenTestTs },
  hiddenVerifyCmd: 'node --test tests/hidden_graph.test.ts',
  summary: 'Fix lexicographic Kahn scheduling, duplicate edge de-duplication, and closed cycle path reporting',
  prompt: LOW_HINT_PROMPT,
  applyReferenceFix(workdir) {
    writeFileSync(join(workdir, 'ts/graph.ts'), fixedTs, 'utf8');
  },
};
