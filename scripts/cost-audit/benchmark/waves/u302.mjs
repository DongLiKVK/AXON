import { writeFileSync } from 'node:fs';
import path from 'node:path';

const buggyPy = `import hashlib
import json


def compute_cache_keys(targets, env, ignore_env_prefixes=()):
    cache_keys = {}
    for target in targets:
        dep_ids = [dep for dep in target["deps"]]
        payload = {
            "id": target["id"],
            "cmd": target["cmd"],
            "inputs": dict(target["inputs"]),
            "env": dict(env),
            "deps": [[dep, dep] for dep in dep_ids],
        }
        blob = json.dumps(payload)
        cache_keys[target["id"]] = hashlib.sha256(blob.encode("utf-8")).hexdigest()
    return cache_keys
`;

const fixedPy = `import hashlib
import json


def _filtered_env(env, ignore_env_prefixes):
    prefixes = tuple(ignore_env_prefixes)
    filtered = {}
    for key in sorted(env):
        if any(key.startswith(prefix) for prefix in prefixes):
            continue
        filtered[key] = env[key]
    return filtered


def _topological_order(targets):
    by_id = {target["id"]: target for target in targets}
    order = []
    state = {}

    def visit(target_id):
        mark = state.get(target_id, 0)
        if mark == 1:
            raise ValueError(f"dependency cycle detected at {target_id}")
        if mark == 2:
            return
        state[target_id] = 1
        target = by_id[target_id]
        for dep in target["deps"]:
            if dep not in by_id:
                raise ValueError(f"unknown dependency {dep} required by {target_id}")
            visit(dep)
        state[target_id] = 2
        order.append(target_id)

    for target_id in sorted(by_id):
        visit(target_id)

    return [by_id[target_id] for target_id in order]


def compute_cache_keys(targets, env, ignore_env_prefixes=()):
    canonical_env = _filtered_env(env, ignore_env_prefixes)
    cache_keys = {}
    for target in _topological_order(targets):
        dep_keys = [
            [dep_id, cache_keys[dep_id]] for dep_id in sorted(set(target["deps"]))
        ]
        payload = {
            "id": target["id"],
            "cmd": target["cmd"],
            "inputs": {key: target["inputs"][key] for key in sorted(target["inputs"])},
            "env": canonical_env,
            "deps": dep_keys,
        }
        blob = json.dumps(payload, sort_keys=True, separators=(",", ":"))
        cache_keys[target["id"]] = hashlib.sha256(blob.encode("utf-8")).hexdigest()
    return cache_keys
`;

const publicTestPy = `import hashlib
import json
import unittest

from py.cache_key import compute_cache_keys


def canonical_digest(payload):
    blob = json.dumps(payload, sort_keys=True, separators=(",", ":"))
    return hashlib.sha256(blob.encode("utf-8")).hexdigest()


def expected_key(target, env, dep_keys=None):
    dep_keys = dep_keys or {}
    payload = {
        "id": target["id"],
        "cmd": target["cmd"],
        "inputs": dict(target["inputs"]),
        "env": dict(env),
        "deps": sorted([dep, dep_keys[dep]] for dep in set(target["deps"])),
    }
    return canonical_digest(payload)


class TestCacheKey(unittest.TestCase):
    def test_canonical_payload_and_hex_format(self):
        targets = [
            {"id": "app", "deps": ["lib"], "inputs": {"b.c": "2", "a.c": "1"}, "cmd": "cc app.c -o app"},
            {"id": "lib", "deps": [], "inputs": {"lib.c": "1"}, "cmd": "cc lib.c -o lib.a"},
        ]
        env = {"CC": "gcc", "MODE": "release"}
        keys = compute_cache_keys(targets, env)
        self.assertEqual(sorted(keys), ["app", "lib"])
        self.assertEqual(keys["lib"], expected_key(targets[1], env))
        self.assertEqual(keys["app"], expected_key(targets[0], env, {"lib": keys["lib"]}))
        for digest in keys.values():
            self.assertEqual(len(digest), 64)
            self.assertEqual(digest, digest.lower())
            int(digest, 16)

    def test_ignored_env_prefixes_do_not_change_keys(self):
        targets = [{"id": "a", "deps": [], "inputs": {}, "cmd": "make a"}]
        base = compute_cache_keys(targets, {"CC": "gcc", "CI_SHA": "111"}, ("CI_",))
        noisy = compute_cache_keys(targets, {"CC": "gcc", "CI_SHA": "222", "CI_RUN": "9"}, ("CI_",))
        self.assertEqual(base["a"], noisy["a"])
        self.assertEqual(base["a"], expected_key(targets[0], {"CC": "gcc"}))
        changed = compute_cache_keys(targets, {"CC": "clang", "CI_SHA": "111"}, ("CI_",))
        self.assertNotEqual(base["a"], changed["a"])
        self.assertEqual(changed["a"], expected_key(targets[0], {"CC": "clang"}))

    def test_transitive_dependency_change_invalidates_downstream(self):
        def build(zlib_rev):
            return [
                {"id": "app", "deps": ["lib"], "inputs": {"a.c": "1"}, "cmd": "cc a.c"},
                {"id": "lib", "deps": ["zlib"], "inputs": {"l.c": "1"}, "cmd": "cc l.c"},
                {"id": "zlib", "deps": [], "inputs": {"z.c": zlib_rev}, "cmd": "cc z.c"},
            ]

        env = {"CC": "gcc"}
        first = compute_cache_keys(build("z-1"), env)
        second = compute_cache_keys(build("z-2"), env)
        self.assertEqual(first["zlib"], expected_key(build("z-1")[2], env))
        self.assertEqual(first["lib"], expected_key(build("z-1")[1], env, {"zlib": first["zlib"]}))
        self.assertEqual(first["app"], expected_key(build("z-1")[0], env, {"lib": first["lib"]}))
        self.assertNotEqual(second["zlib"], first["zlib"])
        self.assertNotEqual(second["lib"], first["lib"])
        self.assertNotEqual(second["app"], first["app"])
        self.assertEqual(compute_cache_keys(build("z-1"), env), first)

    def test_inputs_and_env_insertion_order_is_irrelevant(self):
        env_a = {"CC": "gcc", "MODE": "release"}
        env_b = {"MODE": "release", "CC": "gcc"}
        first = [{"id": "a", "deps": [], "inputs": {"x": "1", "y": "2"}, "cmd": "make a"}]
        second = [{"id": "a", "deps": [], "inputs": {"y": "2", "x": "1"}, "cmd": "make a"}]
        self.assertEqual(compute_cache_keys(first, env_a), compute_cache_keys(second, env_b))

    def test_cycle_and_missing_dependency_raise_value_error(self):
        cycle = [
            {"id": "a", "deps": ["b"], "inputs": {}, "cmd": "a"},
            {"id": "b", "deps": ["a"], "inputs": {}, "cmd": "b"},
        ]
        with self.assertRaises(ValueError):
            compute_cache_keys(cycle, {})
        self_loop = [{"id": "a", "deps": ["a"], "inputs": {}, "cmd": "a"}]
        with self.assertRaises(ValueError):
            compute_cache_keys(self_loop, {})
        missing = [{"id": "a", "deps": ["ghost"], "inputs": {}, "cmd": "a"}]
        with self.assertRaises(ValueError):
            compute_cache_keys(missing, {})
`;

const hiddenTestPy = `import hashlib
import json
import unittest

from py.cache_key import compute_cache_keys


def canonical_digest(payload):
    blob = json.dumps(payload, sort_keys=True, separators=(",", ":"))
    return hashlib.sha256(blob.encode("utf-8")).hexdigest()


def expected_key(target, env, dep_keys=None):
    dep_keys = dep_keys or {}
    payload = {
        "id": target["id"],
        "cmd": target["cmd"],
        "inputs": dict(target["inputs"]),
        "env": dict(env),
        "deps": sorted([dep, dep_keys[dep]] for dep in set(target["deps"])),
    }
    return canonical_digest(payload)


class TestHiddenCacheKey(unittest.TestCase):
    def test_duplicate_dependency_entries_are_deduplicated(self):
        env = {"CC": "gcc"}
        base = [
            {"id": "a", "deps": [], "inputs": {"a.c": "1"}, "cmd": "cc a.c"},
            {"id": "app", "deps": ["a"], "inputs": {}, "cmd": "cc app.c"},
        ]
        dupes = [
            {"id": "a", "deps": [], "inputs": {"a.c": "1"}, "cmd": "cc a.c"},
            {"id": "app", "deps": ["a", "a", "a"], "inputs": {}, "cmd": "cc app.c"},
        ]
        self.assertEqual(compute_cache_keys(base, env), compute_cache_keys(dupes, env))
        keys = compute_cache_keys(dupes, env)
        self.assertEqual(keys["app"], expected_key(dupes[1], env, {"a": keys["a"]}))

    def test_target_list_order_is_irrelevant(self):
        env = {"CC": "gcc"}
        targets = [
            {"id": "app", "deps": ["lib"], "inputs": {"a.c": "1"}, "cmd": "cc a.c"},
            {"id": "lib", "deps": ["core"], "inputs": {"l.c": "1"}, "cmd": "cc l.c"},
            {"id": "core", "deps": [], "inputs": {"c.c": "1"}, "cmd": "cc c.c"},
            {"id": "tools", "deps": [], "inputs": {"t.c": "1"}, "cmd": "cc t.c"},
        ]
        forward = compute_cache_keys(targets, env)
        backward = compute_cache_keys(list(reversed(targets)), env)
        self.assertEqual(forward, backward)

    def test_prefix_matching_is_an_anchored_startswith(self):
        targets = [{"id": "a", "deps": [], "inputs": {}, "cmd": "make"}]
        first = compute_cache_keys(targets, {"CI": "1", "CI_TOKEN": "a", "SCI_MODE": "x"}, ("CI",))
        second = compute_cache_keys(targets, {"CI": "2", "CI_TOKEN": "b", "SCI_MODE": "x"}, ("CI",))
        self.assertEqual(first["a"], second["a"])
        self.assertEqual(first["a"], expected_key(targets[0], {"SCI_MODE": "x"}))
        third = compute_cache_keys(targets, {"CI": "1", "CI_TOKEN": "a", "SCI_MODE": "y"}, ("CI",))
        self.assertNotEqual(first["a"], third["a"])

    def test_deep_chain_invalidation_and_isolated_siblings(self):
        env = {"CC": "gcc"}

        def build(leaf_rev):
            return [
                {"id": "n4", "deps": ["n3"], "inputs": {}, "cmd": "n4"},
                {"id": "n3", "deps": ["n2"], "inputs": {}, "cmd": "n3"},
                {"id": "n2", "deps": ["n1"], "inputs": {}, "cmd": "n2"},
                {"id": "n1", "deps": ["n0"], "inputs": {}, "cmd": "n1"},
                {"id": "n0", "deps": [], "inputs": {"leaf.txt": leaf_rev}, "cmd": "n0"},
                {"id": "other", "deps": [], "inputs": {"o.txt": "1"}, "cmd": "other"},
            ]

        base = compute_cache_keys(build("v1"), env)
        bumped = compute_cache_keys(build("v2"), env)
        for node in ("n0", "n1", "n2", "n3", "n4"):
            self.assertNotEqual(base[node], bumped[node])
        self.assertEqual(base["other"], bumped["other"])
        self.assertEqual(bumped["n4"], expected_key(build("v2")[0], env, {"n3": bumped["n3"]}))

    def test_diamond_dependency_graph(self):
        env = {"CC": "gcc"}

        def build(core_rev):
            return [
                {"id": "app", "deps": ["left", "right", "left"], "inputs": {}, "cmd": "app"},
                {"id": "left", "deps": ["core"], "inputs": {}, "cmd": "left"},
                {"id": "right", "deps": ["core"], "inputs": {}, "cmd": "right"},
                {"id": "core", "deps": [], "inputs": {"core.txt": core_rev}, "cmd": "core"},
            ]

        base = compute_cache_keys(build("c1"), env)
        bumped = compute_cache_keys(build("c2"), env)
        self.assertNotEqual(base["left"], bumped["left"])
        self.assertNotEqual(base["right"], bumped["right"])
        self.assertNotEqual(base["app"], bumped["app"])
        self.assertEqual(
            bumped["app"],
            expected_key(build("c2")[0], env, {"left": bumped["left"], "right": bumped["right"]}),
        )

    def test_default_ignore_prefixes_keeps_every_env_key(self):
        targets = [{"id": "a", "deps": [], "inputs": {}, "cmd": "make"}]
        first = compute_cache_keys(targets, {"CI_TOKEN": "a"})
        second = compute_cache_keys(targets, {"CI_TOKEN": "b"})
        self.assertNotEqual(first["a"], second["a"])
        self.assertEqual(first["a"], expected_key(targets[0], {"CI_TOKEN": "a"}))
        self.assertEqual(compute_cache_keys(targets, {}), {"a": expected_key(targets[0], {})})

    def test_id_and_cmd_are_part_of_the_digest(self):
        env = {"CC": "gcc"}
        first = compute_cache_keys([{"id": "a", "deps": [], "inputs": {}, "cmd": "make"}], env)
        second = compute_cache_keys([{"id": "b", "deps": [], "inputs": {}, "cmd": "make"}], env)
        third = compute_cache_keys([{"id": "a", "deps": [], "inputs": {}, "cmd": "make -j2"}], env)
        self.assertNotEqual(first["a"], second["b"])
        self.assertNotEqual(first["a"], third["a"])

    def test_cycles_and_missing_deps_deep_in_graph(self):
        with self.assertRaises(ValueError):
            compute_cache_keys(
                [
                    {"id": "a", "deps": ["b"], "inputs": {}, "cmd": "a"},
                    {"id": "b", "deps": ["c"], "inputs": {}, "cmd": "b"},
                    {"id": "c", "deps": ["a"], "inputs": {}, "cmd": "c"},
                ],
                {},
            )
        with self.assertRaises(ValueError):
            compute_cache_keys(
                [
                    {"id": "a", "deps": ["b"], "inputs": {}, "cmd": "a"},
                    {"id": "b", "deps": ["ghost"], "inputs": {}, "cmd": "b"},
                ],
                {},
            )
`;

const LOW_HINT_PROMPT = `Mini Dependency Graph & Build Scheduler (Python 3).
Symptom: \`tests/test_cache_key.py\` fails on ignored env prefixes, transitive dependency invalidation, canonical serialization, and cycle/missing-dependency detection.

Files:
- py/cache_key.py
- tests/test_cache_key.py

Contract for \`compute_cache_keys(targets, env, ignore_env_prefixes=())\` in \`py/cache_key.py\`:
- \`targets\` is a list of \`{"id": str, "deps": list[str], "inputs": dict[str, str], "cmd": str}\`.
- \`env\` is a \`dict[str, str]\`; drop every key that starts with any prefix in \`ignore_env_prefixes\`.
- Process targets in topological order (dependency before dependent); raise \`ValueError\` when a dependency cycle exists or a referenced dependency id is missing from \`targets\`.
- Per target, build the canonical payload \`{"id": ..., "cmd": ..., "inputs": {...sorted}, "env": {...filtered and sorted}, "deps": [[dep_id, cache_keys[dep_id]], ...]}\`; \`deps\` lists each unique dependency once, sorted by id, paired with the already computed cache key of that dependency so transitive changes invalidate downstream keys.
- Digest the payload with \`json.dumps(payload, sort_keys=True, separators=(",", ":"))\` and take its SHA-256 hex digest (64 lowercase hex chars).
- Return \`{target_id: sha256_hex}\` for every target; insertion order of \`env\`, \`inputs\`, \`deps\`, and \`targets\` must never change a key.

Only edit \`py/cache_key.py\` and verify with \`python -B -X utf8 -m unittest tests/test_cache_key.py\`.`;

export const U302_FILES = {
  'py/cache_key.py': buggyPy,
  'tests/test_cache_key.py': publicTestPy,
};

export const U302_TASK = {
  taskId: 'u3-02',
  stage: 1,
  dependsOn: [],
  language: 'python',
  ownedFiles: ['py/cache_key.py'],
  publicTestFiles: ['tests/test_cache_key.py'],
  publicVerifyCmd: 'python -B -X utf8 -m unittest tests/test_cache_key.py',
  hiddenTests: { 'tests/hidden_cache_key.py': hiddenTestPy },
  hiddenVerifyCmd: 'python -B -X utf8 -m unittest tests/hidden_cache_key.py',
  summary: 'Fix env prefix filtering, transitive dependency key hashing, canonical serialization with dep dedup, and cycle/missing-dep validation',
  prompt: LOW_HINT_PROMPT,
  applyReferenceFix(workdir) {
    writeFileSync(path.join(workdir, 'py/cache_key.py'), fixedPy, 'utf8');
  },
};
