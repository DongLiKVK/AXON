//! Self-contained built-in JS benchmark tasks requiring zero external files.

use std::collections::BTreeMap;

use crate::schema::BenchTask;

/// Return 3 small embedded tasks (single-file bug, multi-file bug, edge-case bug).
pub fn builtin_tasks() -> Vec<BenchTask> {
    vec![
        BenchTask {
            id: "builtin-01-clamp-range".into(),
            category: Some("algorithms".into()),
            difficulty: "L1".into(),
            title: "Fix clamp range bounds".into(),
            prompt: "Fix clamp(value, min, max) so values below min return min and above max return max.".into(),
            files: BTreeMap::from([(
                "src/solution.mjs".into(),
                "export function clamp(value, min, max) {\n  if (value < min) return max\n  if (value > max) return min\n  return value\n}\n".into(),
            )]),
            tests: BTreeMap::from([(
                "solution.test.mjs".into(),
                "import test from 'node:test'\nimport assert from 'node:assert/strict'\nimport { clamp } from './src/solution.mjs'\ntest('clamp enforces lower and upper bounds', () => {\n  assert.equal(clamp(-5, 0, 10), 0)\n  assert.equal(clamp(4, 0, 10), 4)\n  assert.equal(clamp(99, 0, 10), 10)\n})\n".into(),
            )]),
            reference_solution: BTreeMap::from([(
                "src/solution.mjs".into(),
                "export function clamp(value, min, max) {\n  if (value < min) return min\n  if (value > max) return max\n  return value\n}\n".into(),
            )]),
            baseline_timestamp_ms: None,
            baseline_commit: None,
            future_commits: Vec::new(),
            experience_entries: Vec::new(),
        },
        BenchTask {
            id: "builtin-02-multi-config-timeout".into(),
            category: Some("multi-file".into()),
            difficulty: "L1".into(),
            title: "Propagate config timeout across modules".into(),
            prompt: "Ensure createClient honors opts.timeoutMs ?? loadConfig(opts.env).timeoutMs.".into(),
            files: BTreeMap::from([
                (
                    "src/config.mjs".into(),
                    "export function loadConfig(env = {}) {\n  return { timeoutMs: Number(env.TIMEOUT_MS) || 4000 }\n}\n".into(),
                ),
                (
                    "src/client.mjs".into(),
                    "import { loadConfig } from './config.mjs'\nexport function createClient(opts = {}) {\n  const cfg = loadConfig(opts.env)\n  return { timeoutMs: 1000, cfg }\n}\n".into(),
                ),
            ]),
            tests: BTreeMap::from([(
                "test/client.test.mjs".into(),
                "import test from 'node:test'\nimport assert from 'node:assert/strict'\nimport { createClient } from '../src/client.mjs'\ntest('uses explicit or configured timeout', () => {\n  assert.equal(createClient({ env: { TIMEOUT_MS: '7500' } }).timeoutMs, 7500)\n  assert.equal(createClient({ env: {} }).timeoutMs, 4000)\n  assert.equal(createClient({ timeoutMs: 1200 }).timeoutMs, 1200)\n})\n".into(),
            )]),
            reference_solution: BTreeMap::from([
                (
                    "src/config.mjs".into(),
                    "export function loadConfig(env = {}) {\n  return { timeoutMs: Number(env.TIMEOUT_MS) || 4000 }\n}\n".into(),
                ),
                (
                    "src/client.mjs".into(),
                    "import { loadConfig } from './config.mjs'\nexport function createClient(opts = {}) {\n  const cfg = loadConfig(opts.env)\n  return { timeoutMs: opts.timeoutMs ?? cfg.timeoutMs, cfg }\n}\n".into(),
                ),
            ]),
            baseline_timestamp_ms: None,
            baseline_commit: None,
            future_commits: Vec::new(),
            experience_entries: Vec::new(),
        },
        BenchTask {
            id: "builtin-03-zero-safe-sum".into(),
            category: Some("edge-cases".into()),
            difficulty: "L1".into(),
            title: "Handle empty array and negative values in sum".into(),
            prompt: "Fix sum(nums) so empty arrays return 0 and all elements including index 0 are summed.".into(),
            files: BTreeMap::from([(
                "src/solution.mjs".into(),
                "export function sum(nums) {\n  let total = 0\n  for (let i = 1; i < nums.length; i++) total += nums[i]\n  return total\n}\n".into(),
            )]),
            tests: BTreeMap::from([(
                "solution.test.mjs".into(),
                "import test from 'node:test'\nimport assert from 'node:assert/strict'\nimport { sum } from './src/solution.mjs'\ntest('sum includes index zero and handles empty input', () => {\n  assert.equal(sum([]), 0)\n  assert.equal(sum([5]), 5)\n  assert.equal(sum([-2, 7, 3]), 8)\n})\n".into(),
            )]),
            reference_solution: BTreeMap::from([(
                "src/solution.mjs".into(),
                "export function sum(nums) {\n  let total = 0\n  for (let i = 0; i < nums.length; i++) total += nums[i]\n  return total\n}\n".into(),
            )]),
            baseline_timestamp_ms: None,
            baseline_commit: None,
            future_commits: Vec::new(),
            experience_entries: Vec::new(),
        },
    ]
}
