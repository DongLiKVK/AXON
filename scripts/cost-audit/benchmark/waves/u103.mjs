// u1-03: hierarchical quota override precedence, longest wildcard match, explicit 0.
import { mkdirSync, writeFileSync } from 'node:fs';
import { dirname, join } from 'node:path';

const FIXED_PY = `"""Quota resolution: exact route > longest wildcard > tenant > global."""

def resolve_quota(policy, tenant, route):
    routes, prefix = policy.get("routes") or {}, tenant + ":"
    value = routes.get(prefix + route)
    if value is not None:
        return value
    best_len, best = -1, None
    for key, val in routes.items():
        head = key[len(prefix):-1] if key.startswith(prefix) and key.endswith("*") else None
        if head is not None and val is not None and route.startswith(head) and len(head) > best_len:
            best_len, best = len(head), val
    if best is not None:
        return best
    value = (policy.get("tenants") or {}).get(tenant)
    if value is not None:
        return value
    return policy.get("global")
`;

const buggyPy = `"""Quota resolution for cost-audit tenants."""

def resolve_quota(policy, tenant, route):
    routes, prefix = policy.get("routes") or {}, tenant + ":"
    value = (policy.get("tenants") or {}).get(tenant)
    if value:
        return value
    value = routes.get(prefix + route)
    if value:
        return value
    for key, val in routes.items():
        if key.startswith(prefix) and key.endswith("*") and val:
            if route.startswith(key[len(prefix):-1]):
                return val
    return policy.get("global")
`;

const LOW_HINT_PROMPT = `Quota limits resolved for some tenants and routes are wrong.

Symptoms: tenant and route overrides are ignored so requests fall back to the global limit;
a limit configured as 0 ("no requests allowed") behaves as if it were unset; when several
wildcard route rules match, the most specific one is not always applied.

Layout: py/quota_policy.py (resolve_quota(policy, tenant, route)), tests/test_quota_policy.py

Contract
- policy shape: {"global": int, "tenants": {"<tenant>": int}, "routes": {"<tenant>:<route_or_prefix*>": int}}
- Precedence, highest first: exact route key "<tenant>:<route>"; wildcard key "<tenant>:<prefix>*" whose prefix the route starts with (longest prefix wins); tenant key "<tenant>"; "global".
- A configured 0 is a real limit and must be returned as 0, never skipped; "tenants" and "routes" may be absent.
`;

const HEAD = `import os, sys, unittest
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
from py.quota_policy import resolve_quota

`;

const publicTestPy = HEAD + `class PublicQuotaPolicyTest(unittest.TestCase):
    def test_global_fallback(self):
        self.assertEqual(resolve_quota({"global": 100}, "acme", "/v1/items"), 100)
    def test_exact_route_beats_tenant(self):
        p = {"global": 100, "tenants": {"acme": 50}, "routes": {"acme:/v1/items": 10}}
        self.assertEqual(resolve_quota(p, "acme", "/v1/items"), 10)
    def test_longest_wildcard_wins(self):
        p = {"global": 100, "routes": {"acme:/v1/*": 30, "acme:/v1/items/*": 5}}
        self.assertEqual(resolve_quota(p, "acme", "/v1/items/42"), 5)
    def test_explicit_zero_is_respected(self):
        self.assertEqual(resolve_quota({"global": 100, "tenants": {"acme": 0}}, "acme", "/v1/items"), 0)
`;

const hiddenTestPy = HEAD + `class HiddenQuotaPolicyTest(unittest.TestCase):
    def test_missing_sections(self):
        self.assertEqual(resolve_quota({"global": 7}, "acme", "/x"), 7)
    def test_exact_zero_beats_tenant_and_wildcard(self):
        p = {"global": 9, "tenants": {"acme": 5}, "routes": {"acme:/v1/items": 0, "acme:/v1/*": 3}}
        self.assertEqual(resolve_quota(p, "acme", "/v1/items"), 0)
    def test_tenant_and_global_zero(self):
        self.assertEqual(resolve_quota({"global": 9, "tenants": {"acme": 0}}, "acme", "/v1"), 0)
        self.assertEqual(resolve_quota({"global": 0}, "acme", "/x"), 0)
    def test_wildcard_zero_beats_tenant(self):
        p = {"global": 9, "tenants": {"acme": 5}, "routes": {"acme:/v1/*": 0}}
        self.assertEqual(resolve_quota(p, "acme", "/v1/items"), 0)
    def test_longest_prefix_wins_any_order(self):
        p = {"global": 9, "routes": {"acme:/v1/items/*": 1, "acme:/v1/*": 2, "acme:/v1/items/deep/*": 3}}
        self.assertEqual(resolve_quota(p, "acme", "/v1/items/deep/42"), 3)
    def test_other_tenants_ignored(self):
        p = {"global": 9, "tenants": {"acme": 4}, "routes": {"other:/v1/*": 1, "acme2:/v1/*": 2}}
        self.assertEqual(resolve_quota(p, "acme", "/v1/items"), 4)
`;

export const U103_FILES = { 'py/quota_policy.py': buggyPy, 'tests/test_quota_policy.py': publicTestPy };

export const U103_TASK = {
  taskId: 'u1-03', stage: 1, dependsOn: [], language: 'python',
  ownedFiles: ['py/quota_policy.py'],
  publicTestFiles: ['tests/test_quota_policy.py'],
  publicVerifyCmd: 'python -B -X utf8 -m unittest tests/test_quota_policy.py',
  hiddenTests: { 'tests/hidden_quota_policy.py': hiddenTestPy },
  hiddenVerifyCmd: 'python -B -X utf8 -m unittest tests/hidden_quota_policy.py',
  summary: 'Fix hierarchical quota override precedence, longest wildcard match, and explicit 0 semantics',
  prompt: LOW_HINT_PROMPT,
  applyReferenceFix(workdir) {
    const target = join(workdir, 'py/quota_policy.py');
    mkdirSync(dirname(target), { recursive: true });
    writeFileSync(target, FIXED_PY, 'utf8');
  },
};
