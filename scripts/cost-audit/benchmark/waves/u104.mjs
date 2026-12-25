import fs from 'node:fs';
import path from 'node:path';

const makeIncidentReportPy = ({ buggy }) => `from collections import defaultdict
from datetime import datetime, timezone
import json
from pathlib import Path
import subprocess
from py.log_parser import parse_audit_lines
from py.quota_policy import resolve_quota

REPO_ROOT = Path(__file__).resolve().parent.parent

def _to_epoch(ts: str) -> int:
    return int(datetime.strptime(ts, "%Y-%m-%dT%H:%M:%SZ").replace(tzinfo=timezone.utc).timestamp())

def build_incident_report(raw_lines, policy, bucket_config, sla_denied_per_min):
    parsed = parse_audit_lines(raw_lines)
    quarantined_count = ${buggy ? '0' : 'len(parsed["quarantined"])'}
    checked = [r for r in parsed["records"] if resolve_quota(policy, r["tenant"], r["route"]) != 0]
    checked.sort(key=lambda r: r["ts"])
    denied_by_tenant, denied_by_min = defaultdict(int), defaultdict(int)
    if checked:
        payload = {
            "capacity": bucket_config["capacity"],
            "tokensPerSec": bucket_config["tokensPerSec"],
            "events": [{"key": f"{r['tenant']}:{r['route']}", "nowSec": _to_epoch(r["ts"]), "cost": 1} for r in checked],
        }
        proc = subprocess.run(
            ["node", "ts/token_bucket.ts", "--json"],
            input=json.dumps(payload), text=True, capture_output=True, check=True, cwd=str(REPO_ROOT),
        )
        out = json.loads(proc.stdout)
        decisions = out if isinstance(out, list) else out.get("decisions", out.get("results", []))
        for rec, dec in zip(checked, decisions):
            allowed = dec["allowed"] if isinstance(dec, dict) else bool(dec)
            if not allowed:
                denied_by_tenant[rec["tenant"]] += 1
                denied_by_min[rec["ts"][:16] + ":00Z"] += 1
    top_offenders = [
        {"tenant": t, "denied": c}
        for t, c in sorted(denied_by_tenant.items(), key=lambda x: ${buggy ? '(x[1], x[0])' : '(-x[1], x[0])'})
    ]
    breach_windows = sorted(m for m, c in denied_by_min.items() if c ${buggy ? '>' : '>='} sla_denied_per_min)
    return {"top_offenders": top_offenders, "breach_windows": breach_windows, "quarantined_count": quarantined_count}
`;

const buggyPy = makeIncidentReportPy({ buggy: true });
const fixedPy = makeIncidentReportPy({ buggy: false });

const publicTestPy = `import sys, unittest
from pathlib import Path
from unittest.mock import patch
sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
from py.incident_report import build_incident_report

class TestIncidentReport(unittest.TestCase):
    def test_aggregation_order_breach_and_quarantine(self):
        parsed = {
            "records": [
                {"ts": "2026-01-01T10:00:01Z", "tenant": "beta", "route": "/a"},
                {"ts": "2026-01-01T10:00:02Z", "tenant": "beta", "route": "/a"},
                {"ts": "2026-01-01T10:00:03Z", "tenant": "beta", "route": "/a"},
                {"ts": "2026-01-01T10:01:01Z", "tenant": "alpha", "route": "/b"},
                {"ts": "2026-01-01T10:01:02Z", "tenant": "alpha", "route": "/b"},
                {"ts": "2026-01-01T10:01:03Z", "tenant": "vip", "route": "/b"},
            ],
            "quarantined": ["bad-1", "bad-2"],
        }
        with patch("py.incident_report.parse_audit_lines", return_value=parsed), \\
             patch("py.incident_report.resolve_quota", side_effect=lambda p, t, r: 0 if t == "vip" else 5):
            rep = build_incident_report(["x"], {}, {"capacity": 1, "tokensPerSec": 0}, 2)
        self.assertEqual(rep["quarantined_count"], 2)
        self.assertEqual(rep["top_offenders"], [{"tenant": "beta", "denied": 2}, {"tenant": "alpha", "denied": 1}])
        self.assertEqual(rep["breach_windows"], ["2026-01-01T10:00:00Z"])

if __name__ == "__main__":
    unittest.main()
`;

const hiddenTestPy = `import sys, unittest
from pathlib import Path
from unittest.mock import patch
sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
from py.incident_report import build_incident_report

class TestHiddenIncidentReport(unittest.TestCase):
    def test_chronological_tie_break_and_exact_sla(self):
        parsed = {
            "records": [
                {"ts": "2026-02-01T12:05:20Z", "tenant": "zebra", "route": "/r"},
                {"ts": "2026-02-01T12:05:10Z", "tenant": "zebra", "route": "/r"},
                {"ts": "2026-02-01T12:05:15Z", "tenant": "acorn", "route": "/r"},
                {"ts": "2026-02-01T12:05:25Z", "tenant": "acorn", "route": "/r"},
                {"ts": "2026-02-01T12:06:01Z", "tenant": "mid", "route": "/r"},
                {"ts": "2026-02-01T12:06:02Z", "tenant": "mid", "route": "/r"},
                {"ts": "2026-02-01T12:06:03Z", "tenant": "mid", "route": "/r"},
            ],
            "quarantined": ["q1", "q2", "q3"],
        }
        with patch("py.incident_report.parse_audit_lines", return_value=parsed), \\
             patch("py.incident_report.resolve_quota", return_value=10):
            rep = build_incident_report(["x"], {}, {"capacity": 1, "tokensPerSec": 0}, 2)
        self.assertEqual(rep["quarantined_count"], 3)
        self.assertEqual(rep["top_offenders"], [
            {"tenant": "mid", "denied": 2},
            {"tenant": "acorn", "denied": 1},
            {"tenant": "zebra", "denied": 1},
        ])
        self.assertEqual(rep["breach_windows"], ["2026-02-01T12:05:00Z", "2026-02-01T12:06:00Z"])

    def test_all_unlimited_skips_subprocess(self):
        parsed = {"records": [{"ts": "2026-02-01T12:00:00Z", "tenant": "vip", "route": "/x"}], "quarantined": ["q1"]}
        with patch("py.incident_report.parse_audit_lines", return_value=parsed), \\
             patch("py.incident_report.resolve_quota", return_value=0), \\
             patch("py.incident_report.subprocess.run", side_effect=AssertionError("should not run")):
            rep = build_incident_report(["x"], {}, {"capacity": 1, "tokensPerSec": 0}, 1)
        self.assertEqual(rep, {"top_offenders": [], "breach_windows": [], "quarantined_count": 1})

if __name__ == "__main__":
    unittest.main()
`;

const LOW_HINT_PROMPT = `Incident report tests fail with wrong offender ordering, missing SLA breach windows, and inaccurate quarantine counts.

Directory layout:
  py/log_parser.py
  py/quota_policy.py
  py/incident_report.py
  ts/token_bucket.ts
  tests/test_incident_report.py

Contract for build_incident_report(raw_lines, policy, bucket_config, sla_denied_per_min):
- Parse raw_lines via py.log_parser.parse_audit_lines; quarantined_count = len(parsed["quarantined"]).
- Resolve quota via py.quota_policy.resolve_quota(policy, tenant, route); limit == 0 is unlimited and skips bucket denial.
- Sort remaining records chronologically by UTC ts (YYYY-MM-DDTHH:MM:SSZ), convert ts to integer epoch seconds, and invoke \`node ts/token_bucket.ts --json\` (skip subprocess when empty).
- Count denied decisions per tenant and per minute bucket (ts[:16] + ":00Z").
- Return {"top_offenders": [{"tenant", "denied"}], "breach_windows": [...], "quarantined_count": int} with top_offenders sorted by (-denied, tenant) and breach_windows sorted where denied >= sla_denied_per_min.`;

export const U104_FILES = { 'py/incident_report.py': buggyPy, 'tests/test_incident_report.py': publicTestPy };

export const U104_TASK = {
  taskId: 'u1-04',
  stage: 2,
  dependsOn: ['u1-01', 'u1-02', 'u1-03'],
  language: 'python',
  ownedFiles: ['py/incident_report.py'],
  publicTestFiles: ['tests/test_incident_report.py'],
  publicVerifyCmd: 'python -B -X utf8 -m unittest tests/test_incident_report.py',
  hiddenTests: { 'tests/hidden_incident_report.py': hiddenTestPy },
  hiddenVerifyCmd: 'python -B -X utf8 -m unittest tests/hidden_incident_report.py',
  summary: 'Fix cross-module incident report aggregation, breach windows, and quarantine count',
  prompt: LOW_HINT_PROMPT,
  applyReferenceFix(workdir) {
    const dest = path.join(workdir, 'py/incident_report.py');
    fs.mkdirSync(path.dirname(dest), { recursive: true });
    fs.writeFileSync(dest, fixedPy, 'utf8');
  },
};
