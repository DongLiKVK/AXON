// u2-03: alert deduplication cooldown boundary, severity escalation bypass, silence window.
import { mkdirSync, writeFileSync } from 'node:fs';
import { dirname, join } from 'node:path';

const FIXED_PY = `"""Alert deduplication, severity escalation bypass, and silence window filtering."""

SEVERITY_RANK = {"info": 1, "warn": 2, "crit": 3}

def _is_silenced(alert, silences):
    fp, ts = alert["fingerprint"], alert["ts"]
    return any(s["fingerprint"] == fp and s["start"] <= ts < s["end"] for s in (silences or ()))

def filter_alerts(alerts, silences, cooldown_sec):
    ordered = sorted(alerts, key=lambda a: (a["ts"], -SEVERITY_RANK.get(a["severity"], 0)))
    emitted, last_seen = [], {}
    for alert in ordered:
        if _is_silenced(alert, silences):
            continue
        fp, ts, rank = alert["fingerprint"], alert["ts"], SEVERITY_RANK.get(alert["severity"], 0)
        prev = last_seen.get(fp)
        if prev is None or (ts - prev[0]) >= cooldown_sec or rank > prev[1]:
            emitted.append(alert)
            last_seen[fp] = (ts, rank)
    return emitted
`;

const buggyPy = `"""Alert deduplication and silence window filtering."""

SEVERITY_RANK = {"info": 1, "warn": 2, "crit": 3}

def _is_silenced(alert, silences):
    fp, ts = alert["fingerprint"], alert["ts"]
    return any(s["fingerprint"] == fp and s["start"] <= ts <= s["end"] for s in (silences or ()))

def filter_alerts(alerts, silences, cooldown_sec):
    ordered = sorted(alerts, key=lambda a: (a["ts"], -SEVERITY_RANK.get(a["severity"], 0)))
    emitted, last_seen = [], {}
    for alert in ordered:
        if _is_silenced(alert, silences):
            continue
        fp, ts, rank = alert["fingerprint"], alert["ts"], SEVERITY_RANK.get(alert["severity"], 0)
        prev = last_seen.get(fp)
        if prev is None or (ts - prev[0]) > cooldown_sec:
            emitted.append(alert)
            last_seen[fp] = (ts, rank)
    return emitted
`;

const LOW_HINT_PROMPT = `Alert filtering drops alerts that should fire.

Symptoms: an alert arriving right when a silence window ends is still suppressed; an alert
arriving right when the cooldown expires is dropped; when a firing alert escalates to a higher
severity during cooldown, the escalated alert is suppressed instead of firing immediately.

Layout: py/dedup.py (filter_alerts(alerts, silences, cooldown_sec)), tests/test_dedup.py

Contract
- Alert: {"fingerprint": str, "ts": int, "severity": "info"|"warn"|"crit"} (ranks 1, 2, 3).
- Silence: {"fingerprint": str, "start": int, "end": int}; active when start <= ts < end.
- Sort alerts chronologically by (ts, -severity_rank) and drop any covered by an active silence.
- Deduplicate per fingerprint: emit if unseen, OR ts - last_emitted_ts >= cooldown_sec, OR severity_rank > last_emitted_severity_rank; update last_emitted_ts and last_emitted_severity_rank on every emission.
`;

const HEAD = `import os, sys, unittest
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
from py.dedup import filter_alerts
A = lambda fp, ts, sev: {"fingerprint": fp, "ts": ts, "severity": sev}

`;

const publicTestPy = HEAD + `class PublicDedupTest(unittest.TestCase):
    def test_cooldown_boundary_inclusive(self):
        out = filter_alerts([A("cpu", 100, "warn"), A("cpu", 159, "warn"), A("cpu", 160, "warn")], [], 60)
        self.assertEqual([x["ts"] for x in out], [100, 160])
    def test_escalation_bypasses_cooldown(self):
        out = filter_alerts([A("cpu", 100, "warn"), A("cpu", 110, "crit")], [], 60)
        self.assertEqual([x["severity"] for x in out], ["warn", "crit"])
    def test_silence_end_exclusive(self):
        out = filter_alerts([A("db", 50, "crit"), A("db", 100, "crit")], [{"fingerprint": "db", "start": 50, "end": 100}], 60)
        self.assertEqual([x["ts"] for x in out], [100])
`;

const hiddenTestPy = HEAD + `class HiddenDedupTest(unittest.TestCase):
    def test_unsorted_and_same_ts_severity_order(self):
        out = filter_alerts([A("a", 200, "info"), A("a", 100, "info"), A("a", 100, "crit")], [], 60)
        self.assertEqual([(x["ts"], x["severity"]) for x in out], [(100, "crit"), (200, "info")])
    def test_escalation_resets_cooldown_and_rank(self):
        alerts = [A("x", 10, "info"), A("x", 20, "warn"), A("x", 30, "crit"),
                  A("x", 50, "warn"), A("x", 90, "info"), A("x", 95, "warn")]
        out = filter_alerts(alerts, [], 60)
        self.assertEqual([(x["ts"], x["severity"]) for x in out],
                         [(10, "info"), (20, "warn"), (30, "crit"), (90, "info"), (95, "warn")])
    def test_silenced_alert_does_not_prime_cooldown(self):
        out = filter_alerts([A("net", 100, "crit"), A("net", 105, "info")], [{"fingerprint": "net", "start": 90, "end": 105}], 60)
        self.assertEqual([x["ts"] for x in out], [105])
    def test_multiple_fingerprints_isolated(self):
        alerts = [A("a", 10, "warn"), A("b", 10, "warn"), A("b", 20, "warn")]
        out = filter_alerts(alerts, [{"fingerprint": "a", "start": 0, "end": 50}], 30)
        self.assertEqual([(x["fingerprint"], x["ts"]) for x in out], [("b", 10)])
`;

export const U203_FILES = { 'py/dedup.py': buggyPy, 'tests/test_dedup.py': publicTestPy };

export const U203_TASK = {
  taskId: 'u2-03', stage: 1, dependsOn: [], language: 'python',
  ownedFiles: ['py/dedup.py'],
  publicTestFiles: ['tests/test_dedup.py'],
  publicVerifyCmd: 'python -B -X utf8 -m unittest tests/test_dedup.py',
  hiddenTests: { 'tests/hidden_dedup.py': hiddenTestPy },
  hiddenVerifyCmd: 'python -B -X utf8 -m unittest tests/hidden_dedup.py',
  summary: 'Fix alert deduplication cooldown boundary, severity escalation bypass, and silence window check',
  prompt: LOW_HINT_PROMPT,
  applyReferenceFix(workdir) {
    const target = join(workdir, 'py/dedup.py');
    mkdirSync(dirname(target), { recursive: true });
    writeFileSync(target, FIXED_PY, 'utf8');
  },
};
