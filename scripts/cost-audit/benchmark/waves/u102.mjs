// u1-02 wave: Python audit-log parser repair task. Zero dependencies.
import { mkdirSync, writeFileSync } from 'node:fs';
import { dirname, join } from 'node:path';

const BUGGY_PY = String.raw`
def parse_audit_lines(lines):
    records, quarantined = [], []
    for raw in lines:
        if not raw.strip(): continue
        pairs = [token.split("=", 1) for token in raw.split()]
        rec = {key: value.strip('"') for key, value in pairs}
        rec["status"] = int(rec["status"])
        records.append(rec)
    return {"records": records, "quarantined": quarantined}
`;

const FIXED_PY = String.raw`
import re
from datetime import datetime, timedelta, timezone
REQUIRED = ("ts", "tenant", "route", "status")
TS_RE = re.compile(r"^(\d{4})-(\d{2})-(\d{2})T(\d{2}):(\d{2}):(\d{2})(?:\.\d+)?(Z|[+-]\d{2}:\d{2})$")
TOK_RE = re.compile(r'([^\s=]+)=(?:"((?:[^"\\]|\\.)*)"|([^\s"]*))(?=\s|$)')
def _tokens(line):
    out, rest = [], line.strip()
    while rest:
        m = TOK_RE.match(rest)
        if not m: raise ValueError("bad token: " + rest)
        val = m.group(3) if m.group(2) is None else re.sub(r"\\(.)", r"\1", m.group(2))
        out.append((m.group(1), val)); rest = rest[m.end():].lstrip(" ")
    return out
def _to_utc(ts):
    m = TS_RE.match(ts)
    if not m: raise ValueError("bad ts: " + ts)
    dt = datetime(*[int(p) for p in m.groups()[:6]], tzinfo=timezone.utc)
    off = m.group(7)
    if off != "Z":
        hh, mm = int(off[1:3]), int(off[4:6])
        if hh > 23 or mm > 59: raise ValueError("bad offset: " + off)
        dt -= timedelta(hours=hh, minutes=mm) * (1 if off[0] == "+" else -1)
    return dt.strftime("%Y-%m-%dT%H:%M:%SZ")
def parse_audit_lines(lines):
    records, quarantined = [], []
    for raw in lines:
        if not raw.strip(): continue
        try:
            rec = dict(_tokens(raw))
            for key in REQUIRED:
                if key not in rec: raise ValueError("missing key: " + key)
            rec["ts"], rec["status"] = _to_utc(rec["ts"]), int(rec["status"])
        except ValueError:
            quarantined.append(raw); continue
        records.append(rec)
    return {"records": records, "quarantined": quarantined}
`;

const PUBLIC_TEST_PY = String.raw`
import unittest
from py.log_parser import parse_audit_lines

class TestLogParser(unittest.TestCase):
    def test_quoted_values(self):
        out = parse_audit_lines([r'ts=2024-05-01T00:00:00Z tenant=acme route="/a b\"c\\d" status=200'])
        self.assertEqual(out["quarantined"], [])
        self.assertEqual((out["records"][0]["route"], out["records"][0]["status"]), (r'/a b"c\d', 200))
    def test_utc_normalization(self):
        out = parse_audit_lines(['ts=2024-05-01T09:30:15.250+09:00 tenant=t route=/x status=200', 'ts=2024-04-30T20:00:00-05:00 tenant=t route=/y status=404'])
        self.assertEqual([r["ts"] for r in out["records"]], ["2024-05-01T00:30:15Z", "2024-05-01T01:00:00Z"])
        self.assertEqual([r["status"] for r in out["records"]], [200, 404])
    def test_malformed_lines_quarantined(self):
        out = parse_audit_lines(['ts=2024-05-01T00:00:00Z tenant=t route="/oops status=200', 'ts=2024-05-01T00:00:00Z tenant=t status=200', 'ts=bad tenant=t route=/x status=200', 'ts=2024-05-01T00:00:00Z tenant=t route=/x status=abc', 'ts=2024-05-01T00:00:00Z tenant=t route=/x status=200'])
        self.assertEqual(len(out["quarantined"]), 4)
        self.assertEqual([r["status"] for r in out["records"]], [200])
`;

const HIDDEN_TEST_PY = String.raw`
import unittest
from py.log_parser import parse_audit_lines

class TestHiddenLogParser(unittest.TestCase):
    def test_escapes_offsets_and_fraction(self):
        out = parse_audit_lines([r'ts=2024-01-02T03:04:05Z tenant=t route="/a=b \"q\" \\ end" status=201', 'ts=2024-12-31T23:30:00.999-01:00 tenant=t route=/a status=200', 'ts=2024-01-01T05:45:00+05:30 tenant=t route=/b status=200'])
        self.assertEqual(out["quarantined"], [])
        self.assertEqual(out["records"][0]["route"], r'/a=b "q" \ end')
        self.assertEqual([r["ts"] for r in out["records"]], ["2024-01-02T03:04:05Z", "2025-01-01T00:30:00Z", "2024-01-01T00:15:00Z"])
    def test_quarantine_never_raises(self):
        out = parse_audit_lines(['ts=2024-01-01T00:00:00Z tenant=t route=/x status=200 trailing', 'ts=2024-01-01T00:00:00 tenant=t route=/x status=200', 'ts=2024-01-01T00:00:00Z tenant=t route=/x status=2oo', 'tenant=t route=/x status=200', 'ts=2024-01-01T00:00:00Z tenant=t route="/x status=200', '   ', 'ts=2024-01-01T00:00:00Z tenant=t route=/x status=500'])
        self.assertEqual(len(out["quarantined"]), 5)
        self.assertEqual([r["status"] for r in out["records"]], [500])
`;

const LOW_HINT_PROMPT = String.raw`
Billing audit ingestion drops and mis-orders events.
Tree: py/log_parser.py (fix), tests/test_log_parser.py (public tests).
Symptom: quoted values with spaces or escaped quotes come back split or truncated, non-UTC
timestamps do not line up with UTC events, and one malformed line aborts the whole batch with
an unhandled exception.
Contract - parse_audit_lines(lines) -> {"records": [...], "quarantined": [...]}:
  * space-separated key=value tokens; values may be double-quoted with \" and \\ escapes; blanks skipped;
  * required keys: ts, tenant, route, status (int); ts is ISO-8601 with an explicit offset
    (Z, +HH:MM, -HH:MM, optional fractional seconds), reported as UTC YYYY-MM-DDTHH:MM:SSZ;
  * unparseable lines (unterminated quote, token without "=", bad ts or status, missing required
    key) are kept verbatim in "quarantined"; never raise.
`;

export const U102_FILES = {
  'py/log_parser.py': BUGGY_PY,
  'tests/test_log_parser.py': PUBLIC_TEST_PY,
};

export const U102_TASK = {
  taskId: 'u1-02', stage: 1, dependsOn: [], language: 'python',
  ownedFiles: ['py/log_parser.py'], publicTestFiles: ['tests/test_log_parser.py'],
  publicVerifyCmd: 'python -B -X utf8 -m unittest tests/test_log_parser.py',
  hiddenTests: { 'tests/hidden_log_parser.py': HIDDEN_TEST_PY },
  hiddenVerifyCmd: 'python -B -X utf8 -m unittest tests/hidden_log_parser.py',
  summary: 'Fix escaped quote parsing, UTC ISO-8601 normalization, and malformed-line quarantine',
  prompt: LOW_HINT_PROMPT,
  applyReferenceFix(workdir) {
    const file = join(workdir, 'py', 'log_parser.py');
    mkdirSync(dirname(file), { recursive: true }); writeFileSync(file, FIXED_PY, 'utf8');
  },
};
