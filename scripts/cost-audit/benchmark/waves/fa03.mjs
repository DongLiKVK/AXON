import { mkdirSync, writeFileSync } from 'node:fs';
import { dirname, join } from 'node:path';

const buggyPy = `import json
import sys


def reconcile_batch(events, expected_total_cents, tolerance_cents):
    seen, settled, discrepancies = {}, 0, []
    for event in events:
        tx_id, kind, amount = event["tx_id"], event["kind"], event["amount_cents"]
        if tx_id in seen:  # BUG: every repeat is dropped, even a conflicting one
            continue
        seen[tx_id] = kind
        if kind == "charge":
            settled += amount
            continue
        ref = event.get("ref_tx_id")  # BUG: inline match, so refund-before-charge fails
        if ref is not None and seen.get(ref) == "charge":
            settled -= amount
        else:
            discrepancies.append({"tx_id": tx_id, "reason": "unmatched_refund"})
    delta = settled - expected_total_cents
    return {
        "settled_total_cents": settled, "expected_total_cents": expected_total_cents,
        "delta_cents": delta, "discrepancies": discrepancies,
        "balanced": not discrepancies and abs(delta) < tolerance_cents,  # BUG: strict <
    }


if __name__ == "__main__":
    payload = json.load(sys.stdin)
    print(json.dumps(reconcile_batch(
        payload["events"], payload["expected_total_cents"], payload["tolerance_cents"])))
`;

const referenceFixPy = `import json
import sys


def reconcile_batch(events, expected_total_cents, tolerance_cents):
    records, order, discrepancies = {}, [], []
    for event in events:
        tx_id, kind, amount = event["tx_id"], event["kind"], event["amount_cents"]
        if tx_id in records:
            first = records[tx_id]
            if first["kind"] != kind or first["amount_cents"] != amount:
                discrepancies.append({"tx_id": tx_id, "reason": "conflict"})
            continue
        records[tx_id] = {"kind": kind, "amount_cents": amount, "ref_tx_id": event.get("ref_tx_id")}
        order.append(tx_id)
    settled = sum(records[t]["amount_cents"] for t in order if records[t]["kind"] == "charge")
    for tx_id in order:
        record = records[tx_id]
        if record["kind"] != "refund":
            continue
        ref = record["ref_tx_id"]
        if ref in records and records[ref]["kind"] == "charge":
            settled -= record["amount_cents"]
        else:
            discrepancies.append({"tx_id": tx_id, "reason": "unmatched_refund"})
    delta = settled - expected_total_cents
    return {
        "settled_total_cents": settled, "expected_total_cents": expected_total_cents,
        "delta_cents": delta, "discrepancies": discrepancies,
        "balanced": not discrepancies and abs(delta) <= tolerance_cents,
    }


if __name__ == "__main__":
    payload = json.load(sys.stdin)
    print(json.dumps(reconcile_batch(
        payload["events"], payload["expected_total_cents"], payload["tolerance_cents"])))
`;

const testHeaderPy = `import json, os, subprocess, sys, unittest

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, ROOT)

from py.reconciler import reconcile_batch


def ch(tx_id, amount):
    return {"tx_id": tx_id, "kind": "charge", "amount_cents": amount}


def rf(tx_id, amount, ref):
    return {"tx_id": tx_id, "kind": "refund", "amount_cents": amount, "ref_tx_id": ref}


def reasons(result):
    return sorted((d["tx_id"], d["reason"]) for d in result["discrepancies"])


def run_cli(events, expected, tolerance):
    payload = {"events": events, "expected_total_cents": expected, "tolerance_cents": tolerance}
    proc = subprocess.run([sys.executable, "-B", os.path.join(ROOT, "py", "reconciler.py")],
                          input=json.dumps(payload), stdout=subprocess.PIPE,
                          stderr=subprocess.PIPE, text=True, cwd=ROOT, check=True)
    return json.loads(proc.stdout)
`;

const publicTestPy = `${testHeaderPy}

class PublicReconcileTest(unittest.TestCase):
    def test_exact_duplicate_counts_once(self):
        r = reconcile_batch([ch("c1", 500), ch("c1", 500)], 500, 0)
        self.assertEqual((r["settled_total_cents"], r["delta_cents"], r["discrepancies"], r["balanced"]),
                         (500, 0, [], True))
    def test_refund_before_charge_is_matched(self):
        r = reconcile_batch([rf("r1", 200, "c1"), ch("c1", 500)], 300, 0)
        self.assertEqual((r["settled_total_cents"], r["discrepancies"], r["balanced"]), (300, [], True))
    def test_conflicting_duplicate_is_reported(self):
        r = reconcile_batch([ch("c1", 400), ch("c1", 900)], 400, 0)
        self.assertEqual(r["settled_total_cents"], 400)
        self.assertEqual(r["discrepancies"], [{"tx_id": "c1", "reason": "conflict"}])
        self.assertFalse(r["balanced"])
    def test_unmatched_refund_is_reported(self):
        r = reconcile_batch([ch("c1", 1000), rf("r1", 250, "nope")], 1000, 0)
        self.assertEqual(r["discrepancies"], [{"tx_id": "r1", "reason": "unmatched_refund"}])
        self.assertFalse(r["balanced"])
    def test_tolerance_boundary_is_inclusive(self):
        self.assertTrue(reconcile_batch([ch("c1", 1000)], 950, 50)["balanced"])
    def test_cli_round_trip(self):
        self.assertEqual(run_cli([ch("c1", 750)], 750, 0)["settled_total_cents"], 750)


if __name__ == "__main__":
    unittest.main()
`;

const hiddenTestPy = `${testHeaderPy}

class HiddenReconcileTest(unittest.TestCase):
    def test_result_shape(self):
        r = reconcile_batch([ch("c1", 10)], 10, 0)
        self.assertEqual(sorted(r), ["balanced", "delta_cents", "discrepancies",
                                     "expected_total_cents", "settled_total_cents"])
        self.assertIs(r["balanced"], True)
    def test_empty_batch_balances(self):
        r = reconcile_batch([], 0, 0)
        self.assertEqual((r["settled_total_cents"], r["delta_cents"], r["discrepancies"]), (0, 0, []))
        self.assertTrue(r["balanced"])
    def test_exact_duplicates_count_once(self):
        events = [ch("c1", 900), ch("c1", 900), rf("r1", 150, "c1"), rf("r1", 150, "c1")]
        r = reconcile_batch(events, 750, 0)
        self.assertEqual((r["settled_total_cents"], r["discrepancies"], r["balanced"]), (750, [], True))
    def test_conflict_on_amount_keeps_first_record(self):
        r = reconcile_batch([ch("c1", 300), ch("c1", 500)], 300, 0)
        self.assertEqual(r["settled_total_cents"], 300)
        self.assertEqual(reasons(r), [("c1", "conflict")])
        self.assertFalse(r["balanced"])
    def test_conflict_on_kind_is_reported(self):
        r = reconcile_batch([ch("x1", 200), rf("x1", 200, "c1"), ch("c1", 200)], 400, 0)
        self.assertEqual((r["settled_total_cents"], reasons(r)), (400, [("x1", "conflict")]))
    def test_repeat_of_first_record_adds_no_extra_conflict(self):
        r = reconcile_batch([ch("c1", 400), ch("c1", 900), ch("c1", 400)], 400, 0)
        self.assertEqual((r["settled_total_cents"], reasons(r)), (400, [("c1", "conflict")]))
    def test_refunds_before_their_charges_are_matched(self):
        events = [rf("r1", 100, "c2"), ch("c1", 500), rf("r2", 50, "c1"), ch("c2", 250)]
        r = reconcile_batch(events, 600, 0)
        self.assertEqual((r["settled_total_cents"], r["discrepancies"], r["balanced"]), (600, [], True))
    def test_refund_referencing_a_refund_is_unmatched(self):
        r = reconcile_batch([ch("c1", 500), rf("r1", 100, "c1"), rf("r2", 40, "r1")], 400, 0)
        self.assertEqual((r["settled_total_cents"], reasons(r)), (400, [("r2", "unmatched_refund")]))
    def test_refund_without_reference_is_unmatched(self):
        events = [ch("c1", 500), {"tx_id": "r1", "kind": "refund", "amount_cents": 100}]
        r = reconcile_batch(events, 500, 0)
        self.assertEqual((r["settled_total_cents"], reasons(r)), (500, [("r1", "unmatched_refund")]))
    def test_tolerance_boundary_both_directions(self):
        events = [ch("c1", 1000)]
        self.assertTrue(reconcile_batch(events, 950, 50)["balanced"])
        self.assertTrue(reconcile_batch(events, 1050, 50)["balanced"])
        beyond = reconcile_batch(events, 949, 50)
        self.assertEqual((beyond["delta_cents"], beyond["balanced"]), (51, False))
    def test_discrepancies_override_tolerance(self):
        r = reconcile_batch([ch("c1", 1000), rf("r1", 5, "ghost")], 1000, 500)
        self.assertEqual(r["delta_cents"], 0)
        self.assertEqual(reasons(r), [("r1", "unmatched_refund")])
        self.assertFalse(r["balanced"])
    def test_cli_matches_library_result(self):
        events = [rf("r1", 250, "c1"), ch("c1", 1000), ch("c1", 1000)]
        self.assertEqual(run_cli(events, 750, 0), reconcile_batch(events, 750, 0))


if __name__ == "__main__":
    unittest.main()
`;

export const FA03_FILES = {
  'py/reconciler.py': buggyPy,
  'tests/test_reconciler.py': publicTestPy,
};

export const FA03_TASK = {
  taskId: 'fa-03',
  stage: 1,
  dependsOn: [],
  language: 'python',
  ownedFiles: ['py/reconciler.py'],
  publicTestFiles: ['tests/test_reconciler.py'],
  publicVerifyCmd: 'python -B -X utf8 -m unittest tests/test_reconciler.py',
  hiddenTests: { 'tests/hidden_reconciler.py': hiddenTestPy },
  hiddenVerifyCmd: 'python -B -X utf8 -m unittest tests/hidden_reconciler.py',
  summary:
    'Fix duplicate conflict detection, out-of-order refund-before-charge matching, and tolerance boundary',
  prompt: `reconcile_batch() in py/reconciler.py mis-reconciles payment batches.

Repair py/reconciler.py only (never edit a test file):
1. Duplicate tx_id values are skipped even when kind or amount_cents differ. An exact duplicate must still count once, but a conflicting duplicate must add {"tx_id": tx_id, "reason": "conflict"} to discrepancies and must not be counted twice (the first record wins).
2. Refunds are matched during the scan, so a refund listed before its charge is reported as unmatched_refund. Collect all charges first, then match every refund by ref_tx_id; an unmatched refund (unknown ref, non-charge ref, or missing ref) adds {"tx_id": tx_id, "reason": "unmatched_refund"}.
3. The tolerance check uses strict "<"; the contract is abs(settled_total_cents - expected_total_cents) <= tolerance_cents, and balanced also requires an empty discrepancies list.
Keep the stdin/stdout JSON CLI working, then run: python -B -X utf8 -m unittest tests/test_reconciler.py`,
  applyReferenceFix(workdir) {
    const target = join(workdir, 'py', 'reconciler.py');
    mkdirSync(dirname(target), { recursive: true });
    writeFileSync(target, referenceFixPy, 'utf8');
    return ['py/reconciler.py'];
  },
};
