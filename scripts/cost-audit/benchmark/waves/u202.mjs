import { writeFileSync } from 'node:fs';
import path from 'node:path';

const buggyPy = `import math


def detect_anomalies(points, z_threshold=2.0):
    if len(points) < 2:
        return []
    values = [p["value"] for p in points]
    mean = sum(values) / len(values)
    variance = sum((v - mean) ** 2 for v in values) / len(values)
    stddev = math.sqrt(variance)
    anomalies = []
    for p in points:
        z = (p["value"] - mean) / stddev
        if z > z_threshold:
            anomalies.append({"ts": p["ts"], "value": p["value"], "z": round(z, 3)})
    return sorted(anomalies, key=lambda item: item["ts"])
`;

const fixedPy = `import math


def detect_anomalies(points, z_threshold=2.0):
    if len(points) < 2:
        return []
    values = [p["value"] for p in points]
    mean = sum(values) / len(values)
    variance = sum((v - mean) ** 2 for v in values) / len(values)
    stddev = math.sqrt(variance)
    if stddev == 0:
        return []
    anomalies = []
    for p in points:
        z = abs(p["value"] - mean) / stddev
        if z >= z_threshold:
            anomalies.append({"ts": p["ts"], "value": p["value"], "z": round(z, 3)})
    return sorted(anomalies, key=lambda item: item["ts"])
`;

const publicTestPy = `import unittest
from py.anomaly import detect_anomalies


class TestAnomaly(unittest.TestCase):
    def test_positive_spike(self):
        pts = [{"ts": i, "value": 10.0} for i in range(1, 10)] + [{"ts": 10, "value": 50.0}]
        res = detect_anomalies(pts, 2.0)
        self.assertEqual(len(res), 1)
        self.assertEqual(res[0]["ts"], 10)
        self.assertEqual(res[0]["z"], 3.0)

    def test_short_series(self):
        self.assertEqual(detect_anomalies([], 2.0), [])
        self.assertEqual(detect_anomalies([{"ts": 1, "value": 5.0}], 2.0), [])

    def test_flat_series_and_negative_drop(self):
        flat = [{"ts": 1, "value": 4.0}, {"ts": 2, "value": 4.0}, {"ts": 3, "value": 4.0}]
        self.assertEqual(detect_anomalies(flat, 2.0), [])
        drop = [{"ts": 1, "value": 10.0}, {"ts": 2, "value": 10.0}, {"ts": 3, "value": 10.0}, {"ts": 4, "value": 10.0}, {"ts": 5, "value": 0.0}]
        self.assertEqual(detect_anomalies(drop, 2.0), [{"ts": 5, "value": 0.0, "z": 2.0}])
`;

const hiddenTestPy = `import unittest
from py.anomaly import detect_anomalies


class TestHiddenAnomaly(unittest.TestCase):
    def test_zero_variance(self):
        pts = [{"ts": i, "value": -7.5} for i in range(5)]
        self.assertEqual(detect_anomalies(pts, 0.5), [])

    def test_inclusive_boundary_and_sort(self):
        pts = [{"ts": 30, "value": 2.0}, {"ts": 10, "value": 0.0}]
        self.assertEqual(
            detect_anomalies(pts, 1.0),
            [{"ts": 10, "value": 0.0, "z": 1.0}, {"ts": 30, "value": 2.0, "z": 1.0}],
        )

    def test_two_sided_rounding_and_order(self):
        pts = [
            {"ts": 40, "value": 1.0},
            {"ts": 20, "value": 5.0},
            {"ts": 10, "value": 1.0},
            {"ts": 30, "value": 1.0},
        ]
        self.assertEqual(detect_anomalies(pts, 1.7), [{"ts": 20, "value": 5.0, "z": 1.732}])
        drop = [
            {"ts": 50, "value": 10.0},
            {"ts": 10, "value": 0.0},
            {"ts": 30, "value": 10.0},
            {"ts": 20, "value": 10.0},
            {"ts": 40, "value": 10.0},
        ]
        self.assertEqual(detect_anomalies(drop, 2.0), [{"ts": 10, "value": 0.0, "z": 2.0}])
`;

const LOW_HINT_PROMPT = `Mini Time-Series Metrics & Alerting Engine (Python 3).
Symptom: \`tests/test_anomaly.py\` fails on constant series, downward spikes, and threshold boundary cases.

Files:
- py/anomaly.py
- tests/test_anomaly.py

Contract for \`detect_anomalies(points, z_threshold=2.0)\` in \`py/anomaly.py\`:
- Each point is \`{"ts": int, "value": float}\`. Fewer than 2 points returns \`[]\`.
- Compute mean and population standard deviation \`sqrt(sum((v - mean)^2) / n)\`; if stddev is 0, return \`[]\`.
- Compute two-sided z-score \`abs(value - mean) / stddev\`.
- Return \`[{"ts": p["ts"], "value": p["value"], "z": round(z, 3)}]\` for points with \`z >= z_threshold\`, sorted ascending by \`ts\`.

Only edit \`py/anomaly.py\` and verify with \`python -B -X utf8 -m unittest tests/test_anomaly.py\`.`;

export const U202_FILES = {
  'py/anomaly.py': buggyPy,
  'tests/test_anomaly.py': publicTestPy,
};

export const U202_TASK = {
  taskId: 'u2-02',
  stage: 1,
  dependsOn: [],
  language: 'python',
  ownedFiles: ['py/anomaly.py'],
  publicTestFiles: ['tests/test_anomaly.py'],
  publicVerifyCmd: 'python -B -X utf8 -m unittest tests/test_anomaly.py',
  hiddenTests: { 'tests/hidden_anomaly.py': hiddenTestPy },
  hiddenVerifyCmd: 'python -B -X utf8 -m unittest tests/hidden_anomaly.py',
  summary: 'Fix z-score zero-variance safety, two-sided abs() detection, and inclusive threshold boundary',
  prompt: LOW_HINT_PROMPT,
  applyReferenceFix(workdir) {
    writeFileSync(path.join(workdir, 'py/anomaly.py'), fixedPy, 'utf8');
  },
};
