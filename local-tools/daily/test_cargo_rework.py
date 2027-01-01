"""Deterministic unit, security, and closed-loop rework tests for daily cargo-v1."""

import hashlib
import importlib.util
import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest


HERE = Path(__file__).resolve().parent


def _load_local(name):
    spec = importlib.util.spec_from_file_location(name, HERE / f'{name}.py')
    mod = importlib.util.module_from_spec(spec)
    sys.modules[name] = mod
    spec.loader.exec_module(mod)
    return mod


def _load_judge():
    env_path = os.environ.get('SYNOE_LYDI_JUDGE')
    candidates = []
    if env_path:
        candidates.append(Path(env_path))
    local_app = os.environ.get('LOCALAPPDATA')
    if local_app:
        candidates.append(Path(local_app) / 'Programs' / 'Synoe' / 'Daily-1311' / 'judge.py')
    for path in candidates:
        if path.is_file():
            spec = importlib.util.spec_from_file_location('lydi_judge', path)
            mod = importlib.util.module_from_spec(spec)
            spec.loader.exec_module(mod)
            return mod
    return None


def _adjudicate_review(review_dir, job_id, judge_mod):
    if judge_mod is not None:
        result = judge_mod.adjudicate(review_dir, job_id)
    else:
        trusted = json.loads((review_dir / 'trusted' / f'{job_id}.json').read_bytes())
        cand_raw = (review_dir / 'candidates' / f'{job_id}.json').read_bytes()
        orac_raw = (review_dir / 'oracle' / f'{job_id}.json').read_bytes()
        cand = json.loads(cand_raw)
        orac = json.loads(orac_raw)
        if trusted['policy'] == 'cargo-v1':
            ok = cand.get('state') == 'passed' and cand == orac
        else:
            ok = cand == orac
        if ok:
            decision, reason = 'accepted', 'verified'
        elif trusted['attempt'] < 3 and trusted['used'] < trusted['budget']:
            decision, reason = 'returned', 'verification failed'
        else:
            decision, reason = 'manual', 'retry limit reached'
        digest = hashlib.sha256(cand_raw)
        digest.update(orac_raw)
        digest.update(decision.encode('ascii'))
        result = dict(binding=trusted, decision=decision,
                      proof=digest.hexdigest(), reason=reason)
    dec_dir = review_dir / 'decisions'
    dec_dir.mkdir(parents=True, exist_ok=True)
    (dec_dir / f'{job_id}.json').write_bytes(
        json.dumps(result, sort_keys=True, separators=(',', ':')).encode('ascii')
    )
    return result


def _init_git_repo(repo_dir, files):
    repo_dir.mkdir(parents=True, exist_ok=True)
    for rel, content in files.items():
        dest = repo_dir / Path(*rel.split('/'))
        dest.parent.mkdir(parents=True, exist_ok=True)
        dest.write_text(content, encoding='utf-8')
    git = ['git', '-C', str(repo_dir), '-c', 'user.name=Test', '-c', 'user.email=test@local',
           '-c', 'core.autocrlf=false']
    for args in (['init', '--template='], ['add', '--', *sorted(files.keys())],
                 ['commit', '-m', 'init']):
        subprocess.run(git + args, check=True, stdin=subprocess.DEVNULL,
                       stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
    out = subprocess.run(git + ['rev-parse', 'HEAD'], check=True,
                         stdout=subprocess.PIPE, stderr=subprocess.PIPE)
    return out.stdout.decode('ascii').strip()


def _clone_worktree(lab_dir, wt_dir):
    subprocess.run(['git', 'clone', '--quiet', '--no-hardlinks', str(lab_dir), str(wt_dir)],
                   check=True, stdin=subprocess.DEVNULL,
                   stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)


def _write_mock_ortu(ortu_dir):
    src = ortu_dir / 'src'
    src.mkdir(parents=True, exist_ok=True)
    (src / '__init__.py').write_text('', encoding='utf-8')
    code = '''from dataclasses import dataclass
import hashlib, json
from pathlib import Path

@dataclass
class FormalizeResult:
    md_path: Path
    json_path: Path
    manifest_path: Path
    created: bool
    skipped_existing: bool
    version_index: int
    source_sha256: str
    previous_sha256: str | None
    payload: dict

def formalize_report(report_path, out_dir, project, legacy_id=None,
                     target_version=None, *, family=None, repo_root=None):
    raw = Path(report_path).read_bytes()
    sha = hashlib.sha256(raw).hexdigest()
    out = Path(out_dir)
    out.mkdir(parents=True, exist_ok=True)
    manifest_path = out / "manifest.json"
    manifest = json.loads(manifest_path.read_text(encoding="utf-8")) if manifest_path.is_file() else {"sources": {}}
    rel = str(Path(report_path).resolve().relative_to(Path(repo_root).resolve())).replace("\\\\", "/")
    hist = manifest["sources"].get(rel, [])
    ver = len(hist) + 1
    prev = hist[-1]["sha256"] if hist else None
    payload = {
        "source": {"path": rel, "sha256": sha, "version_index": ver, "previous_sha256": prev},
        "summary": {"remediation_count": 1, "redacted_count": 0},
        "remediation_items": [{
            "original_id": "CV1-01", "priority": "P1", "title": "Fix Cargo failure",
            "scope": "`src/lib.rs`", "trigger_steps": "cargo test",
            "actual_result": "failed", "expected_result": "pass",
            "acceptance_criteria": "all tests pass"
        }],
        "verification_checklist": [{"original_id": "CV1-01", "check_focus": "re-run cargo test"}]
    }
    md_path = out / f"draft-v{ver}.md"
    json_path = out / f"draft-v{ver}.json"
    md_path.write_text("# Draft\\n", encoding="utf-8")
    json_path.write_text(json.dumps(payload, ensure_ascii=False), encoding="utf-8")
    hist.append({"version_index": ver, "sha256": sha, "previous_sha256": prev})
    manifest["sources"][rel] = hist
    manifest_path.write_text(json.dumps(manifest, ensure_ascii=False), encoding="utf-8")
    return FormalizeResult(md_path, json_path, manifest_path, True, False, ver, sha, prev, payload)
'''
    (src / 'formalizer.py').write_text(code, encoding='utf-8')


class FakeCargoPhase:
    def __init__(self, wt_root, model, attempts_plan):
        self.wt_root = wt_root
        self.model = model
        self.attempts_plan = list(attempts_plan)
        self.briefs = []

    def run(self, folder, binary, model, limit, brief, cargo_spec=None):
        idx = len(self.briefs)
        self.briefs.append(brief)
        job_id, tokens, files_to_write = self.attempts_plan[idx]
        lab = folder / 'lab'
        seed = {'API.md': brief}
        if cargo_spec:
            seed.update(cargo_spec['templateFiles'])
        _init_git_repo(lab, seed)
        wt = self.wt_root / job_id
        _clone_worktree(lab, wt)
        for rel, content in files_to_write.items():
            dest = wt / Path(*rel.split('/'))
            dest.parent.mkdir(parents=True, exist_ok=True)
            dest.write_text(content, encoding='utf-8')
        owned = sorted((cargo_spec or {}).get('writableFiles') or ['report.json'])
        phase_data = {
            'costTier': 'free_pool',
            'status': 'completed',
            'usageComplete': True,
            'plannerModel': self.model,
            'totalTokensUsed': tokens,
            'tasks': [{
                'receipt': {
                    'status': 'completed',
                    'model': self.model,
                    'jobId': job_id,
                    'worktreePath': str(wt),
                    'ownedFiles': owned,
                }
            }],
        }
        (folder / 'phase.json').write_text(json.dumps(phase_data), encoding='utf-8')
        return phase_data


class DailyCargoReworkTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.host = _load_local('host')
        cls.phase = _load_local('phase')
        cls.verify = _load_local('verify')
        cls.rework = _load_local('rework')
        cls.drive = _load_local('drive')
        cls.judge = _load_judge()

    def test_host_request_parsing(self):
        with tempfile.TemporaryDirectory() as tmp:
            inbox = Path(tmp)
            uid = '01234567-89ab-cdef-0123-456789abcdef'
            p1 = inbox / f's-sess1--{uid}.json'
            p1.write_text(json.dumps({'session': 'sess1', 'id': uid, 'action': 'contract-check'}))
            req, task = self.host.request(p1)
            self.assertEqual(req['action'], 'contract-check')
            self.assertEqual(task, 'daily-0123456789abcdef0123456789abcdef')

            p1.write_text(json.dumps({'session': 'sess1', 'id': uid,
                                      'action': 'contract-check', 'spec': 'x'}))
            self.assertIsNone(self.host.request(p1))

            p1.write_text(json.dumps({'session': 'sess1', 'id': uid,
                                      'action': 'cargo-check', 'spec': 'adder_v1'}))
            req2, _ = self.host.request(p1)
            self.assertEqual(req2['spec'], 'adder_v1')

            p1.write_text(json.dumps({'session': 'sess1', 'id': uid,
                                      'action': 'cargo-check', 'spec': '../escape'}))
            self.assertIsNone(self.host.request(p1))

    def test_phase_cargo_spec_validation(self):
        good = {
            'templateFiles': {'Cargo.toml': '[package]\nname="x"\n', 'src/lib.rs': ''},
            'writableFiles': ['src/lib.rs'],
        }
        templates, writable, criteria = self.phase.validate_cargo_spec(good)
        self.assertIn('Cargo.toml', templates)
        self.assertEqual(writable, ['src/lib.rs'])
        self.assertTrue(criteria)

        for bad_writable in (['Cargo.toml'], ['build.rs'], ['tests/t.rs'], ['../a.rs']):
            with self.assertRaises(ValueError):
                self.phase.validate_cargo_spec({
                    'templateFiles': {'Cargo.toml': '[package]\n'},
                    'writableFiles': bad_writable,
                })
        with self.assertRaises(ValueError):
            self.phase.validate_cargo_spec({
                'templateFiles': {'Cargo.toml': '[package]\n', 'tests/hidden.rs': ''},
                'writableFiles': ['src/lib.rs'],
            })

    def test_mapping_v1_backward_compatibility(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp) / 'root'
            wt_root = Path(tmp) / 'wts'
            root.mkdir()
            wt_root.mkdir()
            uid = '11111111-2222-3333-4444-555555555555'
            oracle = {'submit': 'soma->axon', 'verdict': 'lydi->axon'}
            fake_bin = Path(tmp) / 'axon.exe'
            fake_bin.write_bytes(b'axon-stub')
            sha = hashlib.sha256(b'axon-stub').hexdigest()
            config = {
                'binary': str(fake_bin), 'sha256': sha,
                'model': 'test-free-model', 'budget': 32000,
                'localOnly': True, 'brief': 'Write report.json',
                'oracle': oracle,
            }
            job_id = 'job_0000000000000001'
            fake_phase = FakeCargoPhase(wt_root, 'test-free-model', [
                (job_id, 1200, {'report.json': json.dumps(oracle)}),
            ])
            orig_report = self.verify._report
            self.verify._report = lambda f, r, w=None: orig_report(f, r, wt_root)
            try:
                req = {'session': 's1', 'id': uid, 'action': 'contract-check'}
                events = []
                st1 = self.drive.advance(root, req, config, fake_phase, self.verify,
                                         lambda *a: events.append(a))
                self.assertEqual(st1, 'pending')
                _adjudicate_review(root / 'review', job_id, self.judge)
                st2 = self.drive.advance(root, req, config, fake_phase, self.verify,
                                         lambda *a: events.append(a))
                self.assertEqual(st2, 'done')
            finally:
                self.verify._report = orig_report

    def test_cargo_v1_security_boundaries(self):
        with tempfile.TemporaryDirectory() as tmp:
            base = Path(tmp)
            wt_root = base / 'wts'
            wt_root.mkdir()
            spec = {
                'templateFiles': {'Cargo.toml': '[package]\nname="demo"\nversion="0.1.0"\n',
                                  'src/lib.rs': 'pub fn f() -> i32 { 0 }\n'},
                'writableFiles': ['src/lib.rs'],
            }
            folder = base / 'attempt1'
            lab = folder / 'lab'
            _init_git_repo(lab, {'API.md': 'spec', **spec['templateFiles']})

            for idx, bad_edit in enumerate([
                {'Cargo.toml': '[package]\nname="tampered"\n'},
                {'build.rs': 'fn main() {}\n'},
                {'src/lib.rs': 'pub fn f() -> &\'static str { include_str ! ("../API.md") }\n'},
                {'src/lib.rs': '#[cfg_attr(test, path = "../API.md")] mod m;\n'},
            ]):
                wt = wt_root / f'wt_{idx}'
                _clone_worktree(lab, wt)
                for rel, content in bad_edit.items():
                    (wt / Path(*rel.split('/'))).write_text(content, encoding='utf-8')
                with self.assertRaises(ValueError):
                    self.verify._cargo_files(folder, {'worktreePath': str(wt)}, spec, wt_root)

            raw_log = (
                'error: test failed\n'
                '--> tests/blind_oracle.rs:14:9\n'
                "thread 'blind_case' panicked at tests\\blind_oracle.rs:14:9:\n"
                '仅供验收 PRIVATE_ORACLE_SECRET_7788\n'
                'test blind_case ... FAILED\n'
                'error: test failed, to rerun pass `--test blind_oracle`\n'
            )
            cleaned = self.verify._sanitize_log(raw_log, base)
            self.assertNotIn('PRIVATE_ORACLE_SECRET_7788', cleaned)
            self.assertNotIn('blind_oracle', cleaned)
            self.assertIn('test blind_case ... FAILED', cleaned)

    def test_cargo_v1_ortu_three_attempt_rework_loop(self):
        with tempfile.TemporaryDirectory() as tmp:
            base_tmp = Path(tmp)
            root = base_tmp / 'daily_root'
            wt_root = base_tmp / 'worktrees'
            locks = base_tmp / 'locks'
            runner_script = base_tmp / 'fake_guard.py'
            root.mkdir()
            wt_root.mkdir()

            real_ortu = Path(os.environ.get('SYNOE_ORTU_ROOT', r'D:\Synoe\Ortu'))
            if (real_ortu / 'src' / 'formalizer.py').is_file():
                ortu_dir = real_ortu
            else:
                ortu_dir = base_tmp / 'mock_ortu'
                _write_mock_ortu(ortu_dir)

            runner_script.write_text(
                'import pathlib, sys\n'
                'locks, crate, logf, *args = sys.argv[1:]\n'
                'code = (pathlib.Path(crate) / "src" / "lib.rs").read_text(encoding="utf-8")\n'
                'blind = (pathlib.Path(crate) / "tests" / "blind.rs").read_text(encoding="utf-8")\n'
                'assert "SECRET_BLIND_VALUE_42" in blind\n'
                'if args[0] == "test" and "42" not in code:\n'
                '    pathlib.Path(logf).write_text(\n'
                '        "仅供验收 SECRET_BLIND_VALUE_42\\n"\n'
                '        "--> tests/blind.rs:9:5\\n"\n'
                '        "test blind_answer ... FAILED\\n",\n'
                '        encoding="utf-8",\n'
                '    )\n'
                '    raise SystemExit(1)\n'
                'pathlib.Path(logf).write_text("ok\\n", encoding="utf-8")\n',
                encoding='utf-8',
            )

            cargo_spec = {
                'project': 'Axon',
                'brief': 'Implement answer() -> i32 in src/lib.rs.',
                'templateFiles': {
                    'Cargo.toml': '[package]\nname = "demo"\nversion = "0.1.0"\nedition = "2021"\n',
                    'src/lib.rs': 'pub fn answer() -> i32 { 0 }\n',
                },
                'writableFiles': ['src/lib.rs'],
                'acceptanceTests': {
                    'tests/blind.rs': '// 仅供验收 SECRET_BLIND_VALUE_42\n#[test] fn t() {}\n',
                },
                'runnerCommand': [sys.executable, '-I', '-B', str(runner_script)],
            }
            config = {
                'binary': str(runner_script),
                'sha256': hashlib.sha256(runner_script.read_bytes()).hexdigest(),
                'model': 'workbuddy/deepseek-v4.1-flash',
                'budget': 32000,
                'localOnly': True,
                'ortu': str(ortu_dir),
                'locks': str(locks),
                'worktreesRoot': str(wt_root),
                'cargo': cargo_spec,
            }
            fake_phase = FakeCargoPhase(wt_root, config['model'], [
                ('job_1000000000000001', 4000, {'src/lib.rs': 'pub fn answer() -> i32 { 1 }\n'}),
                ('job_1000000000000002', 4500, {'src/lib.rs': 'pub fn answer() -> i32 { 2 }\n'}),
                ('job_1000000000000003', 5000, {'src/lib.rs': 'pub fn answer() -> i32 { 42 }\n'}),
            ])
            uid = 'aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee'
            req = {'session': 'rework-sess', 'id': uid, 'action': 'cargo-check'}
            events = []

            st = self.drive.advance(root, req, config, fake_phase, self.verify,
                                    lambda *a: events.append(a))
            self.assertEqual(st, 'pending')
            dec1 = _adjudicate_review(root / 'review', 'job_1000000000000001', self.judge)
            self.assertEqual(dec1['decision'], 'returned')

            st = self.drive.advance(root, req, config, fake_phase, self.verify,
                                    lambda *a: events.append(a))
            self.assertEqual(st, 'pending')
            dec2 = _adjudicate_review(root / 'review', 'job_1000000000000002', self.judge)
            self.assertEqual(dec2['decision'], 'returned')

            st = self.drive.advance(root, req, config, fake_phase, self.verify,
                                    lambda *a: events.append(a))
            self.assertEqual(st, 'pending')
            dec3 = _adjudicate_review(root / 'review', 'job_1000000000000003', self.judge)
            self.assertEqual(dec3['decision'], 'accepted')

            st = self.drive.advance(root, req, config, fake_phase, self.verify,
                                    lambda *a: events.append(a))
            self.assertEqual(st, 'done')

            self.assertEqual(len(fake_phase.briefs), 3)
            self.assertIn('Ortu 自动返工整改单（草稿 v1）', fake_phase.briefs[1])
            self.assertIn('Ortu 自动返工整改单（草稿 v2）', fake_phase.briefs[2])
            for b in fake_phase.briefs:
                self.assertNotIn('SECRET_BLIND_VALUE_42', b)

            task_dir = root / 'runs' / ('daily-' + uid.replace('-', ''))
            r1 = json.loads((task_dir / '1' / 'ortu_rework.json').read_text(encoding='utf-8'))
            r2 = json.loads((task_dir / '2' / 'ortu_rework.json').read_text(encoding='utf-8'))
            self.assertEqual(r1['version_index'], 1)
            self.assertIsNone(r1['previous_sha256'])
            self.assertEqual(r2['version_index'], 2)
            self.assertEqual(r2['previous_sha256'], r1['source_sha256'])
            self.assertIn('1', (task_dir / '2' / 'lab' / 'src' / 'lib.rs').read_text(encoding='utf-8'))
            self.assertIn('2', (task_dir / '3' / 'lab' / 'src' / 'lib.rs').read_text(encoding='utf-8'))

            leftovers = list(Path(tempfile.gettempdir()).glob('synoe-cv1-*'))
            self.assertEqual(leftovers, [])

    def test_budget_guard_fails_closed_below_5000_tokens(self):
        with tempfile.TemporaryDirectory() as tmp:
            base_tmp = Path(tmp)
            root = base_tmp / 'daily_root'
            wt_root = base_tmp / 'worktrees'
            runner_script = base_tmp / 'fail_guard.py'
            root.mkdir()
            wt_root.mkdir()
            runner_script.write_text(
                'import pathlib, sys\n'
                'pathlib.Path(sys.argv[3]).write_text("test x ... FAILED\\n", encoding="utf-8")\n'
                'raise SystemExit(1)\n',
                encoding='utf-8',
            )
            cargo_spec = {
                'brief': 'Implement x()',
                'templateFiles': {'Cargo.toml': '[package]\nname="d"\nversion="0.1.0"\n',
                                  'src/lib.rs': ''},
                'writableFiles': ['src/lib.rs'],
                'runnerCommand': [sys.executable, '-I', '-B', str(runner_script)],
            }
            config = {
                'binary': str(runner_script),
                'sha256': hashlib.sha256(runner_script.read_bytes()).hexdigest(),
                'model': 'workbuddy/deepseek-v4.1-flash',
                'budget': 32000,
                'localOnly': True,
                'locks': str(base_tmp / 'locks'),
                'worktreesRoot': str(wt_root),
                'cargo': cargo_spec,
            }
            fake_phase = FakeCargoPhase(wt_root, config['model'], [
                ('job_2000000000000001', 27500, {'src/lib.rs': 'pub fn x() {}\n'}),
            ])
            uid = '99999999-8888-7777-6666-555555555555'
            req = {'session': 'budget-sess', 'id': uid, 'action': 'cargo-check'}
            st1 = self.drive.advance(root, req, config, fake_phase, self.verify, lambda *a: None)
            self.assertEqual(st1, 'pending')
            _adjudicate_review(root / 'review', 'job_2000000000000001', self.judge)
            st2 = self.drive.advance(root, req, config, fake_phase, self.verify, lambda *a: None)
            self.assertEqual(st2, 'manual')
            self.assertEqual(len(fake_phase.briefs), 1)


if __name__ == '__main__':
    unittest.main()
