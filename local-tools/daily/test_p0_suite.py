"""Unit and security tests for P0 direct-writer dispatch, hot specs, metrics, and real-repo bundles."""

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


def _load(name):
    spec = importlib.util.spec_from_file_location(name, HERE / f'{name}.py')
    mod = importlib.util.module_from_spec(spec)
    sys.modules[name] = mod
    spec.loader.exec_module(mod)
    return mod


def _init_repo(repo_dir, files):
    repo_dir.mkdir(parents=True, exist_ok=True)
    for rel, content in files.items():
        dest = repo_dir / Path(*rel.split('/'))
        dest.parent.mkdir(parents=True, exist_ok=True)
        dest.write_bytes(content.encode('utf-8'))
    git = ['git', '-C', str(repo_dir), '-c', 'user.name=Test', '-c', 'user.email=test@local',
           '-c', 'core.autocrlf=false']
    for args in (['init', '--template='], ['add', '--', *sorted(files.keys())],
                 ['commit', '-m', 'init']):
        subprocess.run(git + args, check=True, stdin=subprocess.DEVNULL,
                       stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
    return subprocess.check_output(git + ['rev-parse', 'HEAD'], text=True).strip()


class FakeDirectRepoPhase:
    def __init__(self, phase_mod, wt_root, model, attempts_plan):
        self.phase_mod = phase_mod
        self.wt_root = wt_root
        self.model = model
        self.attempts_plan = list(attempts_plan)
        self.briefs = []
        self.skip_flags = []

    def run(self, folder, binary, model, limit, brief, cargo_spec=None, config=None):
        idx = len(self.briefs)
        self.briefs.append(brief)
        skip = self.phase_mod.should_skip_planner(cargo_spec)
        self.skip_flags.append(skip)
        entry = self.attempts_plan[idx]
        job_id, tokens, files_to_write = entry[:3]
        extra = entry[3] if len(entry) > 3 else {}
        lab = folder / 'lab'
        env = dict(os.environ, GIT_CONFIG_NOSYSTEM='1', GIT_CONFIG_GLOBAL=os.devnull,
                   GIT_TERMINAL_PROMPT='0', GIT_ALLOW_PROTOCOL='')
        self.phase_mod._repository(lab, brief, env, cargo_spec=cargo_spec, config=config)
        wt = self.wt_root / job_id
        subprocess.run(['git', '-c', 'core.autocrlf=false', 'clone', '--quiet', '--no-hardlinks', str(lab), str(wt)],
                       check=True, stdin=subprocess.DEVNULL,
                       stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
        for rel, content in files_to_write.items():
            dest = wt / Path(*rel.split('/'))
            dest.parent.mkdir(parents=True, exist_ok=True)
            dest.write_bytes(content.encode('utf-8'))
        owned = sorted((cargo_spec or {}).get('writableFiles') or ['report.json'])
        phase_data = {
            'costTier': 'free_pool',
            'status': extra.get('status', 'completed'),
            'usageComplete': True,
            'planningMode': 'provided' if skip else 'axon',
            'totalTokensUsed': tokens,
            'dispatchElapsedMs': 420,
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
        if not skip:
            phase_data['plannerModel'] = self.model
            phase_data['plannerTokensUsed'] = 1800
        if 'terminationReason' in extra:
            phase_data['terminationReason'] = extra['terminationReason']
        (folder / 'phase.json').write_text(json.dumps(phase_data), encoding='utf-8')
        return phase_data


class P0SuiteTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.specs = _load('specs')
        cls.phase = _load('phase')
        cls.verify = _load('verify')
        cls.drive = _load('drive')
        cls.rework_tests = _load('test_cargo_rework')

    def test_skip_planner_heuristic_and_overrides(self):
        self.assertTrue(self.phase.should_skip_planner({'writableFiles': ['src/a.py']}))
        self.assertTrue(self.phase.should_skip_planner({'writableFiles': ['src/a.py', 'src/b.py']}))
        self.assertFalse(self.phase.should_skip_planner({'writableFiles': ['a.py', 'b.py', 'c.py']}))
        self.assertFalse(self.phase.should_skip_planner({'writableFiles': ['a.py'], 'usePlanner': True}))
        self.assertTrue(self.phase.should_skip_planner({'writableFiles': ['a.py', 'b.py', 'c.py'], 'skipPlanner': True}))

    def test_hot_spec_loader_and_missing_spec_error_code(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp) / 'daily_state'
            specs_dir = Path(tmp) / 'hot_specs'
            root.mkdir()
            specs_dir.mkdir()
            cfg = {'model': 'workbuddy/deepseek-v4.1-flash', 'budget': 32000,
                   'specsDir': str(specs_dir), 'binary': __file__}
            events = []
            uid1 = '11111111-1111-1111-1111-111111111111'
            st = self.drive.advance(
                root, {'session': 's1', 'id': uid1, 'action': 'cargo-check', 'spec': 'missing_v1'},
                cfg, self.phase, self.verify, lambda stg, j, d: events.append((stg, d)),
            )
            self.assertEqual(st, 'manual')
            self.assertTrue(any('[spec_not_found]' in d for _, d in events))

            # Drop hot spec file without reloading config or restarting anything
            spec_payload = {'brief': 'Hot loaded task', 'writableFiles': ['src/x.py']}
            (specs_dir / 'hot_demo_v1.json').write_text(json.dumps(spec_payload), encoding='utf-8')
            name, sha, loaded = self.specs.load_spec(
                root, {'spec': 'hot_demo_v1'}, cfg,
            )
            self.assertEqual(name, 'hot_demo_v1')
            self.assertEqual(len(sha), 64)
            self.assertEqual(loaded['_specSource'], 'hot_file')

            if hasattr(os, 'symlink'):
                sym = specs_dir / 'sym_v1.json'
                try:
                    os.symlink(specs_dir / 'hot_demo_v1.json', sym)
                except OSError:
                    sym = None
                if sym is not None:
                    with self.assertRaises(ValueError):
                        self.specs.load_spec(root, {'spec': 'sym_v1'}, cfg)

    def test_allowed_repo_roots_rejects_outside_repo(self):
        with tempfile.TemporaryDirectory() as tmp:
            allowed_dir = Path(tmp) / 'allowed'
            outside_repo = Path(tmp) / 'outside' / 'repo'
            allowed_dir.mkdir()
            _init_repo(outside_repo, {'README.md': '# hi\n'})
            bad_spec = {
                'sourceRepo': str(outside_repo),
                'kind': 'python',
                'writableFiles': ['src/foo.py'],
            }
            with self.assertRaises(ValueError):
                self.specs.validate_source_repo(bad_spec, {'allowedRepoRoots': [str(allowed_dir)]})

    def test_budget_exceeded_error_code_and_metrics_ledger(self):
        with tempfile.TemporaryDirectory() as tmp:
            base = Path(tmp)
            root, wt_root, repo_root = base / 'state', base / 'wt', base / 'repos' / 'demo'
            root.mkdir()
            wt_root.mkdir()
            _init_repo(repo_root, {'pyproject.toml': '[project]\nname="demo"\nversion="0.1.0"\n',
                                   'src/demo/__init__.py': ''})
            specs_dir = base / 'specs'
            specs_dir.mkdir()
            spec_obj = {
                'sourceRepo': str(repo_root),
                'kind': 'python',
                'brief': 'Add calc.py',
                'writableFiles': ['src/demo/calc.py'],
                'acceptanceTests': {'tests/test_calc.py': 'import unittest\n'},
            }
            (specs_dir / 'over_budget.json').write_text(json.dumps(spec_obj), encoding='utf-8')
            cfg = {
                'binary': __file__, 'model': 'workbuddy/deepseek-v4.1-flash', 'budget': 20000,
                'specsDir': str(specs_dir), 'worktreesRoot': str(wt_root),
                'allowedRepoRoots': [str(base / 'repos')], 'locks': str(base / 'locks'),
            }
            fake = FakeDirectRepoPhase(self.phase, wt_root, cfg['model'], [
                ('job_3000000000000001', 24500, {'src/demo/calc.py': 'X = 1\n'},
                 {'status': 'stopped', 'terminationReason': 'budget_token_limit_exceeded'}),
            ])
            events = []
            uid = '22222222-2222-2222-2222-222222222222'
            st = self.drive.advance(
                root, {'session': 's2', 'id': uid, 'action': 'cargo-check', 'spec': 'over_budget'},
                cfg, fake, self.verify, lambda stg, j, d: events.append((stg, d)),
            )
            self.assertEqual(st, 'manual')
            self.assertTrue(any('[budget_exceeded]' in d for _, d in events))
            rows = [json.loads(line) for line in (root / 'metrics.jsonl').read_text('utf-8').splitlines()]
            self.assertEqual(len(rows), 1)
            self.assertEqual(rows[0]['error_code'], 'budget_exceeded')
            self.assertEqual(rows[0]['dispatch_mode'], 'direct_writer')
            self.assertEqual(rows[0]['planner_tokens'], 0)

    def test_real_python_repo_two_attempt_direct_writer_and_bundle_export(self):
        with tempfile.TemporaryDirectory() as tmp:
            base = Path(tmp)
            root, wt_root = base / 'state', base / 'wt'
            repos_root = base / 'repos'
            source_repo = repos_root / 'mini_lydi'
            ortu_dir = base / 'ortu'
            specs_dir = base / 'specs'
            for d in (root, wt_root, specs_dir):
                d.mkdir(parents=True)
            self.rework_tests._write_mock_ortu(ortu_dir)

            base_sha = _init_repo(source_repo, {
                'pyproject.toml': '[project]\nname="mini-lydi"\nversion="0.1.0"\n',
                'src/mini_lydi/__init__.py': '__version__ = "0.1.0"\n',
                'tests/test_existing.py': (
                    'import unittest\nimport mini_lydi\n'
                    'class T(unittest.TestCase):\n'
                    '    def test_ver(self): self.assertEqual(mini_lydi.__version__, "0.1.0")\n'
                ),
            })

            blind_test = (
                'import unittest\nfrom mini_lydi.math_ext import triple\n'
                'class BlindTest(unittest.TestCase):\n'
                '    def test_triple(self):\n'
                '        # 私有答案 BLIND_TOKEN_99\n'
                '        self.assertEqual(triple(7), 21)\n'
            )
            spec_obj = {
                'sourceRepo': str(source_repo),
                'kind': 'python',
                'brief': 'Create src/mini_lydi/math_ext.py with def triple(n: int) -> int.',
                'contextFiles': ['src/mini_lydi/__init__.py', 'tests/test_existing.py'],
                'writableFiles': ['src/mini_lydi/math_ext.py'],
                'acceptanceTests': {'tests/test_blind_triple.py': blind_test},
                'testSteps': [['unittest', 'tests/test_existing.py', 'tests/test_blind_triple.py']],
            }
            (specs_dir / 'mini_triple_v1.json').write_text(json.dumps(spec_obj), encoding='utf-8')

            cfg = {
                'binary': __file__,
                'model': 'workbuddy/deepseek-v4.1-flash',
                'budget': 64000,
                'ortu': str(ortu_dir),
                'specsDir': str(specs_dir),
                'worktreesRoot': str(wt_root),
                'allowedRepoRoots': [str(repos_root)],
                'locks': str(base / 'locks'),
            }
            fake = FakeDirectRepoPhase(self.phase, wt_root, cfg['model'], [
                ('job_4000000000000001', 3100, {'src/mini_lydi/math_ext.py': 'def triple(n):\n    return n * 2\n'}),
                ('job_4000000000000002', 2900, {'src/mini_lydi/math_ext.py': 'def triple(n):\n    return n * 3\n'}),
            ])
            events = []
            uid = '33333333-4444-5555-6666-777777777777'
            req = {'session': 's3', 'id': uid, 'action': 'cargo-check', 'spec': 'mini_triple_v1'}

            st1 = self.drive.advance(root, req, cfg, fake, self.verify, lambda s, j, d: events.append((s, d)))
            self.assertEqual(st1, 'pending')
            self.rework_tests._adjudicate_review(root / 'review', 'job_4000000000000001', None)

            st2 = self.drive.advance(root, req, cfg, fake, self.verify, lambda s, j, d: events.append((s, d)))
            self.assertEqual(st2, 'pending')
            self.rework_tests._adjudicate_review(root / 'review', 'job_4000000000000002', None)

            st3 = self.drive.advance(root, req, cfg, fake, self.verify, lambda s, j, d: events.append((s, d)))
            self.assertEqual(st3, 'done')
            self.assertEqual(fake.skip_flags, [True, True])
            for b in fake.briefs:
                self.assertNotIn('BLIND_TOKEN_99', b)

            # Source repo remained completely clean at base_sha!
            cur_sha = subprocess.check_output(['git', '-C', str(source_repo), 'rev-parse', 'HEAD'], text=True).strip()
            dirty = subprocess.check_output(['git', '-C', str(source_repo), 'status', '--porcelain'], text=True).strip()
            self.assertEqual(cur_sha, base_sha)
            self.assertEqual(dirty, '')

            # Verify exported patch & bundle can be verified and pulled cleanly into a clone of source_repo
            task_id = 'daily-' + uid.replace('-', '')
            deliv_dir = root / 'deliverables' / task_id
            meta = json.loads((deliv_dir / 'deliverable.json').read_text('utf-8'))
            self.assertEqual(meta['base_commit'], base_sha)
            self.assertEqual(meta['writable_files'], ['src/mini_lydi/math_ext.py'])
            bundle_file = Path(meta['bundle_path'])
            patch_file = Path(meta['patch_path'])
            self.assertTrue(bundle_file.is_file())
            self.assertTrue(patch_file.is_file())
            self.assertIn('def triple(n):', patch_file.read_text('utf-8'))
            self.assertNotIn('API.md', patch_file.read_text('utf-8'))
            self.assertNotIn('test_blind_triple', patch_file.read_text('utf-8'))

            verify_clone = base / 'verify_apply'
            subprocess.run(['git', '-c', 'core.autocrlf=false', 'clone', '--quiet', str(source_repo), str(verify_clone)], check=True)
            subprocess.run(['git', '-C', str(verify_clone), 'pull', '--quiet', str(bundle_file), meta['branch']], check=True)
            self.assertIn('n * 3', (verify_clone / 'src' / 'mini_lydi' / 'math_ext.py').read_text('utf-8'))
            self.assertFalse((verify_clone / 'API.md').exists())

            rows = [json.loads(line) for line in (root / 'metrics.jsonl').read_text('utf-8').splitlines()]
            self.assertEqual(len(rows), 2)
            self.assertEqual([r['outcome'] for r in rows], ['returned', 'accepted'])
            self.assertEqual([r['planner_tokens'] for r in rows], [0, 0])
            self.assertEqual(rows[1]['cumulative_tokens'], 6000)
            self.assertIsNotNone(rows[1]['bundle_path'])


if __name__ == '__main__':
    unittest.main()
