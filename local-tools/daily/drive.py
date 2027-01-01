"""Single-caller local bridge for daily review tasks."""

import importlib.util
import json
from pathlib import Path
import subprocess
import sys
import time


def _save(path, state):
    temporary = path.with_suffix('.tmp')
    temporary.write_text(json.dumps(state), encoding='utf-8')
    temporary.replace(path)


def _load_rework():
    path = Path(__file__).resolve().with_name('rework.py')
    spec = importlib.util.spec_from_file_location('rework', path)
    if spec is None or spec.loader is None:
        raise ImportError(str(path))
    mod = importlib.util.module_from_spec(spec)
    sys.modules['rework'] = mod
    spec.loader.exec_module(mod)
    return mod


def _resolve_mode(req, config):
    action = req.get('action', 'contract-check')
    session = req['session']
    task = 'daily-' + req['id'].replace('-', '')
    model, budget = config['model'], config['budget']
    if action == 'contract-check':
        return ('mapping-v1', [session, task, model, budget],
                config['brief'], config['oracle'], None)
    if action != 'cargo-check':
        raise ValueError('Unsupported action: ' + str(action))
    if 'spec' in req:
        spec_name = req['spec']
        specs = config.get('cargoSpecs')
        if not isinstance(specs, dict) or not isinstance(specs.get(spec_name), dict):
            raise ValueError('Unknown cargo spec: ' + str(spec_name))
        cargo_spec = specs[spec_name]
    else:
        spec_name = 'default'
        cargo_spec = config.get('cargo')
        if not isinstance(cargo_spec, dict):
            raise ValueError('Missing default cargo configuration')
    brief = cargo_spec.get('brief') or config.get('brief')
    if not isinstance(brief, str) or not brief.strip():
        raise ValueError('Missing cargo brief')
    identity = [session, task, model, budget, 'cargo-v1', spec_name]
    return 'cargo-v1', identity, brief, None, cargo_spec


def _bind_attempt(verify, policy, folder, review, session, task, attempt,
                  prior, budget, model, oracle, cargo_spec, config, root):
    if policy == 'mapping-v1':
        return verify.bind(folder, review, session, task, attempt, prior,
                           budget, model, oracle)
    locks_dir = Path(config.get('locks') or (root / 'locks'))
    host_name = str(config.get('hostName') or 'local-guard')
    worktrees_root = config.get('worktreesRoot')
    wt_path = Path(worktrees_root) if worktrees_root else None
    return verify.bind(folder, review, session, task, attempt, prior,
                       budget, model, {}, policy='cargo-v1',
                       cargo_spec=cargo_spec, locks_dir=locks_dir,
                       host_name=host_name, worktrees_root=wt_path)


def _validate_state(base, state, budget):
    attempt, prior = state['attempt'], state['prior']
    status = state['status']
    if (type(attempt) is not int or not 1 <= attempt <= 3
            or type(prior) is not int or not 0 <= prior <= budget
            or (attempt == 1 and prior != 0)
            or (attempt > 1 and budget - prior < 5000)):
        raise ValueError('Invalid attempt checkpoint')
    if status in ('done', 'manual'):
        return status
    if status not in ('ready', 'pending'):
        raise ValueError('Unknown checkpoint status')
    if any((base / str(n)).exists() for n in range(attempt + 1, 4)):
        raise ValueError('Missing or stale retry checkpoint')
    return None


def _carry_cargo_spec(base, attempt, cargo_spec):
    if attempt <= 1 or not isinstance(cargo_spec, dict):
        return cargo_spec
    eval_path = base / str(attempt - 1) / 'cargo_eval.json'
    if not eval_path.is_file() or eval_path.is_symlink():
        return cargo_spec
    prev_files = json.loads(eval_path.read_text(encoding='utf-8')).get('files')
    if not isinstance(prev_files, dict):
        return cargo_spec
    writable = set(cargo_spec.get('writableFiles') or ())
    merged_templates = dict(cargo_spec.get('templateFiles') or {})
    for rel, text in prev_files.items():
        if rel in writable and isinstance(text, str):
            merged_templates[rel] = text
    updated = dict(cargo_spec)
    updated['templateFiles'] = merged_templates
    return updated


def _ensure_dispatched(folder, base, attempt, status, task, policy,
                       base_brief, cargo_spec, state, config, phase):
    if folder.exists():
        return
    if status != 'ready':
        raise ValueError('Missing dispatched attempt')
    brief = base_brief
    if attempt > 1:
        if policy == 'cargo-v1' or config.get('ortu'):
            brief += _load_rework().build_rework_brief(
                base, attempt, task, state.get('last_verdict'),
                cargo_spec, config,
            )
        else:
            brief += '\nPrevious attempt returned by review: acceptance criteria not met.'
    folder.mkdir()
    binary = Path(config['binary'])
    limit = config['budget'] - state['prior']
    if policy == 'cargo-v1':
        seeded = _carry_cargo_spec(base, attempt, cargo_spec)
        phase.run(folder, binary, config['model'], limit, brief, cargo_spec=seeded)
    else:
        phase.run(folder, binary, config['model'], limit, brief)


def _bind_or_retry(verify, policy, folder, review, session, task, attempt,
                   prior, budget, model, oracle, cargo_spec, config, root,
                   state, checkpoint, emit):
    if state['status'] != 'pending':
        binding = _bind_attempt(verify, policy, folder, review, session, task,
                                attempt, prior, budget, model, oracle,
                                cargo_spec, config, root)
        return binding, None, None
    job = state['job']
    deadline = state['pending_since'] + 180 if 'pending_since' in state else None
    retries = state.get('bind_retries', 0)
    if type(retries) is not int or not 0 <= retries <= 2:
        raise ValueError('Invalid bind retry count')
    try:
        binding = _bind_attempt(verify, policy, folder, review, session, task,
                                attempt, prior, budget, model, oracle,
                                cargo_spec, config, root)
        return binding, deadline, None
    except (OSError, ValueError, subprocess.SubprocessError) as exc:
        if retries < 2 and (deadline is None or time.time() < deadline):
            state['bind_retries'] = retries + 1
        else:
            state['status'] = 'manual'
        _save(checkpoint, state)
        emit(state['status'], job, type(exc).__name__)
        return None, deadline, state['status']


def _step_attempt(root, base, review, checkpoint, state, session, task,
                  config, phase, verify, emit, mode):
    policy, identity, base_brief, oracle, cargo_spec = mode
    model, budget = config['model'], config['budget']
    attempt, prior, status = state['attempt'], state['prior'], state['status']
    folder = base / str(attempt)
    _ensure_dispatched(folder, base, attempt, status, task, policy,
                       base_brief, cargo_spec, state, config, phase)
    if not (folder / 'phase.json').is_file():
        job_hint = state.get('job', '') if status == 'pending' else ''
        emit('manual', job_hint, f'Attempt {attempt} missing phase.json; check dispatch.')
        return 'manual', None

    binding, deadline, early = _bind_or_retry(
        verify, policy, folder, review, session, task, attempt, prior, budget,
        model, oracle, cargo_spec, config, root, state, checkpoint, emit,
    )
    if early is not None:
        return early, None

    bound_job, used = binding['job'], binding['used']
    if (not isinstance(bound_job, str) or not bound_job.strip()
            or type(used) is not int or not prior <= used <= budget):
        raise ValueError('Invalid review binding')
    if status == 'pending' and (state['job'], state['used']) != (bound_job, used):
        raise ValueError('Review binding changed')

    expired = deadline is not None and time.time() >= deadline
    verdict = None if expired else verify.verdict(review, binding)
    if expired or (deadline is not None and time.time() >= deadline):
        state['status'] = 'manual'
        _save(checkpoint, state)
        emit('manual', bound_job, 'Review timed out; manual inspection required.')
        return 'manual', bound_job
    if verdict is None:
        if deadline is None:
            state.update(status='pending', job=bound_job, used=used, pending_since=time.time())
            _save(checkpoint, state)
        emit('pending', bound_job, f'Attempt {attempt} awaiting review; used {used}/{budget}.')
        return 'pending', bound_job

    decision, proof = verdict['decision'], verdict['proof']
    if decision not in ('accepted', 'returned', 'manual') or not proof:
        raise ValueError('Invalid verdict')
    detail = f'Attempt {attempt} {decision}; used {used}/{budget}; proof: {proof}'
    if decision == 'returned' and attempt < 3 and budget - used >= 5000:
        last_verdict = dict(
            job=bound_job,
            reason=str(verdict.get('reason') or 'verification failed'),
            proof=proof,
        )
        next_state = dict(identity=identity, attempt=attempt + 1, prior=used,
                          status='ready', last_verdict=last_verdict)
        _save(checkpoint, next_state)
        emit('returned', bound_job, detail)
        return None, next_state

    result = 'done' if decision == 'accepted' else 'manual'
    state.update(status=result, job=bound_job, used=used)
    _save(checkpoint, state)
    emit(decision, bound_job, detail)
    return result, bound_job


def advance(root, req, config, phase, verify, emit):
    last_job = ''
    try:
        session = req['session']
        task = 'daily-' + req['id'].replace('-', '')
        budget = config['budget']
        mode = _resolve_mode(req, config)
        identity = mode[1]
        base = root / 'runs' / task
        review = root / 'review'
        base.mkdir(parents=True, exist_ok=True)
        checkpoint = base / 'drive.json'
        if checkpoint.exists():
            state = json.loads(checkpoint.read_text(encoding='utf-8'))
            if state['identity'] != identity:
                raise ValueError('Task configuration mismatch')
        else:
            state = dict(identity=identity, attempt=1, prior=0, status='ready')

        while True:
            done = _validate_state(base, state, budget)
            if done is not None:
                return done
            if state['status'] == 'pending':
                last_job = state.get('job', '')
            outcome, payload = _step_attempt(
                root, base, review, checkpoint, state, session, task,
                config, phase, verify, emit, mode,
            )
            if outcome is None:
                state = payload
                last_job = ''
                continue
            return outcome
    except Exception as exc:
        try:
            emit('manual', last_job, type(exc).__name__)
        except Exception:
            pass
        return 'manual'
