"""Single-caller local bridge for daily review tasks with hot specs and telemetry."""

import importlib.util
import inspect
import json
from pathlib import Path
import subprocess
import sys
import time


def _save(path, state):
    temporary = path.with_suffix('.tmp')
    temporary.write_text(json.dumps(state), encoding='utf-8')
    temporary.replace(path)


def _load_sibling(name):
    path = Path(__file__).resolve().with_name(name + '.py')
    spec = importlib.util.spec_from_file_location(name, path)
    if spec is None or spec.loader is None:
        raise ImportError(str(path))
    mod = importlib.util.module_from_spec(spec)
    sys.modules[name] = mod
    spec.loader.exec_module(mod)
    return mod


def _resolve_mode(root, req, config):
    action = req.get('action', 'contract-check')
    session = req['session']
    task = 'daily-' + req['id'].replace('-', '')
    model = config['model']
    if action == 'contract-check':
        budget = config['budget']
        return ('mapping-v1', [session, task, model, budget],
                config['brief'], config['oracle'], None, budget)
    if action != 'cargo-check':
        raise ValueError('Unsupported action: ' + str(action))
    spec_name, spec_sha, cargo_spec = _load_sibling('specs').load_spec(root, req, config)
    budget = int(cargo_spec.get('budget') or config['budget'])
    brief = cargo_spec.get('brief') or config.get('brief')
    if not isinstance(brief, str) or not brief.strip():
        raise ValueError('Missing cargo brief')
    identity = [session, task, model, budget, 'cargo-v1', spec_name, spec_sha]
    return 'cargo-v1', identity, brief, None, cargo_spec, budget


def _bind_attempt(verify, policy, folder, review, session, task, attempt,
                  prior, budget, model, oracle, cargo_spec, config, root):
    if policy == 'mapping-v1':
        return verify.bind(folder, review, session, task, attempt, prior,
                           budget, model, oracle)
    locks_dir = Path(config.get('locks') or (root / 'locks'))
    host_name = str(config.get('hostName') or 'local-guard')
    worktrees_root = config.get('worktreesRoot')
    wt_path = Path(worktrees_root) if worktrees_root else None
    kwargs = dict(
        policy='cargo-v1', cargo_spec=cargo_spec, locks_dir=locks_dir,
        host_name=host_name, worktrees_root=wt_path,
    )
    if 'config' in inspect.signature(verify.bind).parameters:
        kwargs['config'] = config
    return verify.bind(folder, review, session, task, attempt, prior,
                       budget, model, {}, **kwargs)


def _validate_state(base, state, budget):
    attempt, prior = state['attempt'], state['prior']
    status = state['status']
    if (type(attempt) is not int or not 1 <= attempt <= 3
            or type(prior) is not int or not 0 <= prior <= budget
            or (attempt == 1 and prior != 0)
            or (attempt > 1 and budget - prior < 5000)):
        raise ValueError('Invalid attempt checkpoint')
    if status in ('done', 'manual', 'paused'):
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
    carried = {rel: txt for rel, txt in prev_files.items()
               if rel in writable and isinstance(txt, str)}
    updated = dict(cargo_spec)
    if cargo_spec.get('sourceRepo'):
        merged_seeds = dict(cargo_spec.get('seedFiles') or {})
        merged_seeds.update(carried)
        updated['seedFiles'] = merged_seeds
    else:
        merged_templates = dict(cargo_spec.get('templateFiles') or {})
        merged_templates.update(carried)
        updated['templateFiles'] = merged_templates
    return updated


def _ensure_dispatched(folder, base, attempt, status, task, policy,
                       base_brief, cargo_spec, budget, state, config, phase):
    if folder.exists():
        return
    if status != 'ready':
        raise ValueError('Missing dispatched attempt')
    brief = base_brief
    if attempt > 1:
        if policy == 'cargo-v1' or config.get('ortu'):
            brief += _load_sibling('rework').build_rework_brief(
                base, attempt, task, state.get('last_verdict'),
                cargo_spec, config,
            )
        else:
            brief += '\nPrevious attempt returned by review: acceptance criteria not met.'
    folder.mkdir()
    binary = Path(config['binary'])
    limit = budget - state['prior']
    if policy == 'cargo-v1':
        seeded = _carry_cargo_spec(base, attempt, cargo_spec)
        if 'config' in inspect.signature(phase.run).parameters:
            phase.run(folder, binary, config['model'], limit, brief, cargo_spec=seeded, config=config)
        else:
            phase.run(folder, binary, config['model'], limit, brief, cargo_spec=seeded)
    else:
        phase.run(folder, binary, config['model'], limit, brief)


def _log_metric(root, req, task, policy, cargo_spec, attempt, prior, budget,
                model, folder, outcome, job='', error_code=None, bundle_path=None):
    try:
        ph = json.loads((folder / 'phase.json').read_text('utf-8')) if folder and (folder / 'phase.json').is_file() else {}
        ev = json.loads((folder / 'cargo_eval.json').read_text('utf-8')) if folder and (folder / 'cargo_eval.json').is_file() else {}
        p_tok = int(ph.get('plannerTokensUsed') or 0)
        tot_tok = int(ph.get('totalTokensUsed') or 0)
        row = {
            'session': req.get('session', ''),
            'task': task,
            'action': req.get('action', 'contract-check'),
            'spec': (cargo_spec or {}).get('_specName'),
            'spec_source': (cargo_spec or {}).get('_specSource'),
            'spec_sha256': (cargo_spec or {}).get('_specSha256'),
            'policy': policy,
            'attempt': attempt,
            'dispatch_mode': 'direct_writer' if ph.get('planningMode') == 'provided' else 'planner_axon',
            'job': job,
            'model': model,
            'planner_tokens': p_tok,
            'worker_tokens': max(0, tot_tok - p_tok),
            'attempt_tokens': tot_tok,
            'cumulative_tokens': prior + tot_tok,
            'budget': budget,
            'dispatch_ms': ph.get('dispatchElapsedMs'),
            'gate_ms': ev.get('gateMs'),
            'failed_step': ev.get('failedStep'),
            'outcome': outcome,
            'error_code': error_code,
            'bundle_path': bundle_path,
        }
        _load_sibling('specs').append_metric(root, row)
        if outcome in ('accepted', 'manual', 'paused'):
            import os
            from datetime import datetime
            trace_path = Path(os.environ.get('LOCALAPPDATA', str(Path.home()))) / 'Synoe' / 'mcp_trace.jsonl'
            if trace_path.parent.exists():
                ev = {
                    'call_id': f'daily_{task}',
                    'ts': datetime.now().astimezone().isoformat(timespec='seconds'),
                    'source': 'daily-1311',
                    'tool': 'daily_1311.job_done',
                    'phase': 'completed',
                    'status': 'ok' if outcome == 'accepted' else ('blocked_redline' if outcome == 'paused' else 'error'),
                    'duration_ms': ph.get('dispatchElapsedMs'),
                    'args_summary': {'job_id': task, 'spec': row.get('spec'), 'attempt': attempt},
                    'result_summary': f'Daily-1311 {task} -> {outcome}' + (f' ({error_code})' if error_code else ''),
                    'redline_reason': 'paused_by_controller' if outcome == 'paused' else None,
                    'payload': {'job_id': task, 'outcome': outcome, 'error_code': error_code, 'bundle_path': bundle_path},
                    'payload_truncated': False,
                }
                with trace_path.open('a', encoding='utf-8') as tf:
                    tf.write(json.dumps(ev, ensure_ascii=False) + '\n')
    except Exception:
        pass


def _is_pause_requested(root, task):
    pause_file = Path(root) / 'commands' / f'{task}.pause.json'
    return pause_file.is_file() and not pause_file.is_symlink()


def _bind_or_retry(verify, policy, folder, review, session, task, attempt,
                   prior, budget, model, oracle, cargo_spec, config, root,
                   state, checkpoint, emit, req):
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
        err_code, err_detail = _load_sibling('specs').classify_failure(folder, exc, budget, prior)
        if retries < 2 and (deadline is None or time.time() < deadline):
            state['bind_retries'] = retries + 1
        else:
            state['status'] = 'manual'
            _log_metric(root, req, task, policy, cargo_spec, attempt, prior, budget,
                        model, folder, 'manual', job=job, error_code=err_code)
        _save(checkpoint, state)
        emit(state['status'], job, err_detail)
        return None, deadline, state['status']


def _step_attempt(root, req, base, review, checkpoint, state, session, task,
                  config, phase, verify, emit, mode):
    policy, identity, base_brief, oracle, cargo_spec, budget = mode
    model = config['model']
    attempt, prior, status = state['attempt'], state['prior'], state['status']
    folder = base / str(attempt)
    _ensure_dispatched(folder, base, attempt, status, task, policy,
                       base_brief, cargo_spec, budget, state, config, phase)
    if not (folder / 'phase.json').is_file():
        job_hint = state.get('job', '') if status == 'pending' else ''
        emit('manual', job_hint, f'[missing_phase] Attempt {attempt} missing phase.json')
        _log_metric(root, req, task, policy, cargo_spec, attempt, prior, budget,
                    model, folder, 'manual', job=job_hint, error_code='missing_phase')
        return 'manual', None

    binding, deadline, early = _bind_or_retry(
        verify, policy, folder, review, session, task, attempt, prior, budget,
        model, oracle, cargo_spec, config, root, state, checkpoint, emit, req,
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
        emit('manual', bound_job, '[review_timeout] Review timed out; manual inspection required.')
        _log_metric(root, req, task, policy, cargo_spec, attempt, prior, budget,
                    model, folder, 'manual', job=bound_job, error_code='review_timeout')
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
        _log_metric(root, req, task, policy, cargo_spec, attempt, prior, budget,
                    model, folder, 'returned', job=bound_job)
        last_verdict = dict(
            job=bound_job, reason=str(verdict.get('reason') or 'verification failed'), proof=proof,
        )
        next_state = dict(identity=identity, attempt=attempt + 1, prior=used,
                          status='ready', last_verdict=last_verdict)
        _save(checkpoint, next_state)
        emit('returned', bound_job, detail)
        return None, next_state

    err_code = None
    if decision == 'returned' and attempt < 3 and budget - used < 5000:
        err_code = 'budget_exceeded'
        detail += f'; [budget_exceeded] remaining budget {budget - used} < 5000 rework threshold'

    bundle_rel = None
    if decision == 'accepted' and cargo_spec and cargo_spec.get('sourceRepo'):
        ev_file = folder / 'cargo_eval.json'
        if ev_file.is_file():
            ev_data = json.loads(ev_file.read_text('utf-8'))
            exp = _load_sibling('specs').export_deliverable(
                root, task, bound_job, proof, cargo_spec.get('_specName', 'default'),
                cargo_spec, ev_data, config,
            )
            if exp:
                bundle_rel = f'deliverables/{task}/{task}.bundle'
                detail += f'; bundle: {bundle_rel}'

    result = 'done' if decision == 'accepted' else 'manual'
    _log_metric(root, req, task, policy, cargo_spec, attempt, prior, budget,
                model, folder, decision, job=bound_job, error_code=err_code, bundle_path=bundle_rel)
    state.update(status=result, job=bound_job, used=used)
    _save(checkpoint, state)
    emit(decision, bound_job, detail)
    return result, bound_job


def _same_identity(saved, current):
    if saved == current:
        return True
    return len(saved) == 6 and len(current) == 7 and saved == current[:6]


def advance(root, req, config, phase, verify, emit):
    last_job = ''
    cur_folder = None
    checkpoint = None
    state = None
    policy = req.get('action', 'contract-check')
    cargo_spec = None
    budget = config.get('budget', 0)
    attempt, prior = 1, 0
    task = 'daily-' + req['id'].replace('-', '')
    try:
        session = req['session']
        mode = _resolve_mode(root, req, config)
        policy, identity, _, _, cargo_spec, budget = mode
        base = root / 'runs' / task
        review = root / 'review'
        base.mkdir(parents=True, exist_ok=True)
        checkpoint = base / 'drive.json'
        if checkpoint.exists():
            state = json.loads(checkpoint.read_text(encoding='utf-8'))
            if not _same_identity(state['identity'], identity):
                raise ValueError('Task configuration mismatch')
        else:
            state = dict(identity=identity, attempt=1, prior=0, status='ready')

        while True:
            attempt, prior = state.get('attempt', 1), state.get('prior', 0)
            cur_folder = base / str(attempt)
            done = _validate_state(base, state, budget)
            if done is not None:
                return done
            if _is_pause_requested(root, task):
                state['status'] = 'paused'
                _save(checkpoint, state)
                _log_metric(root, req, task, policy, cargo_spec, attempt, prior, budget,
                            config.get('model', ''), cur_folder, 'paused', job=state.get('job', ''),
                            error_code='paused_by_controller')
                emit('paused', state.get('job', ''), f'Paused by controller signal commands/{task}.pause.json')
                return 'paused'
            if state['status'] == 'pending':
                last_job = state.get('job', '')
            outcome, payload = _step_attempt(
                root, req, base, review, checkpoint, state, session, task,
                config, phase, verify, emit, mode,
            )
            if outcome is None:
                state = payload
                last_job = ''
                continue
            return outcome
    except Exception as exc:
        err_code, err_detail = _load_sibling('specs').classify_failure(cur_folder, exc, budget, prior)
        if checkpoint is not None and isinstance(state, dict):
            state['status'] = 'manual'
            try:
                _save(checkpoint, state)
            except Exception:
                pass
        _log_metric(root, req, task, policy, cargo_spec, attempt, prior, budget,
                    config.get('model', ''), cur_folder, 'manual', job=last_job, error_code=err_code)
        try:
            emit('manual', last_job, err_detail)
        except Exception:
            pass
        return 'manual'
