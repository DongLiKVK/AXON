"""Single-caller local bridge for daily review tasks."""

import json
import subprocess
import time
from pathlib import Path


def _save(path, state):
    temporary = path.with_suffix('.tmp')
    temporary.write_text(json.dumps(state), encoding='utf-8')
    temporary.replace(path)


def advance(root, req, config, phase, verify, emit):
    job = ''
    try:
        session = req['session']
        task = 'daily-' + req['id'].replace('-', '')
        model, budget = config['model'], config['budget']
        base = root / 'runs' / task
        review = root / 'review'
        base.mkdir(parents=True, exist_ok=True)
        checkpoint = base / 'drive.json'
        identity = [session, task, model, budget]
        if checkpoint.exists():
            state = json.loads(checkpoint.read_text(encoding='utf-8'))
            if state['identity'] != identity:
                raise ValueError('Task configuration mismatch')
        else:
            state = dict(identity=identity, attempt=1, prior=0, status='ready')

        while True:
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

            folder = base / str(attempt)
            if not folder.exists():
                if status != 'ready':
                    raise ValueError('Missing dispatched attempt')
                brief = config['brief']
                if attempt > 1:
                    brief += '\nPrevious attempt returned by review: acceptance criteria not met.'
                # Exclusive creation is the dispatch guard, even across crashes.
                folder.mkdir()
                phase.run(folder, Path(config['binary']), model, budget - prior, brief)
            if not (folder / 'phase.json').is_file():
                emit('manual', job, f'Attempt {attempt} missing phase.json; check dispatch.')
                return 'manual'

            deadline = None
            if status == 'pending':
                job = state['job']
                if 'pending_since' in state:
                    deadline = state['pending_since'] + 180
                retries = state.get('bind_retries', 0)
                if type(retries) is not int or not 0 <= retries <= 2:
                    raise ValueError('Invalid bind retry count')
                bind = verify.bind
                oracle = config['oracle']
                try:
                    binding = bind(folder, review, session, task, attempt, prior,
                                   budget, model, oracle)
                except (OSError, ValueError, subprocess.SubprocessError) as exc:
                    if retries < 2 and (deadline is None or time.time() < deadline):
                        state['bind_retries'] = retries + 1
                    else:
                        state['status'] = 'manual'
                    _save(checkpoint, state)
                    emit(state['status'], job, type(exc).__name__)
                    return state['status']
            else:
                binding = verify.bind(folder, review, session, task, attempt, prior,
                                      budget, model, config['oracle'])
            bound_job, used = binding['job'], binding['used']
            if (not isinstance(bound_job, str) or not bound_job.strip()
                    or type(used) is not int or not prior <= used <= budget):
                raise ValueError('Invalid review binding')
            if status == 'pending' and (state['job'], state['used']) != (bound_job, used):
                raise ValueError('Review binding changed')
            job = bound_job
            expired = deadline is not None and time.time() >= deadline
            if not expired:
                verdict = verify.verdict(review, binding)
            if expired or (deadline is not None and time.time() >= deadline):
                state['status'] = 'manual'
                _save(checkpoint, state)
                emit('manual', job, 'Review timed out; manual inspection required.')
                return 'manual'
            if verdict is None:
                if deadline is None:
                    state.update(status='pending', job=job, used=used, pending_since=time.time())
                    _save(checkpoint, state)
                emit('pending', job, f'Attempt {attempt} awaiting review; used {used}/{budget}.')
                return 'pending'

            decision, proof = verdict['decision'], verdict['proof']
            if decision not in ('accepted', 'returned', 'manual') or not proof:
                raise ValueError('Invalid verdict')
            detail = f'Attempt {attempt} {decision}; used {used}/{budget}; proof: {proof}'
            if decision == 'returned' and attempt < 3 and budget - used >= 5000:
                # Commit the next cursor before creating its directory. The old
                # binding may no longer be valid once the retry starts.
                state = dict(identity=identity, attempt=attempt + 1, prior=used,
                             status='ready')
                _save(checkpoint, state)
                emit('returned', job, detail)
                job = ''
                continue

            result = 'done' if decision == 'accepted' else 'manual'
            state.update(status=result, job=job, used=used)
            _save(checkpoint, state)
            emit(decision, job, detail)
            return result
    except Exception as exc:
        try:
            emit('manual', job, type(exc).__name__)
        except Exception:
            pass
        return 'manual'
