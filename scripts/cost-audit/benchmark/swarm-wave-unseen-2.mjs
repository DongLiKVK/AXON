import { U201_FILES, U201_TASK } from './waves/u201.mjs';
import { U202_FILES, U202_TASK } from './waves/u202.mjs';
import { U203_FILES, U203_TASK } from './waves/u203.mjs';
import { U204_FILES, U204_TASK } from './waves/u204.mjs';

export const WAVE_UNSEEN_2_ID = 'wave-unseen-2';
export const WAVE_UNSEEN_2_TITLE = 'Unseen Wave 2: Mini Time-Series Metrics & Alerting Engine';

export function buildUnseenWave2Files() {
  return {
    'package.json': '{"type":"module"}\n',
    'README.md': '# Unseen Wave 2: Mini Time-Series Metrics & Alerting Engine\n',
    'py/__init__.py': '',
    ...U201_FILES,
    ...U202_FILES,
    ...U203_FILES,
    ...U204_FILES,
  };
}

export const UNSEEN_WAVE_2_TASKS = [U201_TASK, U202_TASK, U203_TASK, U204_TASK];
