import { U101_FILES, U101_TASK } from './waves/u101.mjs';
import { U102_FILES, U102_TASK } from './waves/u102.mjs';
import { U103_FILES, U103_TASK } from './waves/u103.mjs';
import { U104_FILES, U104_TASK } from './waves/u104.mjs';

export const WAVE_UNSEEN_1_ID = 'wave-unseen-1';
export const WAVE_UNSEEN_1_TITLE = 'Unseen Wave 1: Distributed Rate-Limiter & Audit Log Aggregator';

export function buildUnseenWave1Files() {
  return {
    'package.json': '{"type":"module"}\n',
    'README.md': '# Unseen Wave 1: Distributed Rate-Limiter & Audit Log Aggregator\n',
    'py/__init__.py': '',
    ...U101_FILES,
    ...U102_FILES,
    ...U103_FILES,
    ...U104_FILES,
  };
}

export const UNSEEN_WAVE_1_TASKS = [U101_TASK, U102_TASK, U103_TASK, U104_TASK];
