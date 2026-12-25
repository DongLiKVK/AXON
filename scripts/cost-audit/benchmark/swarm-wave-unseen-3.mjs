import { U301_FILES, U301_TASK } from './waves/u301.mjs';
import { U302_FILES, U302_TASK } from './waves/u302.mjs';
import { U303_FILES, U303_TASK } from './waves/u303.mjs';
import { U304_FILES, U304_TASK } from './waves/u304.mjs';

export const WAVE_UNSEEN_3_ID = 'wave-unseen-3';
export const WAVE_UNSEEN_3_TITLE = 'Unseen Wave 3: Mini Dependency Graph & Build Scheduler';

export function buildUnseenWave3Files() {
  return {
    'package.json': '{"type":"module"}\n',
    'README.md': '# Unseen Wave 3: Mini Dependency Graph & Build Scheduler\n',
    'py/__init__.py': '',
    ...U301_FILES,
    ...U302_FILES,
    ...U303_FILES,
    ...U304_FILES,
  };
}

export const UNSEEN_WAVE_3_TASKS = [U301_TASK, U302_TASK, U303_TASK, U304_TASK];
