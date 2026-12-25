import { FA01_FILES, FA01_TASK } from './waves/fa01.mjs';
import { FA02_FILES, FA02_TASK } from './waves/fa02.mjs';
import { FA03_FILES, FA03_TASK } from './waves/fa03.mjs';
import { FA04_FILES, FA04_TASK } from './waves/fa04.mjs';

export const WAVE_FIXED_A_ID = 'wave-fixed-a';
export const WAVE_FIXED_A_TITLE = 'Fixed Wave A: Mini Order & Ledger Pipeline';

export function buildFixedWaveAFiles() {
  return {
    'package.json': '{"type":"module"}\n',
    'README.md': '# Fixed Wave A: Mini Order & Ledger Pipeline\n',
    'py/__init__.py': '',
    ...FA01_FILES,
    ...FA02_FILES,
    ...FA03_FILES,
    ...FA04_FILES,
  };
}

export const FIXED_WAVE_A_TASKS = [FA01_TASK, FA02_TASK, FA03_TASK, FA04_TASK];
