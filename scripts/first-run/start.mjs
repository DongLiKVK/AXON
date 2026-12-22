import { spawnSync } from 'node:child_process';
import { accessSync, constants, mkdirSync, mkdtempSync, realpathSync, statSync } from 'node:fs';
import { join, resolve, sep } from 'node:path';
import { fileURLToPath } from 'node:url';

const usage = `node scripts/first-run/start.mjs [--check | --demo | --feedback-template] [--json]
  --check              仅检查本地环境（默认），不运行 axon
  --demo               检查后使用本树 target/debug/axon 离线演示并回放
  --feedback-template  只打印空白试用表，不收集或发送数据
  --json               输出单个 JSON 对象
  --help               显示帮助
演示需要 Windows LPAC + Job。每次在 .local/runs 下新建目录并保留数据库。\n可用 AXON_FIRST_RUN_DIR 指定该目录内的子目录。`;
const build = 'cargo build --locked --offline -p axon-cli --bin axon --target-dir target';
const command = 'node scripts/first-run/start.mjs';
const retry = command + ' --demo';

function fail(stage, error, next, exitCode = 1) {
  return { ok: false, stage, exitCode, error, next };
}

// A process can exit normally while reporting a failed verification.
export function judge(stage, child, runId) {
  const { status, stdout, stderr, signal, error } = child;
  if (status !== 0 || error || signal) {
    const reason = (error?.message || stderr?.trim() || signal || '无诊断输出').slice(0, 400);
    const hint = stage === 'demo' ? '检查 Windows LPAC + Job、Git 和 Node'
      : '保留数据库并检查回放诊断';
    return fail(stage, reason + '。' + hint, retry, status || 1);
  }
  let data;
  try {
    data = JSON.parse(stdout);
  } catch {
    return fail(stage, '无法解析 axon 的 JSON，请重新构建本树程序', build);
  }
  if (data?.ok !== true) {
    return fail(stage, 'axon 返回的 ok 不为 true，请检查运行结果', command + ' --check');
  }
  if (stage === 'demo') {
    if (typeof data.run_id !== 'string' || !data.run_id.trim()) {
      return fail(stage, '缺少有效的 run_id，无法回放', build);
    }
    if (data.fourState?.deliveryStatus !== 'delivered') {
      return fail(stage, '演示未确认交付，请检查隔离环境', command + ' --check');
    }
    return { ok: true, stage, exitCode: 0, runId: data.run_id };
  }
  if (data.run_id !== runId || !runId) {
    return fail(stage, '回放的 run_id 不匹配，请保留数据库核对', command + ' --check');
  }
  for (const field of ['statesMatch', 'dbTablesMatch', 'conservationOk']) {
    if (data[field] !== true) {
      return fail(stage, '回放校验未通过，请保留数据库核对 ' + field, command + ' --check');
    }
  }
  return { ok: true, stage, exitCode: 0, runId,
    statesMatch: data.statesMatch, dbTablesMatch: data.dbTablesMatch, conservationOk: data.conservationOk };
}

function atLeast(version, major, minor) {
  const [a, b] = version.split('.').map(Number);
  return a > major || (a === major && b >= minor);
}

function inspect(io) {
  function probe(file, args = ['--version']) {
    const child = io.run(file, args);
    return child.status === 0 ? child.stdout.trim() : '';
  }
  const git = probe('git');
  const head = git && probe('git', ['rev-parse', '--verify', 'HEAD']);
  const rustc = probe('rustc');
  const cargo = probe('cargo');
  const binary = join(io.root, 'target', 'debug', process.platform === 'win32' ? 'axon.exe' : 'axon');
  const available = io.isExecutable(binary);
  const info = { git, node: io.node, rustc, cargo, head, binary, available,
    isolation: 'Windows LPAC + Job 仅在实际运行时验证' };
  const check = command + ' --check';
  if (!atLeast(io.node, 18, 1)) {
    return { ...info, ...fail('check', '请使用支持 --test 的 Node.js 18.1 或更高版本', check) };
  }
  if (!git || !head) {
    return { ...info, ...fail('check', '请检查 Git 和工作树访问权限', 'git status') };
  }
  if (!available) {
    const ready = cargo && atLeast(rustc.split(' ')[1] || '', 1, 89);
    const reason = '未找到可用的本树程序。' + (ready ? '' : '请先检查 Rust 1.89+ 和 Cargo。');
    return { ...info, ...fail('check', reason, build) };
  }
  return { ...info, ok: true, stage: 'check', exitCode: 0, next: retry };
}

export function firstRun(args, io) {
  const modes = args.filter(arg => arg !== '--json');
  const mode = modes[0] ?? '--check';
  if (modes.length > 1 || !['--help', '--check', '--demo', '--feedback-template'].includes(mode)) {
    return fail('usage', '参数未知或互斥', command + ' --help', 2);
  }
  if (mode === '--help') return { ok: true, exitCode: 0, help: usage };
  if (mode === '--feedback-template') {
    return { ok: true, exitCode: 0, feedback: {
      completed: null, neededHelp: null, wouldReuse: null, maintenanceMinutes: null,
    } };
  }
  const report = inspect(io);
  if (mode === '--check' || !report.ok) return report;

  let db;
  try {
    db = io.newDatabase();
  } catch (err) {
    return { ...report, ...fail('database', '检查 .local/runs 写权限和空间。' + err.message, retry) };
  }
  const { binary, next, ...info } = report;
  const demo = judge('demo', io.run(binary, ['demo', '--db', db, '--json']));
  if (!demo.ok) return { ...info, binary, db, ...demo };
  const { runId } = demo;
  const replay = judge('replay', io.run(binary, ['replay', '--db', db, '--run-id', runId, '--json']), runId);
  return { ...info, binary, db, runId, ...replay };
}

export function render(report) {
  if (report.help) return report.help;
  if (report.feedback) return JSON.stringify(report.feedback, null, 2);
  const lines = [];
  if (report.binary) {
    const { git, node, rustc, cargo, head, binary, available, isolation } = report;
    lines.push(`${git || 'Git 未检测到'} | Node ${node} | ${rustc || 'Rust 未检测到'} | ${cargo || 'Cargo 未检测到'}`,
      '工作树 HEAD ' + (head || '未知'), 'axon ' + binary + (available ? '（构建来源未验证）' : '（不可用）'),
      isolation);
  }
  if (report.db) lines.push('数据库 ' + report.db);
  if (report.runId) lines.push('run_id ' + report.runId);
  if (!report.ok) lines.push(`${report.stage} 失败（退出码 ${report.exitCode}） ${report.error}`);
  else if (report.stage === 'replay') lines.push('演示已交付，回放的状态、数据表和预算守恒校验均通过。');
  if (report.next) lines.push('下一步  ' + report.next);
  return lines.join('\n');
}

function localIO() {
  const root = realpathSync(fileURLToPath(new URL('../../', import.meta.url)));
  return {
    root, node: process.versions.node,
    run: (file, args) => spawnSync(file, args, {
      cwd: root, encoding: 'utf8', windowsHide: true, shell: false, stdio: ['ignore', 'pipe', 'pipe'],
    }),
    isExecutable(file) {
      try {
        accessSync(file, constants.X_OK);
        return statSync(file).isFile() && realpathSync(file) === file;
      } catch {
        return false;
      }
    },
    newDatabase() {
      const parent = join(root, '.local', 'runs');
      const dir = resolve(parent, process.env.AXON_FIRST_RUN_DIR || '.');
      if (dir !== parent && !dir.startsWith(parent + sep)) {
        throw new Error('AXON_FIRST_RUN_DIR 必须位于本树 .local/runs 中');
      }
      // Reject redirected parents before creating any child outside this worktree.
      let current = root;
      for (const part of dir.slice(root.length + 1).split(sep)) {
        current = join(current, part);
        mkdirSync(current, { recursive: true, mode: 0o700 });
        if (realpathSync(current) !== current) throw new Error('请使用本树目录，不能重定向到其他位置');
      }
      return join(mkdtempSync(join(dir, 'first-run-')), 'demo.db');
    },
  };
}

if (process.argv[1] && resolve(process.argv[1]) === fileURLToPath(import.meta.url)) {
  const args = process.argv.slice(2);
  const report = firstRun(args, localIO());
  console.log(args.includes('--json') ? JSON.stringify(report) : render(report));
  process.exitCode = report.exitCode;
}
