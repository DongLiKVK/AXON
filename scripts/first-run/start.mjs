import { spawnSync } from 'node:child_process';
import { createHash } from 'node:crypto';
import {
  accessSync,
  constants,
  lstatSync,
  mkdirSync,
  mkdtempSync,
  readFileSync,
  realpathSync,
  statSync,
  writeFileSync,
} from 'node:fs';
import { dirname, join, resolve, sep } from 'node:path';
import { fileURLToPath } from 'node:url';

const usage = `node scripts/first-run/start.mjs [--check | --demo | --feedback-template] [--json] [选项]
  --check                      仅检查本地环境（默认），不运行 axon
  --demo                       检查后使用本树 target/debug/axon 或 --bin 离线演示并回放
  --feedback-template          只打印空白试用表，不收集或发送数据
  --json                       输出单个 JSON 对象
  --help                       显示帮助

增强选项（启用任一项即进入增强校验模式）：
  --bin <path>                 指定 axon 可执行文件路径（不回退到 PATH）
  --manifest <path>            指定构建清单 JSON，校验磁盘与程序自报身份一致
  --expected-sha256 <hex>      期望的二进制 SHA-256 指纹
  --expected-commit <commit>   期望的 Git 提交号（支持 >=7 位小写十六进制前缀）
  --work-dir <dir>             指定演示产物输出根目录（默认 .local/runs）
  --port <1-65535>             检查 127.0.0.1:<port> 是否空闲（只读探测，不杀进程）
  --pool-config <path>         只读检查模型池配置（TOML/JSON，禁止收费回退，不打印密钥）
  --require-model              要求至少 1 个可用免费模型槽位，否则失败退出

演示需要 Windows LPAC + Job。每次在 .local/runs 或 --work-dir 下新建目录并保留数据库。
可用 AXON_FIRST_RUN_DIR 指定 .local/runs 内的子目录。`;

const build = 'cargo build --locked --offline -p axon-cli --bin axon --target-dir target';
const command = 'node scripts/first-run/start.mjs';
const retry = command + ' --demo';
const OFFLINE_NOTICE = '当前无可用模型，仅执行离线本地演示与只读回放；不连接任何外部或收费服务，预算为逻辑单位。';

const VALUE_FLAGS = new Map([
  ['--bin', 'bin'],
  ['--manifest', 'manifest'],
  ['--expected-sha256', 'expectedSha256'],
  ['--expected-commit', 'expectedCommit'],
  ['--work-dir', 'workDir'],
  ['--port', 'port'],
  ['--pool-config', 'poolConfig'],
]);

const MODES = new Set(['--help', '--check', '--demo', '--feedback-template']);

function fail(stage, error, next, exitCode = 1, code = undefined) {
  const result = { ok: false, stage, exitCode, error, next };
  if (code) result.code = code;
  return result;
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
  return {
    ok: true,
    stage,
    exitCode: 0,
    runId,
    statesMatch: data.statesMatch,
    dbTablesMatch: data.dbTablesMatch,
    conservationOk: data.conservationOk,
  };
}

function atLeast(version, major, minor) {
  const [a, b] = String(version || '').split('.').map(Number);
  return a > major || (a === major && b >= minor);
}

function parseArgs(args) {
  const modes = [];
  const opts = {
    json: false,
    bin: null,
    manifest: null,
    expectedSha256: null,
    expectedCommit: null,
    workDir: null,
    port: null,
    poolConfig: null,
    requireModel: false,
  };
  let enhanced = false;

  for (let i = 0; i < args.length; i++) {
    const arg = args[i];
    if (arg === '--json') {
      opts.json = true;
      continue;
    }
    if (arg === '--require-model') {
      opts.requireModel = true;
      enhanced = true;
      continue;
    }
    if (MODES.has(arg)) {
      modes.push(arg);
      continue;
    }
    if (VALUE_FLAGS.has(arg)) {
      const nextVal = args[i + 1];
      if (typeof nextVal !== 'string' || !nextVal.trim() || nextVal.startsWith('--')) {
        return { error: fail('usage', `参数 ${arg} 缺少有效取值`, command + ' --help', 2) };
      }
      opts[VALUE_FLAGS.get(arg)] = nextVal;
      enhanced = true;
      i += 1;
      continue;
    }
    return { error: fail('usage', '参数未知或互斥', command + ' --help', 2) };
  }

  if (modes.length > 1) {
    return { error: fail('usage', '参数未知或互斥', command + ' --help', 2) };
  }

  const mode = modes[0] ?? '--check';

  if (opts.port !== null) {
    if (!/^\d+$/.test(opts.port)) {
      return { error: fail('usage', `--port 必须为 1 到 65535 之间的整数：${opts.port}`, command + ' --help', 2) };
    }
    const portNum = Number(opts.port);
    if (!Number.isInteger(portNum) || portNum < 1 || portNum > 65535) {
      return { error: fail('usage', `--port 必须为 1 到 65535 之间的整数：${opts.port}`, command + ' --help', 2) };
    }
    opts.port = portNum;
  }

  return { mode, opts, enhanced };
}

function inspectLegacy(io) {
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
  const info = {
    git,
    node: io.node,
    rustc,
    cargo,
    head,
    binary,
    available,
    isolation: 'Windows LPAC + Job 仅在实际运行时验证',
  };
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

function normalizeHex(value) {
  return typeof value === 'string' ? value.trim().toLowerCase() : '';
}

function commitMatches(expected, actual, allowPrefix = false) {
  if (typeof expected !== 'string' || typeof actual !== 'string') return false;
  const expRaw = expected.trim();
  const act = actual.trim().toLowerCase();
  if (!expRaw || !act) return false;
  if (expRaw.toLowerCase() === act) return true;
  if (allowPrefix && expRaw.length >= 7 && /^[0-9a-f]+$/.test(expRaw) && act.startsWith(expRaw)) {
    return true;
  }
  return false;
}

function verifyIdentity(io, binary, opts) {
  const wantsIdentity = Boolean(opts.manifest || opts.expectedSha256 || opts.expectedCommit);
  if (!wantsIdentity) {
    return { ok: true, identity: { verified: false, skipped: true } };
  }

  const baseDir = io.cwd ?? io.root;
  const readFileFn = io.readFile ?? (file => readFileSync(file, 'utf8'));
  const sha256Fn = io.sha256File ?? (file => createHash('sha256').update(readFileSync(file)).digest('hex'));

  let manifest = null;
  const manifestPath = opts.manifest ? resolve(baseDir, opts.manifest) : null;
  if (manifestPath) {
    try {
      manifest = JSON.parse(readFileFn(manifestPath));
    } catch (err) {
      return {
        ok: false,
        identity: { verified: false, binary, manifest: manifestPath },
        failure: fail(
          'identity',
          '无法读取或解析构建清单文件：' + (err?.message || String(err)),
          '请确认 --manifest 指向有效的 JSON 构建清单文件',
          1,
          'BINARY_MISMATCH',
        ),
      };
    }
  }

  let diskSha256;
  try {
    diskSha256 = normalizeHex(sha256Fn(binary));
    if (!diskSha256) throw new Error('SHA-256 为空');
  } catch (err) {
    return {
      ok: false,
      identity: { verified: false, binary, manifest: manifestPath },
      failure: fail(
        'identity',
        '无法计算二进制文件 SHA-256：' + (err?.message || String(err)),
        '请检查 --bin 文件权限并重新核对产物',
        1,
        'BINARY_MISMATCH',
      ),
    };
  }

  const manifestSha256 = normalizeHex(manifest?.binary?.sha256);
  const manifestVersion = typeof manifest?.build?.version === 'string' ? manifest.build.version : '';
  const manifestCommit = typeof manifest?.build?.gitCommit === 'string' ? manifest.build.gitCommit : '';
  const manifestGitStatus = typeof manifest?.build?.gitStatus === 'string' ? manifest.build.gitStatus : '';
  const manifestCargoLockSha256 = normalizeHex(manifest?.build?.cargoLockSha256);

  const cliExpectedSha256 = normalizeHex(opts.expectedSha256);
  const cliExpectedCommit = typeof opts.expectedCommit === 'string' ? opts.expectedCommit.trim() : '';

  const verChild = io.run(binary, ['version', '--json']);
  if (!verChild || verChild.status !== 0 || verChild.error || verChild.signal) {
    const reason = (verChild?.error?.message || verChild?.stderr?.trim() || verChild?.signal || '无诊断输出').slice(0, 300);
    const mismatchedExp = (cliExpectedSha256 && diskSha256 !== cliExpectedSha256)
      ? cliExpectedSha256
      : (manifestSha256 && diskSha256 !== manifestSha256 ? manifestSha256 : '');
    const shaSuffix = mismatchedExp
      ? `；且磁盘 SHA-256 不一致（期望 ${mismatchedExp}，实际 ${diskSha256}，可能是同版本旧构建）`
      : '';
    return {
      ok: false,
      identity: {
        verified: false,
        binary,
        diskSha256,
        manifest: manifestPath,
        expectedSha256: cliExpectedSha256 || manifestSha256 || null,
        expectedCommit: cliExpectedCommit || manifestCommit || null,
      },
      failure: fail(
        'identity',
        '调用 axon version --json 失败：' + reason + shaSuffix,
        '请重新构建或更换有效的 axon 程序：' + build,
        1,
        'BINARY_MISMATCH',
      ),
    };
  }

  let versionJson;
  try {
    versionJson = JSON.parse(verChild.stdout);
    if (!versionJson || typeof versionJson !== 'object') throw new Error('非 JSON 对象');
  } catch {
    return {
      ok: false,
      identity: { verified: false, binary, diskSha256, manifest: manifestPath },
      failure: fail(
        'identity',
        '无法解析 axon version --json 的输出',
        '请重新构建本树程序：' + build,
        1,
        'BINARY_MISMATCH',
      ),
    };
  }

  const actualBinarySha256 = normalizeHex(versionJson.binarySha256);
  const actualVersion = typeof versionJson.version === 'string' ? versionJson.version : '';
  const actualCommit = typeof versionJson.gitCommit === 'string' ? versionJson.gitCommit : '';
  const actualGitStatus = typeof versionJson.gitStatus === 'string' ? versionJson.gitStatus : '';
  const actualCargoLockSha256 = normalizeHex(versionJson.cargoLockSha256);

  const mismatches = [];

  if (actualBinarySha256 && diskSha256 !== actualBinarySha256) {
    mismatches.push(`磁盘 SHA-256(${diskSha256}) 与程序自报 binarySha256(${actualBinarySha256}) 不一致`);
  }
  if (manifestSha256) {
    if (diskSha256 !== manifestSha256) {
      mismatches.push(`磁盘 SHA-256 与清单不一致（期望 ${manifestSha256}，实际 ${diskSha256}）`);
    }
    if (actualBinarySha256 && actualBinarySha256 !== manifestSha256) {
      mismatches.push(`程序自报 binarySha256 与清单不一致（期望 ${manifestSha256}，实际 ${actualBinarySha256}）`);
    }
  }
  if (cliExpectedSha256) {
    if (diskSha256 !== cliExpectedSha256) {
      mismatches.push(`磁盘 SHA-256 与 --expected-sha256 不一致（期望 ${cliExpectedSha256}，实际 ${diskSha256}）`);
    }
    if (actualBinarySha256 && actualBinarySha256 !== cliExpectedSha256) {
      mismatches.push(`程序自报 binarySha256 与 --expected-sha256 不一致（期望 ${cliExpectedSha256}，实际 ${actualBinarySha256}）`);
    }
  }
  if (manifestVersion && actualVersion !== manifestVersion) {
    mismatches.push(`语义版本不一致（期望 ${manifestVersion}，实际 ${actualVersion || '未知'}）`);
  }
  if (manifestCommit && !commitMatches(manifestCommit, actualCommit, false)) {
    mismatches.push(`Git 提交号与清单不一致（期望 ${manifestCommit}，实际 ${actualCommit || '未知'}）`);
  }
  if (cliExpectedCommit && !commitMatches(cliExpectedCommit, actualCommit, true)) {
    mismatches.push(`Git 提交号与 --expected-commit 不一致（期望 ${cliExpectedCommit}，实际 ${actualCommit || '未知'}）`);
  }
  if (manifestGitStatus && actualGitStatus !== manifestGitStatus) {
    mismatches.push(`工作树状态 gitStatus 不一致（期望 ${manifestGitStatus}，实际 ${actualGitStatus || '未知'}）`);
  }
  if (manifestCargoLockSha256 && actualCargoLockSha256 !== manifestCargoLockSha256) {
    mismatches.push(`Cargo.lock 指纹不一致（期望 ${manifestCargoLockSha256}，实际 ${actualCargoLockSha256 || '未知'}）`);
  }

  const expectedCommitSummary = cliExpectedCommit || manifestCommit || '未指定';
  const expectedShaSummary = cliExpectedSha256 || manifestSha256 || '未指定';

  const identity = {
    verified: mismatches.length === 0,
    binary,
    diskSha256,
    binarySha256: actualBinarySha256 || null,
    version: actualVersion || null,
    gitCommit: actualCommit || null,
    gitStatus: actualGitStatus || null,
    cargoLockSha256: actualCargoLockSha256 || null,
    manifest: manifestPath,
    expectedSha256: cliExpectedSha256 || manifestSha256 || null,
    expectedCommit: cliExpectedCommit || manifestCommit || null,
  };

  if (mismatches.length > 0) {
    const sameVersion = Boolean(manifestVersion && actualVersion && manifestVersion === actualVersion);
    const prefix = sameVersion
      ? `语义版本相同（同为 ${actualVersion}）但产物不一致（同版本程序歧义）：`
      : '产物身份校验失败：';
    const detail = `期望 commit=${expectedCommitSummary} / sha256=${expectedShaSummary}，实际 commit=${actualCommit || '未知'} / sha256=${diskSha256}`;
    const errorMsg = `${prefix}${detail}。差异：${mismatches.join('；')}`;
    return {
      ok: false,
      identity: { ...identity, mismatches },
      failure: fail(
        'identity',
        errorMsg,
        '请确认 --bin 指向与清单匹配的产物，或重新离线构建：' + build,
        1,
        'BINARY_MISMATCH',
      ),
    };
  }

  return { ok: true, identity };
}

function stripTomlComment(line) {
  let inDouble = false;
  let inSingle = false;
  let escaped = false;
  for (let i = 0; i < line.length; i++) {
    const ch = line[i];
    if (escaped) {
      escaped = false;
      continue;
    }
    if (inDouble && ch === '\\') {
      escaped = true;
      continue;
    }
    if (!inSingle && ch === '"') {
      inDouble = !inDouble;
      continue;
    }
    if (!inDouble && ch === "'") {
      inSingle = !inSingle;
      continue;
    }
    if (!inDouble && !inSingle && ch === '#') {
      return line.slice(0, i);
    }
  }
  return line;
}

function parseTomlValue(raw) {
  const val = raw.trim();
  if (val === 'true') return true;
  if (val === 'false') return false;
  if ((val.startsWith('"') && val.endsWith('"')) || (val.startsWith("'") && val.endsWith("'"))) {
    const inner = val.slice(1, -1);
    return val.startsWith('"') ? inner.replace(/\\(["\\])/g, '$1') : inner;
  }
  if (/^-?\d+(\.\d+)?$/.test(val)) return Number(val);
  return val;
}

function parsePoolToml(text) {
  const endpoints = [];
  const cli_accounts = [];
  let current = null;

  for (const rawLine of text.split(/\r?\n/)) {
    const line = stripTomlComment(rawLine).trim();
    if (!line) continue;
    const arrayHeader = line.match(/^\[\[\s*([A-Za-z0-9_.-]+)\s*\]\]$/);
    if (arrayHeader) {
      const name = arrayHeader[1];
      if (name === 'endpoints') {
        current = {};
        endpoints.push(current);
      } else if (name === 'cli_accounts') {
        current = {};
        cli_accounts.push(current);
      } else {
        current = null;
      }
      continue;
    }
    if (/^\[[^\]]+\]$/.test(line)) {
      current = null;
      continue;
    }
    if (!current) continue;
    const kv = line.match(/^([A-Za-z0-9_-]+)\s*=\s*(.+)$/);
    if (!kv) continue;
    current[kv[1]] = parseTomlValue(kv[2]);
  }
  return { endpoints, cli_accounts };
}

function isLoopbackUrl(urlStr) {
  if (typeof urlStr !== 'string' || !urlStr.trim()) return false;
  try {
    const parsed = new URL(urlStr.trim());
    const host = parsed.hostname.toLowerCase();
    return host === 'localhost' || host === '127.0.0.1' || host === '::1' || host === '[::1]' || host.startsWith('127.');
  } catch {
    return false;
  }
}

function hasEnvSecret(env, keyEnv) {
  if (typeof keyEnv !== 'string' || !keyEnv.trim()) return false;
  const val = env?.[keyEnv.trim()];
  return typeof val === 'string' && val.trim().length > 0;
}

function inspectModels(io, poolConfigArg) {
  const baseOffline = (reason) => ({
    available: false,
    freeSlots: 0,
    paidFallbackBlocked: true,
    offlineDemoAllowed: true,
    reason,
  });

  if (!poolConfigArg) {
    return baseOffline('未指定 --pool-config，当前以离线本地模式运行（已禁止收费回退）。');
  }

  const baseDir = io.cwd ?? io.root;
  const readFileFn = io.readFile ?? (file => readFileSync(file, 'utf8'));
  const env = io.env ?? process.env;
  const configPath = resolve(baseDir, poolConfigArg);

  let rawText;
  try {
    rawText = readFileFn(configPath);
  } catch {
    return baseOffline('模型池配置文件不存在或无法读取，当前仅允许离线本地演示（已禁止收费回退）。');
  }

  let parsed;
  const trimmed = String(rawText || '').trim();
  if (!trimmed) {
    return baseOffline('模型池配置为空，未发现可用免费槽位（已禁止收费回退）。');
  }

  try {
    if (trimmed.startsWith('{') || configPath.toLowerCase().endsWith('.json')) {
      parsed = JSON.parse(trimmed);
    } else {
      parsed = parsePoolToml(trimmed);
    }
  } catch {
    return baseOffline('模型池配置解析失败，未发现可用免费槽位（已禁止收费回退）。');
  }

  const endpoints = Array.isArray(parsed?.endpoints) ? parsed.endpoints : [];
  const cliAccounts = Array.isArray(parsed?.cli_accounts)
    ? parsed.cli_accounts
    : (Array.isArray(parsed?.cliAccounts) ? parsed.cliAccounts : []);

  let freeSlots = 0;

  for (const ep of endpoints) {
    if (!ep || typeof ep !== 'object') continue;
    if (ep.enabled === false) continue;
    const tier = ep.cost_tier ?? ep.costTier;
    if (tier !== 'free_pool') continue;
    const url = ep.base_url ?? ep.baseUrl ?? ep.url ?? ep.endpoint ?? '';
    const keyEnv = ep.key_env ?? ep.keyEnv ?? ep.api_key_env ?? ep.apiKeyEnv ?? '';
    if (isLoopbackUrl(url) || hasEnvSecret(env, keyEnv)) {
      freeSlots += 1;
    }
  }

  for (const acct of cliAccounts) {
    if (!acct || typeof acct !== 'object') continue;
    if (acct.enabled === false) continue;
    const tier = acct.cost_tier ?? acct.costTier;
    if (tier !== 'free_pool') continue;
    const keyEnv = acct.key_env ?? acct.keyEnv ?? acct.api_key_env ?? acct.apiKeyEnv ?? '';
    if (!keyEnv || hasEnvSecret(env, keyEnv)) {
      freeSlots += 1;
    }
  }

  if (freeSlots > 0) {
    return {
      available: true,
      freeSlots,
      paidFallbackBlocked: true,
      offlineDemoAllowed: true,
      reason: `检测到 ${freeSlots} 个可用免费池槽位（已禁止收费回退）。`,
    };
  }

  return baseOffline('模型池配置中无可用免费池槽位（已禁止收费回退）。');
}

function probeDoctor(io, binary) {
  try {
    const child = io.run(binary, ['doctor', '--json']);
    if (!child || typeof child.stdout !== 'string' || !child.stdout.trim()) {
      return {
        ok: false,
        l0GuardOk: null,
        vmBackendImplemented: null,
        os: process.platform,
        windowsBuild: null,
      };
    }
    const data = JSON.parse(child.stdout);
    return {
      ok: Boolean(child.status === 0 && (data?.ok ?? true)),
      l0GuardOk: data?.l0CommandGuard?.ok ?? data?.l0GuardOk ?? data?.l0_guard_ok ?? data?.l0Guard?.ok ?? null,
      vmBackendImplemented: data?.vmBackendImplemented ?? data?.vm_backend_implemented ?? data?.vm?.implemented ?? null,
      os: data?.host?.os ?? data?.os ?? data?.platform ?? process.platform,
      windowsBuild: data?.host?.windowsBuild ?? data?.windowsBuild ?? data?.windows_build ?? null,
    };
  } catch {
    return {
      ok: false,
      l0GuardOk: null,
      vmBackendImplemented: null,
      os: process.platform,
      windowsBuild: null,
    };
  }
}

function quoteArg(arg) {
  return /\s/.test(arg) ? `"${arg}"` : arg;
}

function runEnhanced(mode, opts, io) {
  const startedAt = Date.now();
  function probe(file, args = ['--version']) {
    const child = io.run(file, args);
    return child && child.status === 0 ? String(child.stdout || '').trim() : '';
  }

  const baseDir = io.cwd ?? io.root;
  const explicitBin = Boolean(opts.bin);
  const binary = explicitBin
    ? resolve(baseDir, opts.bin)
    : join(io.root, 'target', 'debug', process.platform === 'win32' ? 'axon.exe' : 'axon');

  const git = probe('git');
  const head = git ? probe('git', ['rev-parse', '--verify', 'HEAD']) : '';
  const rustc = probe('rustc');
  const cargo = probe('cargo');
  const available = io.isExecutable(binary);

  const info = {
    git,
    node: io.node,
    rustc,
    cargo,
    head,
    binary,
    available,
    isolation: 'Windows LPAC + Job 仅在实际运行时验证',
  };

  const checkCmd = command + ' --check';

  if (!atLeast(io.node, 18, 1)) {
    return {
      ...info,
      ...fail('check', '请使用支持 --test 的 Node.js 18.1 或更高版本', checkCmd, 1, 'NODE_TOO_OLD'),
    };
  }

  const missingGit = !git || (!explicitBin && !head);
  if ((!explicitBin || mode === '--demo') && missingGit) {
    return {
      ...info,
      ...fail(
        'check',
        '未检测到可用的 Git（运行 --demo 需要安装 Git）或当前目录不是有效的 Git 工作树',
        '请检查 Git 安装并运行 git status；若仅检查解包产物，可使用 --bin <路径> --check',
        1,
        'MISSING_GIT',
      ),
    };
  }

  if (!available) {
    const ready = cargo && atLeast(rustc.split(' ')[1] || '', 1, 89);
    const reason = explicitBin
      ? `指定的 axon 程序不存在或不可执行：${binary}`
      : '未找到可用的本树程序。' + (ready ? '' : '请先检查 Rust 1.89+ 和 Cargo。');
    const nextHint = explicitBin ? `请检查 --bin 路径，或离线构建：${build}` : build;
    return { ...info, ...fail('check', reason, nextHint, 1, 'MISSING_BINARY') };
  }

  const idCheck = verifyIdentity(io, binary, opts);
  if (!idCheck.ok) {
    return { ...info, identity: idCheck.identity, ...idCheck.failure };
  }
  const { identity } = idCheck;

  let portStatus = null;
  if (opts.port !== null) {
    const checkPortFn = io.checkPort ?? defaultCheckPort;
    const rawPort = checkPortFn(opts.port);
    const portFree = typeof rawPort === 'boolean' ? rawPort : Boolean(rawPort?.available ?? rawPort?.ok ?? false);
    if (!portFree) {
      const nextPort = opts.port < 65535 ? opts.port + 1 : opts.port - 1;
      return {
        ...info,
        identity,
        port: { port: opts.port, available: false },
        ...fail(
          'port',
          `端口 127.0.0.1:${opts.port} 已被占用，不会终止现有进程`,
          `请改用 --port ${nextPort}，或运行 axon daemon status --port ${opts.port} 查看占用情况`,
          1,
          'PORT_IN_USE',
        ),
      };
    }
    portStatus = { port: opts.port, available: true };
  }

  const models = inspectModels(io, opts.poolConfig);
  if (opts.requireModel && !models.available) {
    return {
      ...info,
      identity,
      ...(portStatus ? { port: portStatus } : {}),
      models,
      ...fail(
        'model',
        '当前无可用免费模型槽位，且指定了 --require-model（已禁止收费回退）。' + (models.reason || ''),
        '移除 --require-model 运行离线演示，或配置本地免费模型：axon mcp --workspace . --free-model 8080/local-model --config',
        1,
        'NO_MODEL_AVAILABLE',
      ),
    };
  }

  const offlineDemo = !models.available;
  const offlineNotice = offlineDemo ? OFFLINE_NOTICE : null;
  const doctorSummary = probeDoctor(io, binary);

  const enhancedFields = {
    identity,
    ...(portStatus ? { port: portStatus } : {}),
    models,
    offlineDemo,
    offlineNotice,
    doctorSummary,
  };

  if (mode === '--check') {
    return {
      ...info,
      ...enhancedFields,
      ok: true,
      stage: 'check',
      exitCode: 0,
      next: retry,
    };
  }

  let db;
  try {
    if (opts.workDir) {
      const targetDir = resolve(baseDir, opts.workDir);
      db = typeof io.newDatabaseIn === 'function'
        ? io.newDatabaseIn(targetDir)
        : (typeof io.newDatabase === 'function' ? io.newDatabase() : defaultNewDatabaseIn(targetDir));
    } else {
      db = io.newDatabase();
    }
  } catch (err) {
    return {
      ...info,
      ...enhancedFields,
      ...fail('database', '检查输出目录写权限和空间。' + err.message, retry),
    };
  }

  const outputDir = dirname(db);
  const summaryFile = join(outputDir, 'summary.json');

  const demo = judge('demo', io.run(binary, ['demo', '--db', db, '--json']));
  if (!demo.ok) {
    const elapsedMs = Math.max(0, Date.now() - startedAt);
    const failedResult = {
      ...info,
      ...enhancedFields,
      outputDir,
      db,
      summaryFile,
      elapsedMs,
      ...demo,
    };
    if (typeof io.writeJson === 'function') {
      try {
        io.writeJson(summaryFile, failedResult);
      } catch {
        // Best-effort summary write on failure.
      }
    }
    return failedResult;
  }

  const { runId } = demo;
  const replay = judge('replay', io.run(binary, ['replay', '--db', db, '--run-id', runId, '--json']), runId);
  const elapsedMs = Math.max(0, Date.now() - startedAt);
  const replayCommand = `${quoteArg(binary)} replay --db ${quoteArg(db)} --run-id ${quoteArg(runId)} --json`;
  const inspectCommand = `${quoteArg(binary)} inspect --db ${quoteArg(db)} --run-id ${quoteArg(runId)} --json`;

  const finalResult = {
    ...info,
    ...enhancedFields,
    outputDir,
    db,
    summaryFile,
    runId,
    replayCommand,
    inspectCommand,
    elapsedMs,
    ...replay,
  };

  if (typeof io.writeJson === 'function') {
    io.writeJson(summaryFile, finalResult);
  }

  return finalResult;
}

export function firstRun(args, io) {
  const parsed = parseArgs(args);
  if (parsed.error) return parsed.error;
  const { mode, opts, enhanced } = parsed;

  if (mode === '--help') return { ok: true, exitCode: 0, help: usage };
  if (mode === '--feedback-template') {
    return {
      ok: true,
      exitCode: 0,
      feedback: {
        completed: null,
        neededHelp: null,
        wouldReuse: null,
        maintenanceMinutes: null,
      },
    };
  }

  if (enhanced) {
    return runEnhanced(mode, opts, io);
  }

  const report = inspectLegacy(io);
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
    const binLabel = report.identity?.verified
      ? '（身份已校验）'
      : (available ? '（构建来源未验证）' : '（不可用）');
    lines.push(
      `${git || 'Git 未检测到'} | Node ${node} | ${rustc || 'Rust 未检测到'} | ${cargo || 'Cargo 未检测到'}`,
      '工作树 HEAD ' + (head || '未知'),
      'axon ' + binary + binLabel,
      isolation,
    );
  }
  if (report.identity?.verified) {
    const { version, gitCommit, diskSha256 } = report.identity;
    lines.push(`产物身份 version=${version || '未知'} | commit=${gitCommit || '未知'} | sha256=${diskSha256 || '未知'}`);
  }
  if (report.port) {
    lines.push(`端口 127.0.0.1:${report.port.port} ${report.port.available ? '可用' : '已被占用'}`);
  }
  if (report.models) {
    lines.push(
      `模型池 ${report.models.available ? `可用（免费槽位 ${report.models.freeSlots}，禁止收费回退）` : '离线模式（免费槽位 0，禁止收费回退）'}`,
    );
  }
  if (report.offlineNotice) lines.push(report.offlineNotice);
  if (report.doctorSummary) {
    const d = report.doctorSummary;
    lines.push(
      `自检 doctor ${d.ok ? '通过' : '未完全通过'} | OS ${d.os || '未知'} | L0Guard ${d.l0GuardOk ?? '未知'} | VM ${d.vmBackendImplemented ?? '未知'}`,
    );
  }
  if (report.outputDir) lines.push('输出目录 ' + report.outputDir);
  if (report.db) lines.push('数据库 ' + report.db);
  if (report.summaryFile) lines.push('摘要文件 ' + report.summaryFile);
  if (report.runId) lines.push('run_id ' + report.runId);
  if (typeof report.elapsedMs === 'number') lines.push('耗时 ' + report.elapsedMs + ' ms');
  if (report.replayCommand) lines.push('回放命令 ' + report.replayCommand);
  if (report.inspectCommand) lines.push('查看命令 ' + report.inspectCommand);
  if (!report.ok) {
    const codePart = report.code ? `，${report.code}` : '';
    lines.push(`${report.stage} 失败（退出码 ${report.exitCode}${codePart}） ${report.error}`);
  } else if (report.stage === 'replay') {
    lines.push('演示已交付，回放的状态、数据表和预算守恒校验均通过。');
  }
  if (report.next) lines.push('下一步  ' + report.next);
  return lines.join('\n');
}

function defaultCheckPort(port) {
  const script = `
const net = require('node:net');
const s = net.createServer();
s.once('error', (err) => {
  process.stderr.write(String((err && (err.code || err.message)) || 'ERROR'));
  process.exit(err && err.code === 'EADDRINUSE' ? 48 : 1);
});
s.listen(${Number(port)}, '127.0.0.1', () => {
  s.close(() => process.exit(0));
});
`;
  const child = spawnSync(process.execPath, ['-e', script], {
    shell: false,
    encoding: 'utf8',
    timeout: 5000,
    windowsHide: true,
    stdio: ['ignore', 'pipe', 'pipe'],
  });
  if (child.status === 0) return { available: true, port };
  if (child.status === 48) return { available: false, port, code: 'EADDRINUSE' };
  const errMsg = (child.error?.message || child.stderr?.trim() || 'port probe failed').slice(0, 200);
  return { available: false, port, code: 'PROBE_ERROR', error: errMsg };
}

function defaultNewDatabaseIn(dir) {
  const resolvedDir = resolve(dir);
  mkdirSync(resolvedDir, { recursive: true, mode: 0o700 });
  return join(mkdtempSync(join(resolvedDir, 'first-run-')), 'demo.db');
}

function localIO() {
  const root = realpathSync(fileURLToPath(new URL('../../', import.meta.url)));
  return {
    root,
    cwd: process.cwd(),
    node: process.versions.node,
    env: process.env,
    run: (file, args) => spawnSync(file, args, {
      cwd: root,
      encoding: 'utf8',
      windowsHide: true,
      shell: false,
      stdio: ['ignore', 'pipe', 'pipe'],
    }),
    isExecutable(file) {
      try {
        accessSync(file, constants.X_OK);
        return !lstatSync(file).isSymbolicLink() && statSync(file).isFile();
      } catch {
        return false;
      }
    },
    sha256File(file) {
      return createHash('sha256').update(readFileSync(file)).digest('hex');
    },
    readFile(file) {
      return readFileSync(file, 'utf8');
    },
    checkPort: defaultCheckPort,
    newDatabaseIn: defaultNewDatabaseIn,
    writeJson(file, data) {
      writeFileSync(file, JSON.stringify(data, null, 2) + '\n', 'utf8');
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
