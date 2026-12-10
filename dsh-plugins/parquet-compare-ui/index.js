/**
 * Host 半：为“数据对比”面板提供 HTTP 接口。
 *
 *   GET  /parquet-compare/health  -> { ok: true }
 *   POST /parquet-compare/run     -> 运行对比并返回 JSON 报告
 *
 * 只依赖 Node 内置模块；真正的对比由工作区 Python 包 parquet_compare 完成。
 */
import { spawn } from 'node:child_process';
import { existsSync, mkdtempSync, readFileSync, rmSync } from 'node:fs';
import path from 'node:path';
import { fileURLToPath } from 'node:url';

const PLUGIN_DIR = path.dirname(fileURLToPath(import.meta.url));
const ROUTE_PREFIX = '/parquet-compare';
const MAX_BODY = 1024 * 1024;

const DEFAULT_CONFIG = {
  python: '',
  moduleDir: '',
  timeoutMs: 1_800_000,
};

export const name = 'parquet-compare-ui';
export const inject = ['webServer'];

function ancestors(start) {
  const result = [];
  let dir = start;
  for (let i = 0; i < 6; i += 1) {
    result.push(dir);
    const parent = path.dirname(dir);
    if (parent === dir) break;
    dir = parent;
  }
  return result;
}

function findModuleDir(explicit) {
  const candidates = [];
  if (explicit) candidates.push(explicit);
  for (const base of ancestors(PLUGIN_DIR)) candidates.push(path.join(base, 'parquet_compare'));
  for (const candidate of candidates) {
    if (existsSync(path.join(candidate, 'compare.py'))) return path.resolve(candidate);
  }
  return undefined;
}

function runCommand(command, args, options = {}) {
  return new Promise((resolve) => {
    const child = spawn(command, args, {
      windowsHide: true,
      stdio: ['ignore', 'pipe', 'pipe'],
      ...options,
    });
    let stdout = '';
    let stderr = '';
    const cap = 400_000;
    child.stdout.on('data', (chunk) => {
      if (stdout.length < cap) stdout += chunk.toString('utf8');
    });
    child.stderr.on('data', (chunk) => {
      if (stderr.length < cap) stderr += chunk.toString('utf8');
    });
    let timer;
    if (options.timeoutMs) {
      timer = setTimeout(() => {
        try {
          child.kill('SIGKILL');
        } catch {
          /* ignore */
        }
      }, options.timeoutMs);
    }
    child.on('error', (error) => {
      if (timer) clearTimeout(timer);
      resolve({ code: -1, stdout, stderr: `${stderr}${error.message}` });
    });
    child.on('close', (code) => {
      if (timer) clearTimeout(timer);
      resolve({ code: code ?? -1, stdout, stderr });
    });
  });
}

function pythonCandidates(config) {
  const list = [];
  const add = (value) => {
    if (value && !list.includes(value)) list.push(value);
  };
  add(config.python);
  add(process.env.DSH_PARQUET_COMPARE_PYTHON);
  for (const base of ancestors(PLUGIN_DIR)) {
    add(path.join(base, '.venv-parquet-compare', 'Scripts', 'python.exe'));
    add(path.join(base, '.venv-parquet-compare', 'bin', 'python'));
  }
  add('python');
  add('py');
  add('python3');
  return list;
}

async function detectPython(config) {
  const tried = [];
  for (const candidate of pythonCandidates(config)) {
    if (candidate.includes(path.sep) && !existsSync(candidate)) continue;
    tried.push(candidate);
    const result = await runCommand(
      candidate,
      ['-c', 'import pyarrow; print("parquet_compare_ok")'],
      { timeoutMs: 20_000 },
    );
    if (result.code === 0 && result.stdout.includes('parquet_compare_ok')) return candidate;
  }
  throw new Error(
    '找不到带 pyarrow 的 Python 解释器。请在插件 config.python 指定，或设置环境变量 ' +
      'DSH_PARQUET_COMPARE_PYTHON，或在工作区创建 .venv-parquet-compare。已尝试: ' +
      (tried.join(', ') || '(无)'),
  );
}

function readBody(req) {
  return new Promise((resolve, reject) => {
    let data = '';
    let size = 0;
    req.on('data', (chunk) => {
      size += chunk.length;
      if (size > MAX_BODY) {
        reject(new Error('请求体过大'));
        req.destroy();
        return;
      }
      data += chunk.toString('utf8');
    });
    req.on('end', () => resolve(data));
    req.on('error', reject);
  });
}

function sendJson(res, status, payload) {
  const body = JSON.stringify(payload);
  res.writeHead(status, {
    'Content-Type': 'application/json; charset=utf-8',
    'Cache-Control': 'no-store',
  });
  res.end(body);
}

function toNumber(value, fallback) {
  return typeof value === 'number' && Number.isFinite(value) ? value : fallback;
}

function toBool(value) {
  return value === true;
}

export function apply(ctx, rawConfig = {}) {
  const config = { ...DEFAULT_CONFIG, ...(rawConfig ?? {}) };
  let pythonPromise;
  let moduleDir;

  const getPython = () => (pythonPromise ??= detectPython(config));

  async function runCompare(input) {
    const started = Date.now();
    moduleDir ??= findModuleDir(config.moduleDir);
    if (!moduleDir) {
      return { ok: false, error: '找不到 parquet_compare Python 包（config.moduleDir 未配置）' };
    }
    const moduleRoot = path.dirname(moduleDir);
    let python;
    try {
      python = await getPython();
    } catch (error) {
      return { ok: false, error: String(error?.message ?? error) };
    }

    let tempDir;
    try {
      tempDir = mkdtempSync(path.join(moduleRoot, '.parquet-compare-ui-'));
    } catch {
      tempDir = undefined;
    }
    const jsonPath = path.join(tempDir ?? moduleRoot, `report-${Date.now()}.json`);

    const args = [
      '-m',
      'parquet_compare',
      String(input.golden),
      String(input.candidate),
      '--json',
      jsonPath,
      '--quiet',
      '--max-samples',
      String(toNumber(input.maxSamples, 20)),
      '--batch-size',
      String(toNumber(input.batchSize, 131072)),
      '--float-tol',
      String(toNumber(input.floatTol, 0)),
    ];
    if (input.typeMode === 'lossless') args.push('--type-mode', 'lossless');
    if (input.ignoreColumns) args.push('--ignore-columns', String(input.ignoreColumns));
    if (toBool(input.ignoreColumnOrder)) args.push('--ignore-column-order');
    if (toBool(input.ignoreNullability)) args.push('--ignore-nullability');
    if (input.nanEqual === false) args.push('--no-nan-equal');
    if (input.align && input.align !== 'position') {
      args.push('--align', String(input.align));
      if (String(input.align) === 'key') {
        if (input.keyColumns) args.push('--key-cols', String(input.keyColumns));
        if (input.duckdbMemory) args.push('--duckdb-memory', String(input.duckdbMemory));
        if (input.duckdbTemp) args.push('--duckdb-temp', String(input.duckdbTemp));
      }
    }
    if (typeof input.workers === 'number') args.push('--workers', String(input.workers));
    if (input.fastPath === false) args.push('--no-fast-path');

    const env = {
      ...process.env,
      PYTHONIOENCODING: 'utf-8',
      PYTHONPATH: moduleRoot + (process.env.PYTHONPATH ? path.delimiter + process.env.PYTHONPATH : ''),
    };

    const result = await runCommand(python, args, {
      cwd: moduleRoot,
      env,
      timeoutMs: config.timeoutMs,
    });

    let report;
    try {
      report = JSON.parse(readFileSync(jsonPath, 'utf8'));
    } catch {
      report = undefined;
    }
    if (tempDir) {
      try {
        rmSync(tempDir, { recursive: true, force: true });
      } catch {
        /* ignore */
      }
    }

    if (result.code !== 0 && result.code !== 1) {
      return {
        ok: false,
        error: (result.stderr || result.stdout || `对比进程退出码 ${result.code}`).trim(),
        durationMs: Date.now() - started,
      };
    }
    return {
      ok: true,
      consistent: result.code === 0,
      exitCode: result.code,
      text: result.stdout.trim(),
      report,
      durationMs: Date.now() - started,
    };
  }

  ctx.effect(() =>
    ctx.webServer.register({
      kind: 'prefix',
      path: ROUTE_PREFIX,
      handler: async (req, res) => {
        const url = new URL(req.url ?? '/', 'http://localhost');
        const sub = url.pathname.slice(ROUTE_PREFIX.length) || '/';
        try {
          if (req.method === 'GET' && (sub === '/' || sub === '/health')) {
            sendJson(res, 200, {
              ok: true,
              service: 'parquet-compare',
              version: '0.2.0',
              modes: ['position', 'key', 'multiset'],
              fastPath: true,
              workers: true,
            });
            return;
          }
          if (req.method === 'POST' && sub === '/run') {
            let payload;
            try {
              payload = JSON.parse(await readBody(req));
            } catch (error) {
              sendJson(res, 400, { ok: false, error: `请求 JSON 无效: ${error.message}` });
              return;
            }
            if (typeof payload?.golden !== 'string' || !payload.golden.trim()) {
              sendJson(res, 400, { ok: false, error: '缺少金标路径 golden' });
              return;
            }
            if (typeof payload?.candidate !== 'string' || !payload.candidate.trim()) {
              sendJson(res, 400, { ok: false, error: '缺少候选路径 candidate' });
              return;
            }
            const outcome = await runCompare(payload);
            sendJson(res, 200, outcome);
            return;
          }
          sendJson(res, 404, { ok: false, error: 'not found' });
        } catch (error) {
          sendJson(res, 500, { ok: false, error: String(error?.message ?? error) });
        }
      },
    }),
  );
}

export { DEFAULT_CONFIG };
