/**
 * DSH Host 插件：parquet_compare 工具（parquet 双份数据一致性对比的薄封装）。
 *
 * 只依赖 Node 内置模块（不 import 任何 @deepseek-ai 包），
 * 实际对比由工作区里的 Python 包 `parquet_compare` 完成。
 */
import { spawn } from 'node:child_process';
import { existsSync, mkdtempSync, rmdirSync, unlinkSync } from 'node:fs';
import { tmpdir } from 'node:os';
import path from 'node:path';
import { fileURLToPath } from 'node:url';

const PLUGIN_DIR = path.dirname(fileURLToPath(import.meta.url));
const MAX_OUTPUT = 400_000; // 捕获输出上限，防止失控

const DEFAULT_CONFIG = {
  python: '', // 显式指定解释器；空 = 自动探测
  moduleDir: '', // parquet_compare 包所在目录；空 = 自动探测
  timeoutMs: 600_000, // 单次对比最长运行时间
};

export const name = 'tool-parquet-compare';
export const inject = ['tools'];

const TOOL_NAME = 'parquet_compare';

const PARAMETERS = {
  type: 'object',
  additionalProperties: false,
  properties: {
    golden: {
      type: 'string',
      description: '金标路径：原始代码产出的 parquet 文件或目录（绝对路径或工作区相对路径）',
    },
    candidate: {
      type: 'string',
      description: '候选路径：修改后代码产出的 parquet 文件或目录',
    },
    ignore_columns: {
      type: 'string',
      description: '忽略的列名，逗号分隔（如随机 id、写入时间戳列）',
    },
    ignore_column_order: {
      type: 'boolean',
      description: '忽略列顺序差异；同名列仍逐列比较',
    },
    ignore_nullability: {
      type: 'boolean',
      description: '忽略列可空性（nullable）差异',
    },
    type_mode: {
      type: 'string',
      description: 'exact（默认，Arrow 类型必须完全一致）或 lossless（string/large_string 等价）',
    },
    float_tol: {
      type: 'number',
      description: '浮点绝对容差，默认 0 表示要求完全相等',
    },
    nan_equal: {
      type: 'boolean',
      description: 'NaN==NaN 是否视为相等，默认 true',
    },
    max_samples: {
      type: 'integer',
      description: '最多返回多少条具体差异样本，默认 20',
    },
    batch_size: {
      type: 'integer',
      description: '每次读取的行数，默认 131072（只影响内存/速度）',
    },
    align: {
      type: 'string',
      description:
        'position（默认，按文件/位置逐行逐列）/ key（按主键对齐）/ multiset（按行多重集）；key、multiset 为数据集级对比，忽略文件切分与行顺序，需要 duckdb',
    },
    key_columns: {
      type: 'string',
      description: 'align=key 时的主键列，逗号分隔（要求两侧非空且唯一）',
    },
    workers: {
      type: 'integer',
      description: 'position 模式文件对并行数；0=自动（min(CPU, 文件数, 8)）',
    },
    fast_path: {
      type: 'boolean',
      description: '字节完全相同的文件跳过解码，默认 true；传 false 可关闭',
    },
    json_report: {
      type: 'string',
      description: '可选：把完整 JSON 报告写到该路径',
    },
  },
  required: ['golden', 'candidate'],
};

const OUTPUT_SCHEMA = {
  type: 'object',
  additionalProperties: false,
  properties: {
    consistent: { type: 'boolean', description: '两份数据是否完全一致' },
    exitCode: { type: 'integer', description: '对比进程退出码：0 一致 / 1 有差异' },
    text: { type: 'string', description: '人读的中文对比报告' },
    reportFile: { type: 'string', description: 'JSON 报告路径（可能为空）' },
  },
  required: ['consistent', 'exitCode', 'text'],
};

function moduleParentCandidates() {
  const result = [];
  let dir = PLUGIN_DIR;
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
  for (const base of moduleParentCandidates()) {
    candidates.push(path.join(base, 'parquet_compare'));
    candidates.push(path.join(base, 'dsh-plugins', 'parquet-compare', 'parquet_compare'));
  }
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
    const append = (stream, chunk) => {
      const text = chunk.toString('utf8');
      if (stream === 'out' && stdout.length < MAX_OUTPUT) stdout += text;
      if (stream === 'err' && stderr.length < MAX_OUTPUT) stderr += text;
    };
    child.stdout.on('data', (chunk) => append('out', chunk));
    child.stderr.on('data', (chunk) => append('err', chunk));
    let timer;
    const cleanup = () => {
      if (timer) clearTimeout(timer);
    };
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
      cleanup();
      resolve({ code: -1, stdout, stderr: `${stderr}${error.message}` });
    });
    child.on('close', (code) => {
      cleanup();
      resolve({ code: code ?? -1, stdout, stderr });
    });
    options.onSpawn?.(child);
  });
}

function pythonCandidates(config, moduleParent) {
  const list = [];
  const add = (value) => {
    if (value && !list.includes(value)) list.push(value);
  };
  add(config.python);
  add(process.env.DSH_PARQUET_COMPARE_PYTHON);
  for (const base of moduleParentCandidates()) {
    add(path.join(base, '.venv-parquet-compare', 'Scripts', 'python.exe'));
    add(path.join(base, '.venv-parquet-compare', 'bin', 'python'));
    add(path.join(base, 'parquet_compare', '.venv', 'Scripts', 'python.exe'));
  }
  add('python');
  add('py');
  add('python3');
  return list;
}

async function detectPython(config) {
  const tried = [];
  for (const candidate of pythonCandidates(config, PLUGIN_DIR)) {
    if (candidate.includes(path.sep) && !existsSync(candidate)) continue;
    tried.push(candidate);
    const result = await runCommand(
      candidate,
      ['-c', 'import pyarrow; print("parquet_compare_ok")'],
      { timeoutMs: 20_000 },
    );
    if (result.code === 0 && result.stdout.includes('parquet_compare_ok')) {
      return candidate;
    }
  }
  throw new Error(
    '找不到带 pyarrow 的 Python 解释器。请在插件 config.python 指定解释器，' +
      '或设置环境变量 DSH_PARQUET_COMPARE_PYTHON，或在该工作区创建 ' +
      '.venv-parquet-compare（python -m venv .venv-parquet-compare && ' +
      '.venv-parquet-compare\\Scripts\\pip install pyarrow）。已尝试: ' +
      (tried.join(', ') || '(无)'),
  );
}

export function apply(ctx, rawConfig = {}) {
  const config = { ...DEFAULT_CONFIG, ...(rawConfig ?? {}) };
  let pythonPromise;
  let moduleDir;
  const getPython = () => (pythonPromise ??= detectPython(config));

  const tool = {
    name: TOOL_NAME,
    description:
      '对比两份 parquet 数据（金标=原始代码产出，候选=修改后代码产出），逐行逐列校验一致性，' +
      '并单独校验 schema/Arrow 字段类型/可空性/列顺序/行数/文件集合。返回中文报告与是否一致。',
    parameters: PARAMETERS,
    output: {
      schema: OUTPUT_SCHEMA,
      render: (_args, value) => [{ type: 'text', text: value.text }],
    },
    isConcurrencySafe: () => true,
    async execute(args, exec) {
      const signal = exec?.signal;
      moduleDir ??= findModuleDir(config.moduleDir);
      if (!moduleDir) {
        throw new Error(
          '找不到 parquet_compare Python 包。请在插件 config.moduleDir 指定包含 compare.py 的目录。',
        );
      }
      const python = await getPython();

      const moduleRoot = path.dirname(moduleDir);
      // 默认 JSON 报告写到工作区临时目录：Host 派生的子进程对系统 TEMP 可能没有写权限。
      let tempDir;
      let jsonPath = args.json_report ? String(args.json_report) : undefined;
      if (!jsonPath) {
        try {
          tempDir = mkdtempSync(path.join(moduleRoot, '.parquet-compare-tmp-'));
          jsonPath = path.join(tempDir, 'report.json');
        } catch {
          jsonPath = path.join(tmpdir(), `parquet-compare-${process.pid}-${Date.now()}.json`);
        }
      }

      const cli = [
        '-m',
        'parquet_compare',
        String(args.golden),
        String(args.candidate),
        '--json',
        jsonPath,
      ];
      if (args.ignore_columns) cli.push('--ignore-columns', args.ignore_columns);
      if (args.ignore_column_order) cli.push('--ignore-column-order');
      if (args.ignore_nullability) cli.push('--ignore-nullability');
      if (args.type_mode) cli.push('--type-mode', args.type_mode);
      if (args.align) cli.push('--align', String(args.align));
      if (args.key_columns) cli.push('--key-cols', String(args.key_columns));
      if (typeof args.workers === 'number') cli.push('--workers', String(args.workers));
      if (args.fast_path === false) cli.push('--no-fast-path');
      if (typeof args.float_tol === 'number') cli.push('--float-tol', String(args.float_tol));
      if (args.nan_equal === false) cli.push('--no-nan-equal');
      if (typeof args.max_samples === 'number') cli.push('--max-samples', String(args.max_samples));
      if (typeof args.batch_size === 'number') cli.push('--batch-size', String(args.batch_size));
      cli.push('--quiet');

      const env = {
        ...process.env,
        PYTHONIOENCODING: 'utf-8',
        PYTHONPATH: moduleRoot + (process.env.PYTHONPATH ? path.delimiter + process.env.PYTHONPATH : ''),
      };

      let aborted = false;
      const onAbort = () => {
        aborted = true;
      };
      signal?.addEventListener?.('abort', onAbort);
      let result;
      try {
        result = await runCommand(python, cli, {
          cwd: moduleRoot,
          env,
          timeoutMs: config.timeoutMs,
          onSpawn: (child) => {
            if (signal) {
              signal.addEventListener('abort', () => {
                try {
                  child.kill('SIGKILL');
                } catch {
                  /* ignore */
                }
              });
            }
          },
        });
      } finally {
        signal?.removeEventListener?.('abort', onAbort);
        if (!args.json_report) {
          try {
            unlinkSync(jsonPath);
          } catch {
            /* ignore */
          }
          if (tempDir) {
            try {
              rmdirSync(tempDir);
            } catch {
              /* ignore */
            }
          }
        }
      }

      if (aborted) throw new Error('parquet_compare 已取消');
      if (result.code === 2 || result.code === -1 || (result.code !== 0 && result.code !== 1)) {
        throw new Error(
          `parquet_compare 执行失败（退出码 ${result.code}）：\n` +
            (result.stderr || result.stdout || '(无输出)'),
        );
      }
      const text = [result.stdout.trim(), result.stderr.trim() && `[stderr]\n${result.stderr.trim()}`]
        .filter(Boolean)
        .join('\n\n');
      return {
        consistent: result.code === 0,
        exitCode: result.code,
        text: text || (result.code === 0 ? '一致' : '不一致'),
        ...(args.json_report ? { reportFile: String(args.json_report) } : {}),
      };
    },
  };

  ctx.effect(() => ctx.tools.register(tool));
}

export { DEFAULT_CONFIG };
