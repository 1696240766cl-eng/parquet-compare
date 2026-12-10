window.__ModuleLoader__.load({
  id: '@local/dsh-parquet-compare-ui',
  factory(require) {
    const React = require('react');
    const h = React.createElement;

    const PANEL_ID = 'parquet-compare';
    const API = '/parquet-compare';

    // ------------------------------------------------------------------ //
    // 样式（只用主题 token，跟随明暗主题）
    // ------------------------------------------------------------------ //
    const CSS = `
.pcmp-root { height: 100%; overflow: auto; background: var(--dsw-alias-bg-base); color: var(--dsw-alias-label-primary); font-size: 13px; line-height: 1.6; }
.pcmp-inner { max-width: 1080px; margin: 0 auto; padding: 28px 32px 56px; }
.pcmp-title { font-size: 20px; font-weight: 600; margin: 0 0 6px; }
.pcmp-sub { color: var(--dsw-alias-label-secondary); margin: 0 0 20px; }
.pcmp-card { background: var(--dsw-alias-bg-layer-1); border: 1px solid var(--dsw-alias-border-l1); border-radius: 12px; padding: 18px 20px; margin-bottom: 16px; }
.pcmp-label { display: block; font-weight: 600; margin: 0 0 6px; }
.pcmp-hint { color: var(--dsw-alias-label-secondary); font-size: 12px; margin: 4px 0 0; }
.pcmp-input { box-sizing: border-box; width: 100%; background: var(--dsw-alias-bg-layer-2); color: var(--dsw-alias-label-primary); border: 1px solid var(--dsw-alias-border-l1); border-radius: 8px; padding: 8px 10px; font: inherit; outline: none; }
.pcmp-input:focus { border-color: var(--dsw-alias-brand-primary); }
.pcmp-row { display: flex; gap: 12px; align-items: flex-end; }
.pcmp-row > .pcmp-grow { flex: 1; min-width: 0; }
.pcmp-field { margin-bottom: 14px; }
.pcmp-grid { display: grid; grid-template-columns: repeat(auto-fit, minmax(190px, 1fr)); gap: 12px 16px; }
.pcmp-btn { appearance: none; border: 1px solid var(--dsw-alias-border-l1); background: var(--dsw-alias-bg-layer-2); color: var(--dsw-alias-label-primary); border-radius: 8px; padding: 7px 14px; font: inherit; cursor: pointer; }
.pcmp-btn:hover { border-color: var(--dsw-alias-border-l2); }
.pcmp-btn:disabled { opacity: .55; cursor: not-allowed; }
.pcmp-btn-primary { background: var(--dsw-alias-brand-primary); border-color: transparent; color: #fff; font-weight: 600; }
.pcmp-check { display: inline-flex; align-items: center; gap: 6px; cursor: pointer; user-select: none; }
.pcmp-select { box-sizing: border-box; width: 100%; background: var(--dsw-alias-bg-layer-2); color: var(--dsw-alias-label-primary); border: 1px solid var(--dsw-alias-border-l1); border-radius: 8px; padding: 7px 8px; font: inherit; }
.pcmp-actions { display: flex; gap: 10px; align-items: center; flex-wrap: wrap; margin-top: 4px; }
.pcmp-verdict { display: inline-flex; align-items: center; gap: 8px; font-size: 17px; font-weight: 700; padding: 6px 14px; border-radius: 999px; }
.pcmp-ok { background: color-mix(in srgb, var(--dsw-alias-state-success-primary) 16%, transparent); color: var(--dsw-alias-state-success-primary); }
.pcmp-bad { background: color-mix(in srgb, var(--dsw-alias-state-error-primary) 14%, transparent); color: var(--dsw-alias-state-error-primary); }
.pcmp-dot { width: 8px; height: 8px; border-radius: 50%; background: currentColor; }
.pcmp-stats { display: grid; grid-template-columns: repeat(auto-fit, minmax(150px, 1fr)); gap: 10px; margin: 16px 0 0; }
.pcmp-stat { background: var(--dsw-alias-bg-layer-2); border: 1px solid var(--dsw-alias-border-l1); border-radius: 10px; padding: 10px 12px; }
.pcmp-stat b { display: block; font-size: 17px; font-weight: 700; }
.pcmp-stat span { color: var(--dsw-alias-label-secondary); font-size: 12px; }
.pcmp-table { width: 100%; border-collapse: collapse; margin-top: 8px; font-size: 12.5px; }
.pcmp-table th { text-align: left; font-weight: 600; color: var(--dsw-alias-label-secondary); padding: 6px 8px; border-bottom: 1px solid var(--dsw-alias-border-l1); white-space: nowrap; }
.pcmp-table td { padding: 6px 8px; border-bottom: 1px solid var(--dsw-alias-border-l1); vertical-align: top; word-break: break-all; }
.pcmp-table tr:last-child td { border-bottom: none; }
.pcmp-mono { font-family: ui-monospace, SFMono-Regular, Menlo, Consolas, monospace; }
.pcmp-error { border: 1px solid var(--dsw-alias-state-error-primary); color: var(--dsw-alias-state-error-primary); background: color-mix(in srgb, var(--dsw-alias-state-error-primary) 10%, transparent); border-radius: 10px; padding: 12px 14px; white-space: pre-wrap; word-break: break-all; }
.pcmp-muted { color: var(--dsw-alias-label-secondary); }
.pcmp-details { margin-top: 12px; }
.pcmp-details summary { cursor: pointer; color: var(--dsw-alias-label-secondary); }
.pcmp-pre { white-space: pre-wrap; word-break: break-all; background: var(--dsw-alias-bg-layer-2); border: 1px solid var(--dsw-alias-border-l1); border-radius: 8px; padding: 10px 12px; margin: 8px 0 0; font-size: 12px; }
.pcmp-chiprow { display: flex; flex-wrap: wrap; gap: 6px; margin-top: 8px; }
.pcmp-chip { border: 1px solid var(--dsw-alias-border-l1); border-radius: 999px; padding: 2px 10px; font-size: 12px; color: var(--dsw-alias-label-secondary); }
.pcmp-running { display: inline-flex; align-items: center; gap: 8px; color: var(--dsw-alias-label-secondary); }
.pcmp-spin { width: 12px; height: 12px; border-radius: 50%; border: 2px solid var(--dsw-alias-border-l2); border-top-color: var(--dsw-alias-brand-primary); animation: pcmp-spin .8s linear infinite; }
@keyframes pcmp-spin { to { transform: rotate(360deg); } }
@media (prefers-reduced-motion: reduce) { .pcmp-spin { animation: none; } }
`;

    const styleNode = () => h('style', { dangerouslySetInnerHTML: { __html: CSS } });

    // ------------------------------------------------------------------ //
    // 侧边栏图标
    // ------------------------------------------------------------------ //
    function PanelIcon(props) {
      const size = props && props.size ? props.size : 18;
      return h(
        'svg',
        {
          width: size,
          height: size,
          viewBox: '0 0 24 24',
          fill: 'none',
          stroke: 'currentColor',
          strokeWidth: 1.8,
          strokeLinecap: 'round',
          strokeLinejoin: 'round',
          'aria-hidden': true,
        },
        h('rect', { key: 'a', x: 3, y: 4, width: 7, height: 16, rx: 1.5 }),
        h('rect', { key: 'b', x: 14, y: 4, width: 7, height: 16, rx: 1.5 }),
        h('path', { key: 'c', d: 'M10 9h4M10 15h4' }),
      );
    }

    // ------------------------------------------------------------------ //
    // 小工具
    // ------------------------------------------------------------------ //
    const fmt = (value) => (typeof value === 'number' ? value.toLocaleString('zh-CN') : '0');

    function Stat(props) {
      return h('div', { className: 'pcmp-stat' }, h('b', null, props.value), h('span', null, props.label));
    }

    function Field(props) {
      return h(
        'label',
        { className: 'pcmp-field' },
        h('span', { className: 'pcmp-label' }, props.label),
        props.children,
        props.hint ? h('p', { className: 'pcmp-hint' }, props.hint) : null,
      );
    }

    function PathInput(props) {
      return h(
        'div',
        { className: 'pcmp-row' },
        h(
          'div',
          { className: 'pcmp-grow' },
          h('input', {
            className: 'pcmp-input pcmp-mono',
            value: props.value,
            onChange: (event) => props.onChange(event.target.value),
            placeholder: props.placeholder,
            spellCheck: false,
            autoComplete: 'off',
          }),
        ),
        props.onPick
          ? h('button', { type: 'button', className: 'pcmp-btn', onClick: props.onPick }, '选择目录')
          : null,
      );
    }

    function DiffsTable(props) {
      const diffs = props.diffs || [];
      if (diffs.length === 0) return null;
      return h(
        'div',
        { className: 'pcmp-card' },
        h('div', { className: 'pcmp-label' }, `差异样本（${diffs.length} 条）`),
        h(
          'table',
          { className: 'pcmp-table' },
          h(
            'thead',
            null,
            h(
              'tr',
              null,
              ['文件', '行', '列', '金标', '候选', '说明'].map((title) =>
                h('th', { key: title }, title),
              ),
            ),
          ),
          h(
            'tbody',
            null,
            diffs.map((diff, index) =>
              h(
                'tr',
                { key: index },
                h('td', { className: 'pcmp-mono' }, diff.file),
                h('td', { className: 'pcmp-mono' }, diff.row === null || diff.row === undefined ? '' : fmt(diff.row)),
                h('td', { className: 'pcmp-mono' }, diff.column || ''),
                h('td', { className: 'pcmp-mono' }, diff.golden === null ? 'null' : diff.golden || ''),
                h('td', { className: 'pcmp-mono' }, diff.candidate === null ? 'null' : diff.candidate || ''),
                h('td', null, diff.detail || ''),
              ),
            ),
          ),
        ),
      );
    }

    function ColumnsTable(props) {
      const columns = props.columns || {};
      const rows = Object.keys(columns)
        .map((name) => ({ name, ...columns[name] }))
        .sort((a, b) => b.value_diffs + b.null_diffs - (a.value_diffs + a.null_diffs))
        .slice(0, 30);
      if (rows.length === 0) return null;
      return h(
        'div',
        { className: 'pcmp-card' },
        h('div', { className: 'pcmp-label' }, '列级差异'),
        h(
          'table',
          { className: 'pcmp-table' },
          h('thead', null, h('tr', null, ['列', '值差异', 'null 差异', '涉及文件'].map((t) => h('th', { key: t }, t)))),
          h(
            'tbody',
            null,
            rows.map((row) =>
              h(
                'tr',
                { key: row.name },
                h('td', { className: 'pcmp-mono' }, row.name),
                h('td', null, fmt(row.value_diffs)),
                h('td', null, fmt(row.null_diffs)),
                h('td', null, fmt(row.files)),
              ),
            ),
          ),
        ),
      );
    }

    function ResultView(props) {
      const data = props.data;
      const report = data.report;
      const summary = (report && report.summary) || {};
      const diffs = (report && report.diffs) || [];
      const missing = (report && report.missing_files) || [];
      const extra = (report && report.extra_files) || [];
      return h(
        React.Fragment,
        null,
        h(
          'div',
          { className: 'pcmp-card' },
          h(
            'div',
            { style: { display: 'flex', alignItems: 'center', gap: 12, flexWrap: 'wrap' } },
            h(
              'span',
              { className: 'pcmp-verdict ' + (data.consistent ? 'pcmp-ok' : 'pcmp-bad') },
              h('span', { className: 'pcmp-dot' }),
              data.consistent ? '一致' : '不一致',
            ),
            h('span', { className: 'pcmp-muted' }, `退出码 ${data.exitCode} · 用时 ${(data.durationMs / 1000).toFixed(1)}s`),
            h(
              'button',
              {
                type: 'button',
                className: 'pcmp-btn',
                onClick: props.onDownload,
                disabled: !report,
                style: { marginLeft: 'auto' },
              },
              '下载 JSON 报告',
            ),
          ),
          h(
            'div',
            { className: 'pcmp-stats' },
            h(Stat, { label: '对比文件', value: fmt(summary.files_compared) }),
            h(Stat, { label: '缺失文件', value: fmt(summary.files_missing) }),
            h(Stat, { label: '多余文件', value: fmt(summary.files_extra) }),
            h(Stat, { label: 'schema 不一致文件', value: fmt(summary.schema_mismatch_files) }),
            h(Stat, { label: '行数不一致文件', value: fmt(summary.row_count_mismatch_files) }),
            h(Stat, { label: '值差异', value: fmt(summary.value_diffs) }),
            h(Stat, { label: 'null 差异', value: fmt(summary.null_diffs) }),
            summary.mode && summary.mode !== 'position'
              ? h(Stat, { label: '仅金标行', value: fmt(summary.rows_only_golden) })
              : null,
            summary.mode && summary.mode !== 'position'
              ? h(Stat, { label: '仅候选行', value: fmt(summary.rows_only_candidate) })
              : null,
            h(Stat, { label: '行数 金标 / 候选', value: `${fmt(summary.rows_golden)} / ${fmt(summary.rows_candidate)}` }),
          ),
        ),
        missing.length > 0
          ? h(
              'div',
              { className: 'pcmp-card' },
              h('div', { className: 'pcmp-label' }, '缺失文件（金标有、候选没有）'),
              h(
                'div',
                { className: 'pcmp-chiprow' },
                missing.slice(0, 50).map((name) => h('span', { key: name, className: 'pcmp-chip pcmp-mono' }, name)),
              ),
            )
          : null,
        extra.length > 0
          ? h(
              'div',
              { className: 'pcmp-card' },
              h('div', { className: 'pcmp-label' }, '多余文件（候选有、金标没有）'),
              h(
                'div',
                { className: 'pcmp-chiprow' },
                extra.slice(0, 50).map((name) => h('span', { key: name, className: 'pcmp-chip pcmp-mono' }, name)),
              ),
            )
          : null,
        h(DiffsTable, { diffs }),
        h(ColumnsTable, { columns: report && report.columns }),
        h(
          'div',
          { className: 'pcmp-details' },
          h(
            'details',
            null,
            h('summary', null, '原始输出（命令行报告）'),
            h('pre', { className: 'pcmp-pre' }, data.text || '(无输出)'),
          ),
        ),
      );
    }

    // ------------------------------------------------------------------ //
    // 主面板
    // ------------------------------------------------------------------ //
    function ComparePage(props) {
      const [golden, setGolden] = React.useState('');
      const [candidate, setCandidate] = React.useState('');
      const [ignoreColumns, setIgnoreColumns] = React.useState('');
      const [floatTol, setFloatTol] = React.useState('0');
      const [typeMode, setTypeMode] = React.useState('exact');
      const [ignoreColumnOrder, setIgnoreColumnOrder] = React.useState(false);
      const [ignoreNullability, setIgnoreNullability] = React.useState(false);
      const [maxSamples, setMaxSamples] = React.useState('20');
      const [hostModes, setHostModes] = React.useState(['position']);
      const [align, setAlign] = React.useState('position');
      const [keyColumns, setKeyColumns] = React.useState('');
      const [running, setRunning] = React.useState(false);
      const [startedAt, setStartedAt] = React.useState(0);
      const [now, setNow] = React.useState(0);
      const [result, setResult] = React.useState(null);
      const [error, setError] = React.useState('');

      React.useEffect(() => {
        let alive = true;
        fetch(API + '/health')
          .then((response) => response.json())
          .then((data) => {
            if (alive && Array.isArray(data.modes)) setHostModes(data.modes);
          })
          .catch(() => {
            /* 旧版 Host 没有 modes 字段，保持仅 position */
          });
        return () => {
          alive = false;
        };
      }, []);

      React.useEffect(() => {
        if (!running) return undefined;
        const timer = setInterval(() => setNow(Date.now()), 250);
        return () => clearInterval(timer);
      }, [running]);

      const pick = async (setter) => {
        if (typeof props.pickDirectory !== 'function') return;
        try {
          const picked = await props.pickDirectory();
          if (picked) setter(picked);
        } catch (err) {
          setError(String((err && err.message) || err));
        }
      };

      const run = async () => {
        if (!golden.trim() || !candidate.trim()) {
          setError('请填写金标路径和候选路径');
          return;
        }
        if (align === 'key' && !keyColumns.trim()) {
          setError('key 模式需要填写主键列（逗号分隔）');
          return;
        }
        setError('');
        setResult(null);
        setRunning(true);
        setStartedAt(Date.now());
        setNow(Date.now());
        try {
          const response = await fetch(API + '/run', {
            method: 'POST',
            headers: { 'Content-Type': 'application/json' },
            body: JSON.stringify({
              golden: golden.trim(),
              candidate: candidate.trim(),
              ignoreColumns: ignoreColumns.trim() || undefined,
              floatTol: Number(floatTol) || 0,
              typeMode,
              ignoreColumnOrder,
              ignoreNullability,
              maxSamples: Number(maxSamples) || 20,
              align: align !== 'position' ? align : undefined,
              keyColumns: align === 'key' ? keyColumns.trim() : undefined,
            }),
          });
          const data = await response.json();
          if (!response.ok || !data.ok) {
            setError((data && data.error) || `请求失败（HTTP ${response.status}）`);
          } else {
            setResult(data);
          }
        } catch (err) {
          setError(String((err && err.message) || err));
        } finally {
          setRunning(false);
        }
      };

      const reset = () => {
        setGolden('');
        setCandidate('');
        setIgnoreColumns('');
        setFloatTol('0');
        setTypeMode('exact');
        setIgnoreColumnOrder(false);
        setIgnoreNullability(false);
        setMaxSamples('20');
        setAlign('position');
        setKeyColumns('');
        setResult(null);
        setError('');
      };

      const download = () => {
        if (!result || !result.report) return;
        const blob = new Blob([JSON.stringify(result.report, null, 2)], { type: 'application/json' });
        const url = URL.createObjectURL(blob);
        const anchor = document.createElement('a');
        anchor.href = url;
        anchor.download = 'parquet-diff-report.json';
        anchor.click();
        setTimeout(() => URL.revokeObjectURL(url), 1000);
      };

      const elapsed = running ? ((now || startedAt) - startedAt) / 1000 : 0;

      return h(
        'div',
        { className: 'pcmp-root' },
        styleNode(),
        h(
          'div',
          { className: 'pcmp-inner' },
          h('h1', { className: 'pcmp-title' }, 'Parquet 数据一致性对比'),
          h(
            'p',
            { className: 'pcmp-sub' },
            '金标 = 原始代码产出的 parquet（只读），候选 = 修改后代码产出的 parquet。逐文件、逐列、逐行、逐单元格校验，并单独检查 Arrow 字段类型 / 可空性 / 列顺序 / 行数 / 文件集合。',
          ),
          h(
            'div',
            { className: 'pcmp-card' },
            h(
              Field,
              { label: '金标路径（原始代码产物）', hint: '本地 parquet 文件或目录；目录会递归匹配 *.parquet' },
              h(PathInput, {
                value: golden,
                onChange: setGolden,
                onPick: typeof props.pickDirectory === 'function' ? () => pick(setGolden) : undefined,
                placeholder: 'D:\\data\\stage_golden',
              }),
            ),
            h(
              Field,
              { label: '候选路径（修改后代码产物）', hint: '必须与金标来自同一份输入；建议输出到全新目录' },
              h(PathInput, {
                value: candidate,
                onChange: setCandidate,
                onPick: typeof props.pickDirectory === 'function' ? () => pick(setCandidate) : undefined,
                placeholder: 'D:\\data\\stage_new',
              }),
            ),
            h(
              'div',
              { className: 'pcmp-grid' },
              h(
                Field,
                {
                  label: '对比模式',
                  hint:
                    align === 'position'
                      ? '按文件/位置逐行逐列（输出顺序稳定时用）'
                      : '数据集级：忽略文件切分与行顺序（需要 DuckDB）',
                },
                h(
                  'select',
                  {
                    className: 'pcmp-select',
                    value: align,
                    onChange: (event) => setAlign(event.target.value),
                  },
                  h('option', { value: 'position' }, 'position（按文件/位置）'),
                  hostModes.includes('multiset')
                    ? h('option', { value: 'multiset' }, 'multiset（按行多重集）')
                    : null,
                  hostModes.includes('key') ? h('option', { value: 'key' }, 'key（按主键对齐）') : null,
                ),
              ),
              align === 'key'
                ? h(
                    Field,
                    { label: '主键列（逗号分隔）', hint: '要求两侧非空且唯一，如 id,dt' },
                    h('input', {
                      className: 'pcmp-input pcmp-mono',
                      value: keyColumns,
                      onChange: (event) => setKeyColumns(event.target.value),
                      placeholder: 'id,dt',
                      spellCheck: false,
                    }),
                  )
                : null,
              h(
                Field,
                { label: '忽略列（逗号分隔）', hint: '如随机 id / 写入时间戳列' },
                h('input', {
                  className: 'pcmp-input pcmp-mono',
                  value: ignoreColumns,
                  onChange: (event) => setIgnoreColumns(event.target.value),
                  placeholder: 'row_id,ingest_ts',
                  spellCheck: false,
                }),
              ),
              h(
                Field,
                { label: '浮点容差（0 = 精确相等）' },
                h('input', {
                  className: 'pcmp-input pcmp-mono',
                  value: floatTol,
                  onChange: (event) => setFloatTol(event.target.value),
                  placeholder: '0',
                  spellCheck: false,
                }),
              ),
              h(
                Field,
                { label: '类型模式', hint: 'exact：Arrow 类型必须完全一致' },
                h(
                  'select',
                  { className: 'pcmp-select', value: typeMode, onChange: (event) => setTypeMode(event.target.value) },
                  h('option', { value: 'exact' }, 'exact（严格）'),
                  h('option', { value: 'lossless' }, 'lossless（string 族等价）'),
                ),
              ),
              h(
                Field,
                { label: '最大差异样本数' },
                h('input', {
                  className: 'pcmp-input pcmp-mono',
                  value: maxSamples,
                  onChange: (event) => setMaxSamples(event.target.value),
                  placeholder: '20',
                  spellCheck: false,
                }),
              ),
            ),
            h(
              'div',
              { className: 'pcmp-actions' },
              h(
                'label',
                { className: 'pcmp-check' },
                h('input', {
                  type: 'checkbox',
                  checked: ignoreColumnOrder,
                  onChange: (event) => setIgnoreColumnOrder(event.target.checked),
                }),
                '忽略列顺序',
              ),
              h(
                'label',
                { className: 'pcmp-check' },
                h('input', {
                  type: 'checkbox',
                  checked: ignoreNullability,
                  onChange: (event) => setIgnoreNullability(event.target.checked),
                }),
                '忽略可空性差异',
              ),
              h('span', { style: { flex: 1 } }),
              h('button', { type: 'button', className: 'pcmp-btn', onClick: reset, disabled: running }, '清空'),
              h(
                'button',
                { type: 'button', className: 'pcmp-btn pcmp-btn-primary', onClick: run, disabled: running },
                running ? '对比中…' : '开始对比',
              ),
            ),
            running
              ? h(
                  'div',
                  { className: 'pcmp-running', style: { marginTop: 12 } },
                  h('span', { className: 'pcmp-spin' }),
                  h('span', null, `正在读取并比对 parquet… 已用时 ${elapsed.toFixed(1)}s（大目录可能要几分钟）`),
                )
              : null,
          ),
          error ? h('div', { className: 'pcmp-error' }, error) : null,
          result ? h(ResultView, { data: result, onDownload: download }) : null,
          result
            ? null
            : h(
                'div',
                { className: 'pcmp-card' },
                h('div', { className: 'pcmp-label' }, '校验规则'),
                h(
                  'ul',
                  { className: 'pcmp-muted', style: { margin: 0, paddingLeft: 18 } },
                  h('li', null, '文件集合：两边相对路径必须一一对应，缺失/多余都会报出来'),
                  h('li', null, 'schema：列名、列顺序、Arrow 字段类型（int32≠int64、timestamp 时区/单位、decimal 精度等）、可空性'),
                  h('li', null, '值：逐行逐列；null 对 null 视为相等，NaN 默认视为相等；浮点默认精确比较'),
                  h('li', null, '行数：先比元数据，再逐批流式比对，内存不随总行数增长'),
                  h('li', null, '大数据模式：multiset 按行多重集、key 按主键对齐，忽略文件切分与行顺序（需要 DuckDB）'),
                  h('li', null, '性能：字节相同的文件自动跳过解码；position 模式文件对并行读取'),
                ),
              ),
        ),
      );
    }

    return {
      inject: ['slots'],
      apply(ctx) {
        const uiWorkspace = typeof ctx.get === 'function' ? ctx.get('uiWorkspace') : undefined;
        ctx.slots.inject('sidebar.panellist', () =>
          ctx.slots.register(
            {
              name: 'sidebar.panellist',
              id: PANEL_ID,
              order: 20,
              label: () => '数据对比',
            },
            PanelIcon,
          ),
        );
        ctx.slots.inject('main', () =>
          ctx.slots.register(
            {
              name: 'main',
              key: PANEL_ID,
              inject: () => ({
                pickDirectory:
                  uiWorkspace && typeof uiWorkspace.pickDirectory === 'function'
                    ? () => uiWorkspace.pickDirectory()
                    : undefined,
              }),
            },
            ComparePage,
          ),
        );
      },
    };
  },
});
