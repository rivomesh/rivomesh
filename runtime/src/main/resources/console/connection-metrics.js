(() => {
  'use strict';

  const bridge = window.RivomeshConfiguration;
  if (!bridge) return;
  const {t} = bridge;
  const hourMillis = 60 * 60 * 1000;
  const maximumHours = 30 * 24 + 1;
  const svgNamespace = 'http://www.w3.org/2000/svg';

  bridge.register({
    connectionMetricsHistory: '指标历史', connectionMetricsHourlyAverage: '每小时平均值',
    connectionMetricsHourlyChange: '每小时增量', connectionMetricsHoursObserved: '有观测值的小时数',
    connectionMetricsLatest: '最新观测值', connectionMetricsLatestChange: '最近有记录的小时增量',
    connectionMetricsNoHistory: '所选时间内没有指标观测值。',
    connectionMetricsNoChange: '至少需要两次观测才能计算计数增量。',
    connectionMetricsNoValues: '所选时间内没有可绘制的指标值。',
    connectionMetricsGaps: '图表中的空白表示该小时没有可绘制的观测值。',
    connectionMetricsFlat: '有效观测值始终为',
    connectionMetricsTable: '每小时明细', connectionMetricsHour: '小时（UTC）',
    connectionMetricsAverage: '平均值', connectionMetricsMinimum: '最小值', connectionMetricsMaximum: '最大值',
    connectionMetricsLastValue: '末次观测值', connectionMetricsSamples: '样本数',
    connectionMetricsChange: '增量', connectionMetricsCounterTotal: '末次累计值',
    connectionMetricsIntervals: '计数区间数', connectionMetricsResets: '重置次数',
    connectionMetricsBaseline: '仅有初始计数', connectionMetricsMissing: '无观测值',
    connectionMetricsUnavailable: '不可用'
  }, {
    connectionMetricsHistory: 'Metrics history', connectionMetricsHourlyAverage: 'Hourly average',
    connectionMetricsHourlyChange: 'Hourly change', connectionMetricsHoursObserved: 'Hours with observations',
    connectionMetricsLatest: 'Latest observation', connectionMetricsLatestChange: 'Latest recorded hourly change',
    connectionMetricsNoHistory: 'No observations in this time range.',
    connectionMetricsNoChange: 'Counter change requires at least two observations.',
    connectionMetricsNoValues: 'No values are available to plot in this time range.',
    connectionMetricsGaps: 'Gaps mark hours without a value to plot.',
    connectionMetricsFlat: 'All plotted values are',
    connectionMetricsTable: 'Hourly values', connectionMetricsHour: 'Hour (UTC)',
    connectionMetricsAverage: 'Average', connectionMetricsMinimum: 'Minimum', connectionMetricsMaximum: 'Maximum',
    connectionMetricsLastValue: 'Last observation', connectionMetricsSamples: 'Samples',
    connectionMetricsChange: 'Change', connectionMetricsCounterTotal: 'Last total',
    connectionMetricsIntervals: 'Counter intervals', connectionMetricsResets: 'Resets',
    connectionMetricsBaseline: 'Baseline only', connectionMetricsMissing: 'No observations',
    connectionMetricsUnavailable: 'Unavailable'
  });

  const gaugeColumns = [
    ['connectionMetricsAverage', 'average'], ['connectionMetricsMinimum', 'minimum'],
    ['connectionMetricsMaximum', 'maximum'], ['connectionMetricsLastValue', 'latest']
  ];
  const counterColumns = [
    ['connectionMetricsChange', 'change'], ['connectionMetricsCounterTotal', 'latest'],
    ['connectionMetricsIntervals', 'intervalCount'], ['connectionMetricsResets', 'resetCount']
  ];

  function element(tag, text, className) {
    const node = document.createElement(tag);
    if (text != null) node.textContent = text;
    if (className) node.className = className;
    return node;
  }

  function svgElement(tag, attributes) {
    const node = document.createElementNS(svgNamespace, tag);
    for (const [name, value] of Object.entries(attributes)) node.setAttribute(name, value);
    return node;
  }

  function timestamp(value) {
    if (typeof value !== 'number' && typeof value !== 'string') return null;
    const result = typeof value === 'number' ? new Date(value).getTime() : Date.parse(value);
    return Number.isFinite(result) ? result : null;
  }

  function wholeCounter(value) {
    if (typeof value === 'string' && /^\d{1,40}$/.test(value)) return BigInt(value);
    return Number.isSafeInteger(value) && value >= 0 ? BigInt(value) : null;
  }

  function gauge(value) {
    return typeof value === 'number' && Number.isFinite(value) ? value : null;
  }

  function baselineOnly(bucket) {
    return bucket.change == null && wholeCounter(bucket.intervalCount) === 0n;
  }

  function hourlyRows(data) {
    const begin = timestamp(data.from);
    const end = timestamp(data.to);
    if (begin !== null && end !== null && begin >= end) return [];

    const buckets = new Map();
    let earliestBucket = Infinity;
    let latestBucket = -Infinity;
    // The backend returns at most one bucket per hour, including both partial edge hours.
    for (const bucket of Array.isArray(data.buckets) ? data.buckets.slice(0, maximumHours) : []) {
      const start = timestamp(bucket?.start);
      const count = wholeCounter(bucket?.sampleCount);
      if (start === null || start % hourMillis !== 0 || count === null || count === 0n) continue;
      buckets.set(start, bucket);
      earliestBucket = Math.min(earliestBucket, start);
      latestBucket = Math.max(latestBucket, start);
    }
    const fromHour = begin === null ? earliestBucket : Math.floor(begin / hourMillis) * hourMillis;
    const toHour = end === null ? latestBucket : Math.floor((end - 1) / hourMillis) * hourMillis;
    if (!Number.isFinite(fromHour) || !Number.isFinite(toHour) || fromHour > toHour) return [];

    const rows = [];
    const firstHour = Math.max(fromHour, toHour - (maximumHours - 1) * hourMillis);
    for (let start = firstHour; start <= toHour; start += hourMillis) {
      const bucket = buckets.get(start);
      const value = data.kind === 'COUNTER' ? wholeCounter(bucket?.change) : gauge(bucket?.average);
      rows.push({start, bucket, value});
    }
    return rows;
  }

  function formatters() {
    const locale = document.documentElement.lang.startsWith('zh') ? 'zh-CN' : 'en';
    return {
      whole: new Intl.NumberFormat(locale),
      decimal: new Intl.NumberFormat(locale, {maximumSignificantDigits: 8}),
      scale: new Intl.NumberFormat(locale, {notation: 'compact', maximumSignificantDigits: 3}),
      scientific: new Intl.NumberFormat(locale, {notation: 'scientific', maximumSignificantDigits: 3}),
      shortTime: new Intl.DateTimeFormat(locale, {month: 'short', day: 'numeric', hour: '2-digit',
        minute: '2-digit', hourCycle: 'h23', timeZone: 'UTC'}),
      dateTime: new Intl.DateTimeFormat(locale, {year: 'numeric', month: 'short', day: 'numeric', hour: '2-digit',
        minute: '2-digit', hourCycle: 'h23', timeZone: 'UTC'})
    };
  }

  const byteUnits = ['B', 'KiB', 'MiB', 'GiB', 'TiB', 'PiB', 'EiB']
    .map((suffix, index) => [1024 ** index, suffix]);
  const timeUnits = [[1e-9, 'ns'], [1e-6, 'µs'], [1e-3, 'ms'], [1, 's'],
    [60, 'min'], [3600, 'h'], [86400, 'd']];
  const quantities = {
    bytes: byteUnits,
    milliseconds: timeUnits.map(([seconds, suffix]) => [seconds * 1000, suffix]),
    nanoseconds: timeUnits.map(([seconds, suffix]) => [seconds * 1e9, suffix])
  };
  const baseUnits = {bytes: 'B', milliseconds: 'ms', nanoseconds: 'ns'};

  function measurement(value, quantity) {
    const magnitude = Math.abs(Number(value));
    const units = quantities[quantity];
    return magnitude ? units.findLast(([factor]) => magnitude >= factor) ?? units[0]
      : units.find(([, unit]) => unit === baseUnits[quantity]);
  }

  function display(value, format, unit = '', quantity) {
    if (value === null) return t('connectionMetricsUnavailable');
    if (quantity) {
      const [factor, suffix] = measurement(value, quantity);
      return `${format.decimal.format(Number(value) / factor)} ${suffix}`;
    }
    const formatted = typeof value === 'bigint' ? format.whole.format(value) : format.decimal.format(value);
    return unit ? `${formatted} ${unit}` : formatted;
  }

  function formatQuantity(value, quantity) {
    const numeric = typeof value === 'bigint' ? value : gauge(value);
    return display(numeric, formatters(), '', quantity);
  }

  function timeElement(timestampMillis, format) {
    const time = new Date(timestampMillis);
    const node = element('time', format.format(time));
    node.dateTime = time.toISOString();
    return node;
  }

  function renderSummary(rows, observed, counter, format, unit, quantity) {
    const summary = element('dl', null, 'connection-metrics-summary');
    const entry = (label, value, at = null) => {
      const group = element('div');
      group.append(element('dt', t(label)), element('dd', value));
      if (at !== null) {
        const time = element('small');
        time.append(timeElement(at, format.dateTime), ' UTC');
        group.lastElementChild.append(time);
      }
      summary.append(group);
    };

    entry('connectionMetricsHoursObserved', `${format.whole.format(observed)} / ${format.whole.format(rows.length)}`);
    const source = rows.findLast(row => counter ? row.value !== null : gauge(row.bucket?.latest) !== null);
    if (source) {
      const latest = counter ? source.value : gauge(source.bucket.latest);
      const at = counter ? source.start : timestamp(source.bucket.latestAt);
      entry(counter ? 'connectionMetricsLatestChange' : 'connectionMetricsLatest', display(latest, format, unit, quantity), at);
    }
    return summary;
  }

  function renderChart(rows, values, counter, format, unit, quantity) {
    const width = 720;
    const top = 5;
    const bottom = 139;
    const maximum = Math.max(...values);
    const minimum = Math.min(...values);
    const verticalRange = Math.max(Math.abs(maximum), Math.abs(minimum)) || 1;
    const minimumScaled = minimum / verticalRange;
    const step = maximum / verticalRange - minimumScaled;
    const figure = element('figure', null, 'connection-metrics-chart');
    if (step === 0) figure.dataset.flat = '';
    const label = t(counter ? 'connectionMetricsHourlyChange' : 'connectionMetricsHourlyAverage');
    const chart = element('div', null, 'connection-metrics-chart-frame');
    chart.setAttribute('aria-hidden', 'true');
    const scale = element('div', null, 'connection-metrics-scale');
    const area = element('div', null, 'connection-metrics-plot');
    const svg = svgElement('svg', {viewBox: `0 0 ${width} 144`, preserveAspectRatio: 'none', focusable: 'false'});
    const [axisFactor, axisUnit] = quantity ? measurement(verticalRange, quantity) : [1, unit];
    const axisValue = raw => {
      const value = raw / axisFactor;
      const magnitude = Math.abs(value);
      return (magnitude !== 0 && (magnitude < 0.001 || magnitude >= 1e15) ? format.scientific : format.scale).format(value);
    };
    const axisTicks = step === 0 ? [[(top + bottom) / 2, maximum]] : [
      [top, maximum], [(top + bottom) / 2, maximum / 2 + minimum / 2], [bottom, minimum]
    ];
    for (const [y, tick] of axisTicks) {
      svg.append(svgElement('line', {x1: 0, y1: y, x2: width, y2: y,
        class: 'connection-metrics-gridline', 'vector-effect': 'non-scaling-stroke'}));
      scale.append(element('span', axisValue(tick)));
    }

    const commands = [];
    for (let i = 0; i < rows.length; i++) {
      const value = rows[i].value;
      if (value === null) continue;
      const x = rows.length === 1 ? width / 2 : 4 + i / (rows.length - 1) * (width - 8);
      const y = step === 0 ? (top + bottom) / 2 : bottom - (Number(value) / verticalRange - minimumScaled) / step * (bottom - top);
      const begins = i === 0 || rows[i - 1].value === null;
      const ends = i === rows.length - 1 || rows[i + 1].value === null;
      commands.push(`${begins ? 'M' : 'L'}${x.toFixed(2)} ${y.toFixed(2)}`);
      if (begins && ends) commands.push('l.1 0');
    }
    svg.append(svgElement('path', {d: commands.join(' '), class: 'connection-metrics-trace',
      'vector-effect': 'non-scaling-stroke'}));

    const timeAxis = element('div', null, 'connection-metrics-time-axis');
    timeAxis.append(timeElement(rows[0].start, format.shortTime));
    if (rows.length > 1) timeAxis.append(timeElement(rows.at(-1).start, format.shortTime));
    area.append(svg, timeAxis);
    chart.append(scale, area);
    figure.append(element('figcaption', axisUnit ? `${label} (${axisUnit}, UTC)` : `${label} (UTC)`), chart);
    if (step === 0) {
      const flat = rows.find(row => row.value !== null).value;
      figure.append(element('span', t('connectionMetricsFlat') + ' ' + display(flat, format, unit, quantity),
        'connection-metrics-flat-value'));
    }
    return figure;
  }

  function renderTable(rows, counter, format, unit, quantity, label, open) {
    const toggle = element('details', null, 'connection-metrics-table');
    toggle.open = open;
    toggle.append(element('summary', t('connectionMetricsTable')));
    const scroller = element('div', null, 'connection-metrics-table-scroll');
    scroller.tabIndex = 0;
    scroller.setAttribute('role', 'region');
    scroller.setAttribute('aria-label', t('connectionMetricsTable'));
    const table = element('table');
    const caption = element('caption', label, 'sr-only');
    const thead = element('thead');
    const head = element('tr');
    const columns = [...(counter ? counterColumns : gaugeColumns), ['connectionMetricsSamples', 'sampleCount']];
    for (const heading of ['connectionMetricsHour', ...columns.map(([key]) => key)]) {
      const cell = element('th', t(heading));
      cell.scope = 'col';
      head.append(cell);
    }
    thead.append(head);
    const tbody = element('tbody');
    for (const {start, bucket} of rows) {
      const row = element('tr');
      const time = element('th');
      time.scope = 'row';
      time.append(timeElement(start, format.dateTime));
      row.append(time);
      if (!bucket) {
        const missing = element('td', t('connectionMetricsMissing'), 'connection-metrics-missing');
        missing.colSpan = columns.length;
        row.append(missing);
      } else {
        for (const [, key] of columns) {
          const isMetric = key !== 'sampleCount' && key !== 'intervalCount' && key !== 'resetCount';
          const value = counter || !isMetric ? wholeCounter(bucket[key]) : gauge(bucket[key]);
          const text = key === 'change' && baselineOnly(bucket) ? t('connectionMetricsBaseline')
            : display(value, format, isMetric ? unit : '', isMetric ? quantity : undefined);
          row.append(element('td', text));
        }
      }
      tbody.append(row);
    }
    table.append(caption, thead, tbody);
    scroller.append(table);
    toggle.append(scroller);
    return toggle;
  }

  function render(host, data, options = {}) {
    const label = options.labelKey ? t(options.labelKey) : options.label || t('connectionMetricsHistory');
    const quantity = options.quantity;
    const unit = options.unitKey ? t(options.unitKey) : options.unit || '';
    const panel = element('section', null, 'connection-metrics');
    const previousTable = host.querySelector('.connection-metrics-table');
    let table = null;
    panel.setAttribute('aria-label', label);
    if (options.label || options.labelKey) panel.append(element('h3', label, 'connection-metrics-title'));
    const supported = data?.kind === 'GAUGE' || data?.kind === 'COUNTER';
    const rows = supported ? hourlyRows(data) : [];
    const observed = rows.filter(row => row.bucket).length;
    if (observed === 0) {
      const message = element('p', t('connectionMetricsNoHistory'), 'connection-metrics-note');
      message.setAttribute('role', 'status');
      panel.append(message);
    } else {
      const counter = data.kind === 'COUNTER';
      const format = formatters();
      const values = rows.flatMap(row => row.value === null ? [] : [Number(row.value)]);
      if (options.summary !== false) panel.append(renderSummary(rows, observed, counter, format, unit, quantity));
      if (values.length > 0) {
        panel.append(renderChart(rows, values, counter, format, unit, quantity));
        if (values.length < rows.length) panel.append(element('p', t('connectionMetricsGaps'),
          'connection-metrics-note connection-metrics-gap-key'));
      } else {
        const onlyBaselines = counter && rows.every(row => !row.bucket || baselineOnly(row.bucket));
        const message = t(onlyBaselines ? 'connectionMetricsNoChange' : 'connectionMetricsNoValues');
        panel.append(element('p', message, 'connection-metrics-note'));
      }
      table = renderTable(rows, counter, format, unit, quantity, `${label} · ${t('connectionMetricsTable')}`, previousTable?.open === true);
      panel.append(table);
    }
    const previousScroll = previousTable?.querySelector('.connection-metrics-table-scroll');
    const top = previousScroll?.scrollTop ?? 0;
    const left = previousScroll?.scrollLeft ?? 0;
    const focused = previousTable?.contains(document.activeElement) ? document.activeElement : null;
    host.replaceChildren(panel);
    if (table?.open) {
      const scroll = table.querySelector('.connection-metrics-table-scroll');
      scroll.scrollTop = top;
      scroll.scrollLeft = left;
      if (focused === previousScroll) scroll.focus({preventScroll: true});
    }
    if (table && focused?.tagName === 'SUMMARY') table.querySelector('summary').focus({preventScroll: true});
  }

  function clear(host) {
    host.replaceChildren();
  }

  window.RivomeshConnectionMetrics = {render, clear, formatQuantity};
})();
