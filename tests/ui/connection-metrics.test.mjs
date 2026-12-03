import assert from 'node:assert/strict';
import {readFile} from 'node:fs/promises';
import {test} from 'node:test';
import {JSDOM} from 'jsdom';

const path = new URL('../../runtime/src/main/resources/console/connection-metrics.js', import.meta.url);
const script = await readFile(path, 'utf8');

function setup(context) {
  const dom = new JSDOM('<html lang="en"><body><main id="history"></main></body></html>', {runScripts: 'outside-only'});
  const {window} = dom;
  const translations = {'zh-CN': {}, en: {}};
  window.RivomeshConfiguration = {
    register: (zh, en) => {
      Object.assign(translations['zh-CN'], zh);
      Object.assign(translations.en, en);
    },
    t: key => translations[window.document.documentElement.lang][key] || key
  };
  window.eval(script);
  context.after(() => window.close());
  return {
    host: window.document.getElementById('history'),
    document: window.document,
    metrics: window.RivomeshConnectionMetrics,
    register: window.RivomeshConfiguration.register
  };
}

const hour = value => `2026-11-27T${String(value).padStart(2, '0')}:00:00.000Z`;
const gauge = (start, value) => ({start, latestAt: start, sampleCount: 1, minimum: value, maximum: value,
  average: value, latest: value});

test('gauge history keeps leading, trailing and internal missing hours on the same time axis', context => {
  const {host, metrics} = setup(context);
  metrics.render(host, {kind: 'GAUGE', from: hour(7), to: hour(13),
    buckets: [gauge(hour(8), 12), gauge(hour(9), 20), gauge(hour(11), 0)]}, {label: 'Probe latency', unit: 'ms'});

  const trace = host.querySelector('.connection-metrics-trace').getAttribute('d');
  assert.equal(trace.match(/M/g).length, 2);
  assert.equal(trace.match(/L/g).length, 1);
  assert.match(host.querySelector('figcaption').textContent, /Hourly average \(ms, UTC\)/);
  assert.match(host.querySelector('dl').textContent, /Hours with observations3 \/ 6/);
  assert.match(host.querySelector('dl').textContent, /Latest observation0 ms/);
  assert.match(host.querySelector('.connection-metrics-note').textContent, /Gaps mark hours/);

  const details = host.querySelector('details');
  assert.equal(details.open, false);
  assert.equal(details.querySelector('summary').textContent, 'Hourly values');
  assert.equal(details.querySelector('caption').textContent, 'Probe latency · Hourly values');
  assert.equal(details.querySelectorAll('thead th[scope=col]').length, 6);
  assert.equal(details.querySelectorAll('tbody th[scope=row]').length, 6);
  assert.equal(details.querySelector('.connection-metrics-table-scroll').tabIndex, 0);
  assert.deepEqual([...details.querySelectorAll('tbody tr')].filter(row => row.lastElementChild.colSpan === 5)
    .map(row => row.querySelector('time').dateTime), [hour(7), hour(10), hour(12)]);
  assert.equal(details.querySelectorAll('tbody tr')[4].children[1].textContent, '0 ms');
});

test('counter history shows baseline, zero change and exact large decimal totals', context => {
  const {host, metrics} = setup(context);
  metrics.render(host, {kind: 'COUNTER', buckets: [
    {start: hour(8), sampleCount: 1, change: null, intervalCount: 0, resetCount: 0, latest: '5'},
    {start: hour(9), sampleCount: 2, change: '0', intervalCount: 2, resetCount: 0, latest: '5'},
    {start: hour(11), sampleCount: 2, change: '18446744073709551614', intervalCount: 2, resetCount: 2,
      latest: '9223372036854775807'}
  ]}, {summary: false});

  const rows = host.querySelectorAll('tbody tr');
  assert.equal(host.querySelector('dl'), null);
  assert.match(host.querySelector('figcaption').textContent, /Hourly change/);
  assert.equal(rows[0].children[1].textContent, 'Baseline only');
  assert.equal(rows[1].children[1].textContent, '0');
  assert.equal(rows[2].children[1].textContent, 'No observations');
  assert.equal(rows[3].children[1].textContent, '18,446,744,073,709,551,614');
  assert.equal(rows[3].children[2].textContent, '9,223,372,036,854,775,807');
  assert.equal(rows[3].children[4].textContent, '2');
  assert.doesNotMatch(host.querySelector('.connection-metrics-trace').getAttribute('d'), /NaN|Infinity/);
});

test('a flat zero series labels measured values and leaves missing hours as gaps', context => {
  const {host, metrics} = setup(context);
  metrics.render(host, {kind: 'GAUGE', from: hour(7), to: hour(10),
    buckets: [gauge(hour(7), 0), gauge(hour(9), 0)]}, {label: 'Backlog'});
  assert.equal(host.querySelector('.connection-metrics-chart[data-flat] .connection-metrics-flat-value').textContent,
    'All plotted values are 0');
  assert.equal(host.querySelector('.connection-metrics-trace').getAttribute('d').match(/M/g).length, 2);
  assert.match(host.querySelector('.connection-metrics-gap-key').textContent, /Gaps mark hours/);
  assert.deepEqual([...host.querySelectorAll('tbody tr')].map(row => row.children[1].textContent),
    ['0', 'No observations', '0']);
});

test('an empty history and a baseline-only counter have distinct accessible states', context => {
  const {host, metrics} = setup(context);
  metrics.render(host, {kind: 'GAUGE', from: hour(7), to: hour(9), buckets: []});
  assert.equal(host.querySelector('[role=status]').textContent, 'No observations in this time range.');
  assert.equal(host.querySelector('table'), null);
  assert.equal(host.querySelector('figure'), null);

  metrics.render(host, {kind: 'COUNTER', buckets: [
    {start: hour(8), sampleCount: 1, latest: 100, intervalCount: 0, resetCount: 0}
  ]});
  assert.match(host.textContent, /Counter change requires at least two observations/);
  assert.match(host.querySelector('table').textContent, /Baseline only/);
  assert.equal(host.querySelector('figure'), null);

  metrics.render(host, {kind: 'COUNTER', buckets: [
    {start: hour(8), sampleCount: 1, latest: 1e20, change: 1e20, intervalCount: 1, resetCount: 0}
  ]});
  assert.match(host.textContent, /No values are available to plot/);
  assert.equal(host.querySelector('tbody tr').children[1].textContent, 'Unavailable');
});

test('re-rendering honors the active language and retains the table disclosure state', context => {
  const {host, document, metrics, register} = setup(context);
  register({metricsTestLabel: '探测耗时'}, {metricsTestLabel: 'Probe duration'});
  const data = {kind: 'GAUGE', buckets: [gauge(hour(8), 12)]};
  metrics.render(host, data, {label: '<img src=x onerror=alert(1)>'});
  assert.equal(host.querySelector('h3').textContent, '<img src=x onerror=alert(1)>');
  assert.equal(host.querySelector('img'), null);
  host.querySelector('details').open = true;
  host.querySelector('summary').focus();

  document.documentElement.lang = 'zh-CN';
  metrics.render(host, data, {labelKey: 'metricsTestLabel'});
  assert.equal(host.querySelector('h3').textContent, '探测耗时');
  assert.equal(host.querySelector('summary').textContent, '每小时明细');
  assert.equal(host.querySelector('th').textContent, '小时（UTC）');
  assert.equal(host.querySelector('details').open, true);
  assert.equal(document.activeElement, host.querySelector('summary'));
  assert.equal(host.querySelector('.connection-metrics').getAttribute('aria-label'), '探测耗时');

  metrics.clear(host);
  assert.equal(host.childElementCount, 0);
});

test('an oversized requested interval keeps the current 721 hourly rows at most', context => {
  const {host, metrics} = setup(context);
  metrics.render(host, {kind: 'GAUGE', from: Date.parse('2020-01-01T00:00:00Z'), to: Date.parse(hour(10)) + 1000,
    buckets: [gauge(hour(10), 8)]});
  const hourLabels = host.querySelectorAll('tbody time');
  assert.equal(hourLabels.length, 721);
  assert.equal(hourLabels[0].dateTime, '2026-10-28T10:00:00.000Z');
  assert.equal(hourLabels[720].dateTime, hour(10));
});

test('memory and CPU charts scale the axis and format individual values in readable units', context => {
  const {host, metrics} = setup(context);
  metrics.render(host, {kind: 'GAUGE', buckets: [
    gauge(hour(8), 512 * 1024), gauge(hour(9), 128 * 1024 ** 2)
  ]}, {quantity: 'bytes'});
  assert.match(host.querySelector('figcaption').textContent, /\(MiB, UTC\)/);
  assert.match(host.querySelector('dl').textContent, /128 MiB/);
  assert.equal(host.querySelector('tbody td').textContent, '512 KiB');

  metrics.render(host, {kind: 'COUNTER', buckets: [
    {start: hour(9), sampleCount: 2, change: '2500000000', latest: '5400000000000', intervalCount: 1, resetCount: 0}
  ]}, {quantity: 'nanoseconds'});
  assert.match(host.querySelector('figcaption').textContent, /\(s, UTC\)/);
  assert.deepEqual([...host.querySelectorAll('tbody td')].map(cell => cell.textContent), ['2.5 s', '1.5 h', '1', '0', '2']);
  assert.equal(metrics.formatQuantity(1250, 'milliseconds'), '1.25 s');
  assert.equal(metrics.formatQuantity(0, 'milliseconds'), '0 ms');
});
