import assert from 'node:assert/strict';
import {mkdtemp, rm} from 'node:fs/promises';
import {tmpdir} from 'node:os';
import {join} from 'node:path';
import {launchChrome, waitFor} from './chromium.mjs';
let input = '';
for await (const chunk of process.stdin) input += chunk;
const {origin, token, chrome} = JSON.parse(input);
const profile = await mkdtemp(join(tmpdir(), 'rivomesh-routed-chrome-'));
let browser;
try {
  browser = await launchChrome(chrome, profile);
  const ev = expression => browser.evaluate(expression);
  await browser.cdp('Page.navigate', {url: origin});
  await waitFor(() => ev('document.querySelector("#login-dialog")?.open'), 'sign-in dialog');
  await ev(`if(document.querySelector('#login-form').classList.contains('hidden'))document.querySelector('#login-method-toggle').click()`);
  await waitFor(() => ev('!document.querySelector("#login-form").classList.contains("hidden")'), 'token sign-in mode');
  await ev('document.querySelector("#token").focus()');
  await browser.cdp('Input.insertText', {text: token});
  await browser.key('Enter', 13);
  await waitFor(() => ev(`!document.querySelector('#restricted-workspace-view').classList.contains('hidden')
    && !document.querySelector('#restricted-workspace-writes').classList.contains('hidden')`), 'delegated writes page');
  await ev('document.querySelector("#restricted-workspace-writes").click()');
  await waitFor(() => ev(`document.querySelector('#workspace-writes-title')?.closest('dialog')
    .querySelector('select').options.length === 2`), 'scoped directory');
  assert.deepEqual(await ev(`Array.from(document.querySelector('#workspace-writes-title').closest('dialog')
    .querySelector('select').options, option => option.value)`), ['', 'orders-routed']);
  await ev(`(() => { const select = document.querySelector('#workspace-writes-title').closest('dialog').querySelector('select');
    select.value = 'orders-routed'; select.dispatchEvent(new Event('change')); })()`);
  await waitFor(() => ev(`/已提交到数据库|Committed/.test(
    document.querySelector('#workspace-writes-title').closest('dialog').innerText)`),
    'original record routed from node b', 30).catch(async error => {
      console.error(await ev(`document.querySelector('#workspace-writes-title').closest('dialog').innerText`));
      throw error;
    });
  assert(await ev(`/写入执行节点 · b|Write executor · b/.test(document.querySelector('#workspace-writes-title').closest('dialog').innerText)`));
  assert(await ev(`document.querySelector('[data-writing-label="writingProfile"]').closest('details').hidden`));
  console.log('PASS Chrome on ingress a reads the scoped, committed request from executor b');
} finally {
  if (browser) await browser.closeGracefully();
  await rm(profile, {recursive: true, force: true});
}
