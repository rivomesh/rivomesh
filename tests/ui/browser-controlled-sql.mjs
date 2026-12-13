import assert from 'node:assert/strict';
import {mkdtemp, rm} from 'node:fs/promises';
import {tmpdir} from 'node:os';
import {join} from 'node:path';
import {launchChrome, waitFor} from './chromium.mjs';

let input = '';
for await (const chunk of process.stdin) input += chunk;
const {origin, chrome, proposer, approver, direct} = JSON.parse(input);
const profile = await mkdtemp(join(tmpdir(), 'rivomesh-controlled-sql-'));
let browser;
try {
  browser = await launchChrome(chrome, profile);
  const {cdp, evaluate, key} = browser;
  await cdp('Page.navigate', {url: origin});

  async function open(token, connection = 'og-write') {
    await waitFor(() => evaluate("document.querySelector('#login-dialog')?.open"), 'login form');
    await evaluate(`if(document.querySelector('#login-form').classList.contains('hidden'))
      document.querySelector('#login-method-toggle').click();
      document.querySelector('#token').focus();`);
    await cdp('Input.insertText',{text:token});
    await key('Enter',13);
    await waitFor(() => evaluate("!document.querySelector('#query-workspace-nav').classList.contains('hidden')"),
      'authorized workspace navigation');
    await evaluate("document.querySelector('#query-workspace-nav').click()");
    const selection = JSON.stringify(connection);
    await waitFor(() => evaluate(`Array.from(document.querySelector('#sql-connection').options).some(option => option.value === ${selection})
      && !document.querySelector('#sql-workspace-changes').disabled`), 'openGauss connection');
    await evaluate(`(() => {
      const picker = document.querySelector('#sql-connection');
      if (picker.value !== ${selection}) {
        picker.value = ${selection};
        picker.dispatchEvent(new Event('change'));
      }
    })()`);
    await waitFor(() => evaluate("!document.querySelector('#sql-execute').disabled"), 'shared SQL editor');
    assert(await evaluate("!!document.querySelector('#sql-query-workspace #sql-input')"));
  }

  async function openRecords() {
    await evaluate("document.querySelector('#sql-workspace-changes').click()");
    await waitFor(() => evaluate("document.querySelector('#workspace-writes-panel')?.closest('dialog')?.open"),
      'change records dialog');
    assert(await evaluate("!!document.querySelector('#sql-query-workspace #sql-input')"));
  }

  const panel = '#workspace-writes-panel';
  const card = `[...document.querySelectorAll('${panel} details')].find(entry => entry.textContent.includes('chrome-approved'))`;
  const action = name => `${card}?.querySelector('[data-writing-label="${name}"]')`;
  await open(proposer);
  await evaluate("document.querySelector('#sql-input').value = 'SELECT note FROM business.stock'");
  await evaluate("document.querySelector('#sql-execute').click()");
  await waitFor(() => evaluate("document.querySelector('#sql-results table tbody tr') !== null"), 'query inherited from submit grant');
  assert(await evaluate("document.querySelector('#sql-object-tree details') !== null"));
  await evaluate(`(() => {
    const editor = document.querySelector('#sql-input');
    editor.value = "INSERT INTO business.stock (id,note,available) VALUES (88,'draft',TRUE)";
    editor.focus();
    editor.setSelectionRange(editor.value.indexOf('draft'), editor.value.indexOf('draft')+5);
  })()`);
  await evaluate('window.RivomeshConfiguration.refresh()');
  assert(await evaluate("document.activeElement.id === 'sql-input'"));
  await cdp('Input.insertText', {text:'chrome-approved'});
  assert.equal(await evaluate("document.querySelector('#sql-input').value"),
    "INSERT INTO business.stock (id,note,available) VALUES (88,'chrome-approved',TRUE)");
  await evaluate("document.querySelector('#sql-execute').click()");
  await waitFor(() => evaluate("document.querySelector('.workspace-editor-preview')?.open"), 'editor preview');
  assert(await evaluate("document.querySelector('.workspace-editor-preview').textContent.includes('chrome-approved')"));
  await evaluate("document.querySelector('.workspace-editor-preview [data-writing-label=writingSubmit]').click()");
  const submission = await waitFor(() => evaluate(`(() => {
    const receipt = document.querySelector('#sql-change-status').textContent;
    const error = document.querySelector('#sql-error').textContent;
    return receipt.includes(' · ') || error ? {receipt,error} : null;
  })()`), 'submitted receipt');
  assert.equal(submission.error, '');
  await openRecords();
  await waitFor(() => evaluate(`Boolean(${card})`), 'submitted change request');
  assert.equal(await evaluate(`Boolean(${action('writingApprove')}) || Boolean(${action('writingExecute')})`), false);

  await evaluate("document.querySelector('[data-writing-label=writingClose]').click(); document.querySelector('#logout').click()");
  await open(approver);
  await openRecords();
  await waitFor(() => evaluate(`Boolean(${action('writingApprove')})`), 'approve action for another account');
  await evaluate(`window.confirm = () => true; ${card}.open = true; ${action('writingApprove')}.click();`);
  await waitFor(() => evaluate(`/已批准|Approved for/.test(${card}?.querySelector('summary').textContent)`), 'approved request');
  assert.equal(await evaluate(`Boolean(${action('writingExecute')})`), false);

  await evaluate("document.querySelector('[data-writing-label=writingClose]').click(); document.querySelector('#logout').click()");
  await open(proposer);
  await openRecords();
  await waitFor(() => evaluate(`Boolean(${action('writingExecute')})`), 'execute action for original proposer');
  await evaluate(`window.confirm = () => true; ${card}.open = true; ${action('writingExecute')}.click();`);
  await waitFor(() => evaluate(`/已提交到数据库|Committed/.test(${card}?.querySelector('summary').textContent)`), 'committed receipt');
  console.log('CONTROLLED_SQL_BROWSER_PASSED');
  if (direct) {
    await evaluate("document.querySelector('[data-writing-label=writingClose]').click(); document.querySelector('#logout').click()");
    await open(direct, 'og-direct-sql');
    await waitFor(() => evaluate("document.querySelector('#sql-object-tree details') !== null"), 'direct role object tree');
    await evaluate("document.querySelector('#sql-input').value = 'SELECT counter FROM business.direct_fixture'; document.querySelector('#sql-execute').click()");
    await waitFor(() => evaluate("document.querySelector('#sql-results table tbody tr') !== null"), 'query inherited from direct grant');
    await evaluate("document.querySelector('#sql-input').value = 'UPDATE business.direct_fixture SET counter = counter + 1'; document.querySelector('#sql-execute').click()");
    await waitFor(() => evaluate("document.querySelector('.workspace-editor-preview')?.open"), 'direct SQL confirmation');
    assert(await evaluate("document.querySelector('.workspace-editor-preview [data-writing-label=writingSubmit]') !== null"));
    assert(await evaluate("document.querySelector('.workspace-editor-preview').textContent.includes('source_login')"));
    await evaluate("document.querySelector('.workspace-editor-preview [data-writing-label=writingDirect]').click()");
    await waitFor(() => evaluate("document.querySelector('#sql-change-status [data-sql-i18n=writingViewResult]') !== null"), 'direct write receipt');
    assert(await evaluate("/已提交到数据库|Committed/.test(document.querySelector('#sql-change-status').textContent)"));
    await evaluate("document.querySelector('#sql-change-status button').click()");
    await waitFor(() => evaluate("/直接执行|Execute directly/.test(document.querySelector('#workspace-writes-panel details summary')?.textContent)"), 'direct execution history');
    console.log('DIRECT_SQL_BROWSER_PASSED');
  }
} finally {
  if (browser) await browser.closeGracefully();
  await rm(profile, {recursive:true, force:true});
}
