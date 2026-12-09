import assert from 'node:assert/strict';
import {mkdtemp, rm, writeFile} from 'node:fs/promises';
import {join} from 'node:path';
import {tmpdir} from 'node:os';
import {launchChrome, waitFor} from './chromium.mjs';

const [binary, origin, journalEndpoint, output] = process.argv.slice(2);
const token = process.env.RM_PROVIDER_BROWSER_TOKEN;
const password = process.env.RM_JOURNAL_FIXTURE_PASSWORD;
const product = 'RIVOMESH_EXTERNAL_JOURNAL';

assert(binary && origin && journalEndpoint && output && token && password);
const profile = await mkdtemp(join(tmpdir(), 'rivomesh-journal-provider-chrome-'));
const browser = await launchChrome(binary, profile);
const {cdp, evaluate} = browser;
const wait = (script, label) => waitFor(() => evaluate(script), label, 20);

try {
  await cdp('Emulation.setDeviceMetricsOverride', {width:1280, height:900, deviceScaleFactor:1, mobile:false});
  await cdp('Page.navigate', {url:origin});
  await wait('document.querySelector("#login-dialog")?.open', 'journal console login');
  await evaluate(`document.querySelector('#token').value=${JSON.stringify(token)};document.querySelector('#token').form.requestSubmit()`);
  await wait('!document.querySelector("#login-dialog").open && !document.querySelector("#new-task").disabled', 'administrator session');
  await evaluate(`(()=>{
    document.querySelector('#new-task').click();
    const fields=document.querySelector('#create-form').elements;
    fields.sourceType.value='MYSQL';
    fields.sourceType.dispatchEvent(new Event('change'));
    fields.jobId.value='external-journal';
    fields.clusterId.value='fixture';
    fields.sourceDatabase.value='fixture';
  })()`);
  await wait('!!document.querySelector("#wizard-source-connections option[value=mysql-source]")', 'saved MySQL source');
  await evaluate(`(()=>{
    const source=document.querySelector('#wizard-source-connections select');
    source.value='mysql-source';
    source.dispatchEvent(new Event('change'));
    document.querySelector('#next-step').click();
  })()`);
  await wait('!!document.querySelector("#step-1:not(.hidden)")', 'target and journal configuration');
  await evaluate(`(()=>{
    const fields=document.querySelector('#create-form').elements;
    fields.targetType.value='POSTGRESQL';
    fields.targetType.dispatchEvent(new Event('change'));
  })()`);
  await wait('!!document.querySelector("#wizard-target-connection option[value=postgres-sink]")', 'saved PostgreSQL destination');
  await evaluate(`(()=>{
    const fields=document.querySelector('#create-form').elements;
    const destination=document.querySelector('#wizard-target-connection select');
    destination.value='postgres-sink';
    destination.dispatchEvent(new Event('change'));
    fields.targetId.value='target-1';
    fields.targetSchema.value='replica';
    fields.metadataSchema.value='sink_meta';
    fields.journalMode.value='EXTERNAL';
    fields.journalMode.dispatchEvent(new Event('change'));
  })()`);
  await wait(`(()=>{
    const fields=document.querySelector('#create-form').elements;
    return [...fields.journalProduct.options].some(option=>option.value===${JSON.stringify(product)}&&!option.disabled)
      && [...fields.targetType.options].every(option=>option.value!==${JSON.stringify(product)});
  })()`, 'external journal choice stays out of destination choices');
  await evaluate(`(()=>{
    const fields=document.querySelector('#create-form').elements;
    fields.journalProduct.value=${JSON.stringify(product)};
    fields.journalProduct.dispatchEvent(new Event('change'));
    document.querySelector('#wizard-journal-connection [data-wizard-create-connection]').click();
    const editor=document.querySelector('#connection-form'), connection=editor.elements;
    connection.connectionId.value='external-log';
    connection.name.value='External journal fixture';
    connection.endpoint.value=${JSON.stringify(journalEndpoint)};
    connection.username.value='postgres';
    connection.credential.value=${JSON.stringify(password)};
    editor.requestSubmit();
  })()`);
  await wait(`!document.querySelector('#connection-dialog').open &&
    document.querySelector('#wizard-journal-connection select').value==='external-log'`, 'journal connection saved and selected');
  await evaluate(`(()=>{
    document.querySelector('#create-form').elements.journalNamespace.value='external_log';
    document.querySelector('#next-step').click();
  })()`);
  await wait(`(()=>{
    const text=document.querySelector('#plan-preview').textContent;
    if(!text)return false;
    const preview=JSON.parse(text), plan=preview.config||preview;
    const reference=plan.connectionBindings?.journal;
    return plan.journal?.product===${JSON.stringify(product)}&&plan.journal.namespace==='external_log'
      &&reference?.id==='external-log'&&reference.role==='SINK'&&typeof reference.revision==='string'
      &&plan.connectionBindings.targets['target-1'].id==='postgres-sink'
      &&plan.targets[0].metadataSchema==='sink_meta'&&plan.targets[0].mappings.fixture==='replica';
  })()`, 'review shows the external journal and saved revision');
  const screenshot = await cdp('Page.captureScreenshot', {format:'png'});
  await writeFile(output, Buffer.from(screenshot.data, 'base64'));
  await evaluate('document.querySelector("#save-task").click()');
  await wait(`!document.querySelector('#create-dialog').open &&
    [...document.querySelectorAll('.task-card')].some(card=>card.textContent.includes('external-journal'))`, 'task saved with the browser wizard');
  console.log('BROWSER_JOURNAL_TASK_SAVED');
} catch (error) {
  const diagnostics = await evaluate(`({
    taskError:document.querySelector('#create-error')?.textContent,
    connectionError:document.querySelector('#connection-error')?.textContent,
    taskOpen:document.querySelector('#create-dialog')?.open,
    connectionOpen:document.querySelector('#connection-dialog')?.open,
    journalProduct:document.querySelector('[name=journalProduct]')?.value,
    invalid:[...document.querySelectorAll('#create-form :invalid')].map(field=>field.name||field.id)
  })`);
  throw new Error(error.message + ' ' + JSON.stringify(diagnostics), {cause:error});
} finally {
  await browser.closeGracefully();
  await rm(profile, {recursive:true, force:true});
}
