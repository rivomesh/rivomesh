import assert from 'node:assert/strict';
import {mkdir, mkdtemp, rm, writeFile} from 'node:fs/promises';
import {join} from 'node:path';
import {tmpdir} from 'node:os';
import {launchChrome, waitFor} from './chromium.mjs';

const [binary, origin, output]=process.argv.slice(2);
const token=process.env.RM_FILE_BROWSER_TOKEN;
const pgSource=process.env.RM_FILE_BROWSER_PG_SOURCE;
const pgSink=process.env.RM_FILE_BROWSER_PG_SINK;
const csvEndpoint=process.env.RM_FILE_BROWSER_CSV_ENDPOINT;
assert(binary&&origin&&output&&token&&pgSource&&pgSink&&csvEndpoint);

await mkdir(output,{recursive:true});
const profile=await mkdtemp(join(tmpdir(),'rivomesh-file-chrome-'));
const browser=await launchChrome(binary,profile);
const {cdp,evaluate}=browser;
const wait=(expression,label)=>waitFor(()=>evaluate(expression),label,20);
const click=selector=>evaluate("document.querySelector("+JSON.stringify(selector)+").click()");
const fill=async (selector,value)=>{
  const input="document.querySelector("+JSON.stringify(selector)+")";
  await evaluate("(()=>{const input="+input+";input.value="+JSON.stringify(value)+";input.dispatchEvent(new Event('change',{bubbles:true}));})()");
};
const source="#wizard-source-connections";
const target="#wizard-target-connection";
const explorer="dialog.connection-object-dialog";
const csvId="browser-csv-dataset";

async function hasOption(selector,value,label){
  await wait("[...document.querySelector("+JSON.stringify(selector)+")?.options||[]].some(option=>option.value==="
    +JSON.stringify(value)+"&&!option.disabled)",label);
}

async function chooseObject(name){
  const location=JSON.stringify(explorer+" .catalog-object-name");
  const matches="[...document.querySelectorAll("+location+")].find(button=>button.textContent.trim()==="+JSON.stringify(name)+")";
  await wait("Boolean("+matches+")","catalog item "+name);
  await evaluate(matches+".click()");
}

async function checkObjects(name){
  const location=JSON.stringify(explorer+" .catalog-object-row");
  const matches="[...document.querySelectorAll("+location+")].find(row=>row.querySelector('.catalog-object-name')?.textContent.trim()==="
    +JSON.stringify(name)+")?.querySelector('[data-explorer-selection]')";
  await wait("Boolean("+matches+")","selectable "+name);
  await evaluate(matches+".click()");
  await click(explorer+" .dialog-actions button.primary");
  await wait("!document.querySelector("+JSON.stringify(explorer)+")","catalog selection applied");
}

async function savePlan(id,sourceId,sinkId){
  await click("#next-step");
  await wait("!document.querySelector('#step-2')?.classList.contains('hidden')","wizard review for "+id);
  const plan=await evaluate("JSON.parse(document.querySelector('#plan-preview').textContent)");
  assert.equal(plan.source.connectorKind||plan.targets[0].connectorKind,"FILE_SNAPSHOT");
  assert.equal(plan.targets[0].syncMode,"SNAPSHOT_ONLY");
  assert.equal(plan.connectionBindings.source.id,sourceId);
  assert.equal(plan.connectionBindings.targets["target-1"].id,sinkId);
  const screenshot=await cdp('Page.captureScreenshot',{format:'png'});
  await writeFile(join(output,id+'.png'),Buffer.from(screenshot.data,'base64'));
  await click("#save-task");
  await wait("!document.querySelector('#create-dialog').open","saved wizard task "+id);
  return plan;
}

try {
  await cdp('Emulation.setDeviceMetricsOverride',{width:1280,height:900,deviceScaleFactor:1,mobile:false});
  await cdp('Page.navigate',{url:origin});
  await wait("document.querySelector('#login-dialog')?.open","administrator login");
  await evaluate("document.querySelector('#token').value="+JSON.stringify(token)+";document.querySelector('#token').form.requestSubmit()");
  await wait("!document.querySelector('#login-dialog').open&&!document.querySelector('#new-task').disabled","administrator session");

  await click("#new-task");
  await hasOption("#create-form [name=sourceType]","CSV","discovered CSV source");
  await fill("#create-form [name=sourceType]","CSV");
  await fill("#create-form [name=jobId]","browser-file-in");
  await fill("#create-form [name=clusterId]","browser-file-in");
  await wait("(()=>{const icon=document.querySelector('#step-0 .connection-product-toggle img[src*=\"/connector-logo/CSV/\"]');"
    +"return icon?.complete&&icon.naturalWidth>0&&new URL(icon.src).origin===location.origin;})()","same-origin source logo");
  await click(source+" [data-wizard-create-connection]");
  await fill("#connection-form [name=connectionId]",csvId);
  await fill("#connection-form [name=name]","Browser mounted CSV");
  await fill("#connection-form [name=endpoint]",csvEndpoint);
  await click("#connection-form [data-connection-role=SINK] [data-role-enabled]");
  await click("#connection-form [data-connection-role=SQL] [data-role-enabled]");
  assert.equal(await evaluate("document.querySelector('#connection-form [name=credential]').disabled"),true);
  await evaluate("document.querySelector('#connection-form').requestSubmit()");
  await wait("!document.querySelector('#connection-dialog').open&&document.querySelector('#wizard-source-connections select').value==="
    +JSON.stringify(csvId),"mounted connection saved and bound");
  await click(source+" [data-wizard-object-picker]");
  await chooseObject("csv");
  await checkObjects("manual");
  await click("#next-step");
  await wait("!document.querySelector('#step-1').classList.contains('hidden')","CSV source wizard proceeds");
  await hasOption(target+" select",pgSink,"available PostgreSQL sink");
  await fill(target+" select",pgSink);
  await fill("#create-form [name=targetSchema]","browser_csv_import");
  const inbound=await savePlan("browser-file-in",csvId,pgSink);
  assert.equal(inbound.source.type,"CSV");
  assert.deepEqual(inbound.databases,["csv"]);
  assert.deepEqual(inbound.sourceTables,{csv:["manual"]});
  assert.equal(inbound.targets[0].product,"POSTGRESQL");

  await click("#new-task");
  await fill("#create-form [name=sourceType]","POSTGRESQL");
  await fill("#create-form [name=jobId]","browser-file-out");
  await fill("#create-form [name=clusterId]","browser-file-out");
  await hasOption(source+" select",pgSource,"available PostgreSQL source");
  await fill(source+" select",pgSource);
  await fill("#create-form [name=sourceScope]","TABLES");
  await fill("#create-form [name=pgPublication]","fixture_pub");
  await fill("#create-form [name=pgSlotPrefix]","browser_csv");
  await click(source+" [data-wizard-object-picker]");
  await chooseObject("source");
  await chooseObject("fixture");
  await checkObjects("orders");
  await click("#next-step");
  await wait("!document.querySelector('#step-1').classList.contains('hidden')","PostgreSQL source wizard proceeds");
  await hasOption("#create-form [name=targetType]","CSV","discovered CSV target");
  await fill("#create-form [name=targetType]","CSV");
  await hasOption(target+" select",csvId,"saved CSV target");
  await fill(target+" select",csvId);
  await fill("#create-form [name=targetSchema]","browserexport");
  const outbound=await savePlan("browser-file-out",pgSource,csvId);
  assert.equal(outbound.source.type,"POSTGRESQL");
  assert.deepEqual(outbound.targets[0].mappings,{fixture:"browserexport"});
  assert.equal(outbound.targets[0].product,"CSV");
  await click("#query-workspace-nav");
  await hasOption("#sql-connection",csvId,"mounted connection available in SQL workspace");
  await fill("#sql-connection",csvId);
  await wait("!document.querySelector('#sql-execute').disabled","mounted SQL workspace ready");
  await fill("#sql-input","SELECT * FROM manual LIMIT 1");
  await click("#sql-execute");
  await wait("document.querySelector('#sql-results')?.textContent.includes('中文')","mounted file preview result");
  const workspaceScreenshot=await cdp('Page.captureScreenshot',{format:'png'});
  await writeFile(join(output,'browser-file-workspace.png'),Buffer.from(workspaceScreenshot.data,'base64'));
  console.log("BROWSER_FILE_PROVIDER_BIDIRECTIONAL_SAVED");
  console.log("BROWSER_FILE_WORKSPACE_PREVIEW");
} catch(error) {
  const diagnostics=await evaluate("(()=>{const form=document.querySelector('#create-form');return {"
    +"wizard:document.querySelector('#create-dialog')?.open, taskError:document.querySelector('#create-error')?.textContent,"
    +"scopeError:document.querySelector('#wizard-source-scope-error')?.textContent, connectionError:document.querySelector('#connection-error')?.textContent,"
    +"catalog:document.querySelector('dialog.connection-object-dialog')?.textContent, sourceMode:form?.elements.sourceScope.value,"
    +"visibleStep:[...document.querySelectorAll('.form-step:not(.hidden)')].map(step=>step.id), invalid:[...form.querySelectorAll(':invalid')].map("
    +"field=>[field.name||field.dataset.field,field.validationMessage])};})()");
  throw new Error(error.message+" "+JSON.stringify(diagnostics),{cause:error});
} finally {
  await browser.closeGracefully();
  await rm(profile,{recursive:true,force:true});
}
