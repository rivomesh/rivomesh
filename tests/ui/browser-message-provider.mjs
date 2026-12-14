import assert from 'node:assert/strict';
import {mkdtemp,rm,writeFile} from 'node:fs/promises';
import {join} from 'node:path';
import {tmpdir} from 'node:os';
import {launchChrome,waitFor} from './chromium.mjs';

const [binary,origin,receiver,output,mode]=process.argv.slice(2);
const jdbc=mode==='jdbc',analytical=['analytical','missingAnalyticalLogo'].includes(mode);
const product=jdbc?'RIVOMESH_PG_TEXT':analytical?'RIVOMESH_CH_ATOMIC':(process.env.RM_MESSAGE_FIXTURE_PRODUCT||'RIVOMESH_HTTP_RECEIPT');
const optionKey=jdbc?'textStorage':analytical?'indexPolicy':'receiptNamespace';
const optionValue=jdbc?'TEXT':analytical?'NONE':'managed-test';
const destinationName=jdbc?'PostgreSQL Text Profile':analytical?'ClickHouse Atomic Profile':'Receipt receiver';
const kind=jdbc?'JDBC':analytical?'ANALYTICAL':null;
const user=jdbc?'postgres':analytical?'rivomesh':null;
const password=process.env[analytical?'RM_ANALYTICAL_FIXTURE_PASSWORD':'RM_JDBC_FIXTURE_PASSWORD']||'';
const token=process.env.RM_PROVIDER_BROWSER_TOKEN;
assert(binary&&origin&&token);
const profile=await mkdtemp(join(tmpdir(),'rivomesh-provider-chrome-'));
const browser=await launchChrome(binary,profile);
const {cdp,evaluate}=browser;
const wait=(script,label)=>waitFor(()=>evaluate(script),label,20);
try{
  await cdp('Emulation.setDeviceMetricsOverride',{width:1280,height:900,deviceScaleFactor:1,mobile:false});
  await cdp('Page.navigate',{url:origin});
  await wait('document.querySelector("#login-dialog")?.open','provider console login');
  await evaluate(`document.querySelector('#token').value=${JSON.stringify(token)};document.querySelector('#token').form.requestSubmit()`);
  await wait('!document.querySelector("#login-dialog").open && !document.querySelector("#new-task").disabled','administrator session');
  const capability=await evaluate(`(async()=>{
    const roles=await fetch('/api/capabilities').then(response=>response.json());
    return roles.find(row=>row.id===${JSON.stringify(product)}&&row.role==='SINK');
  })()`);
  assert.equal(capability?.registered,true);
  const cardSelector=`[data-adapter-product="${product}"]`;
  await evaluate('document.querySelector("#adapters-nav").click()');
  await wait(`!!document.querySelector(${JSON.stringify(cardSelector)})`,'registered connector card');
  if(capability.productDetails?.descriptionZh){
    await evaluate(`document.querySelector(${JSON.stringify(cardSelector)}).querySelector('.adapter-details-button').click()`);
    await wait(`document.querySelector('.adapter-detail-dialog .adapter-product-overview p')?.textContent===
      ${JSON.stringify(capability.productDetails.descriptionZh)}`,'product description loaded from the connector');
    await evaluate("document.querySelector('.adapter-detail-dialog button').click()");
  }
  if(['missingLogo','missingAnalyticalLogo'].includes(mode)){
    await wait(`(()=>{
      const card=document.querySelector(${JSON.stringify(cardSelector)});
      return !!card?.querySelector('.connection-mark-neutral svg')&&!card.querySelector('img');
    })()`,'category mark with the plugin logo removed');
    console.log('BROWSER_PROVIDER_LOGO_FALLBACK');
  }else{
    await evaluate(`(()=>{
      document.querySelector('#tasks-nav').click();
      document.querySelector('#new-task').click();
      const form=document.querySelector('#create-form').elements;
      form.sourceType.value='MYSQL';form.sourceType.dispatchEvent(new Event('change'));
      form.jobId.value='provided-target';form.clusterId.value='fixture';form.sourceDatabase.value='fixture';
    })()`);
    await wait('!!document.querySelector("#wizard-source-connections option[value=fixture-source]")','saved source connection');
    await evaluate(`(()=>{
      const source=document.querySelector('#wizard-source-connections select');
      source.value='fixture-source';source.dispatchEvent(new Event('change'));
      document.querySelector('#next-step').click();
      const form=document.querySelector('#create-form').elements;
      form.targetType.value='${product}';form.targetType.dispatchEvent(new Event('change'));
      form.targetSchema.value='orders';
    })()`);
    await wait(`(()=>{
      const option=document.querySelector('[data-connector-option=${optionKey}]');
      const icon=document.querySelector('#step-1 .connection-product-picker button img[src*="/connector-logo/${product}/"]');
      return document.querySelector('#step-1:not(.hidden)')&&option&&icon?.complete&&icon.naturalWidth>0
        &&new URL(icon.src).origin===location.origin;
    })()`,'external option, target selection and same-origin packaged logo');
    await evaluate(`(()=>{
      document.querySelector('[data-connector-option=${optionKey}]').value=${JSON.stringify(optionValue)};
      document.querySelector('#wizard-target-connection [data-wizard-create-connection]').click();
      const editor=document.querySelector('#connection-form'), fields=editor.elements;
      fields.connectionId.value='fixture-receiver';fields.name.value=${JSON.stringify(destinationName)};
      fields.endpoint.value=${JSON.stringify(receiver)};
      if(${Boolean(user)}){fields.username.value=${JSON.stringify(user)};fields.credential.value=${JSON.stringify(password)};}
      editor.requestSubmit();
    })()`);
    await wait(`!document.querySelector('#connection-dialog').open &&
      document.querySelector('#wizard-target-connection select').value==='fixture-receiver'`,'connection saved and selected');
    await evaluate('document.querySelector("#next-step").click()');
    await wait(`(()=>{
      const plan=JSON.parse(document.querySelector('#plan-preview').textContent);
      return plan.targets[0].product===${JSON.stringify(product)}&&plan.targets[0].connectorOptions[${JSON.stringify(optionKey)}]===${JSON.stringify(optionValue)}
        &&plan.connectionBindings.targets['target-1'].id==='fixture-receiver'&&(!${Boolean(kind)}||plan.targets[0].connectorKind===${JSON.stringify(kind)});
    })()`,'review shows provider option and saved binding');
    const screenshot=await cdp('Page.captureScreenshot',{format:'png'});
    await writeFile(output,Buffer.from(screenshot.data,'base64'));
    await evaluate('document.querySelector("#save-task").click()');
    await wait(`!document.querySelector('#create-dialog').open&&
      [...document.querySelectorAll('.task-card')].some(card=>card.textContent.includes('provided-target'))`,'task saved from browser wizard');
    console.log('BROWSER_PROVIDER_TASK_SAVED');
  }
}catch(error){
  const diagnostics=await evaluate(`({
    taskError:document.querySelector('#create-error')?.textContent,
    connectionError:document.querySelector('#connection-error')?.textContent,
    taskOpen:document.querySelector('#create-dialog')?.open,
    connectionOpen:document.querySelector('#connection-dialog')?.open,
    targetProduct:document.querySelector('[name=targetType]')?.value,
    invalid:[...document.querySelectorAll('#create-form :invalid')].map(field=>field.name||field.dataset.field||field.dataset.connectorOption)
  })`);
  throw new Error(error.message+' '+JSON.stringify(diagnostics),{cause:error});
}finally{
  await browser.closeGracefully();
  await rm(profile,{recursive:true,force:true});
}
