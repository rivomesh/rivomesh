import {spawn} from 'node:child_process';
import {once} from 'node:events';
import {createServer} from 'node:net';
import {mkdtemp, writeFile, rm} from 'node:fs/promises';
import {tmpdir} from 'node:os';
import {join} from 'node:path';
import {launchChrome, waitFor} from './chromium.mjs';

const [chrome, jar] = process.argv.slice(2);
const socket = createServer().listen(0, '127.0.0.1');
await once(socket, 'listening');
const {port} = socket.address();
socket.close();
const root = await mkdtemp(join(tmpdir(), 'workspace-cold-'));
const url = 'http://127.0.0.1:' + port;
const token = crypto.randomUUID();
const config = join(root, 'platform.json');
let browser, child;
try {
  await writeFile(config, JSON.stringify({bind:'127.0.0.1', port, authToken:token,
    dataDirectory:join(root,'data'), tasksDirectory:join(root,'tasks'),
    sessions:{enabled:true, publicOrigin:url, secureCookie:false, allowInsecureHttp:true}}), {mode:0o600});
  child = spawn('java', ['-jar', jar, 'serve', config], {stdio:'ignore'});
  await waitFor(async () => (await fetch(url+'/readyz')).ok, 'startup', 30);
  browser = await launchChrome(chrome, join(root,'profile'));
  const {cdp, evaluate} = browser;
  await cdp('Page.enable');
  await cdp('Page.navigate', {url});
  await waitFor(() => evaluate("document.querySelector('#login-dialog')?.open"), 'login');
  await evaluate(`document.querySelector('#token').value=${JSON.stringify(token)};
    document.querySelector('#login-form').requestSubmit();`);
  await waitFor(() => evaluate("document.querySelector('#query-workspace-nav')?.offsetWidth>0"), 'navigation');
  console.log(await evaluate(`(async () => {
    const start = performance.now();
    document.querySelector('#query-workspace-nav').click();
    const view = document.querySelector('#query-workspace-view');
    while (!view.offsetWidth && performance.now()-start<10000) await new Promise(requestAnimationFrame);
    if (!view.offsetWidth) throw Error('Workspace did not open');
    await new Promise(requestAnimationFrame);
    const js = performance.getEntriesByType('resource').filter(r=>r.initiatorType==='script');
    return {loadMs:performance.getEntriesByType('navigation')[0].loadEventEnd,
      openMs:performance.now()-start, scripts:js.length, bytes:js.reduce((n,r)=>n+r.encodedBodySize,0)};
  })()`));
} finally {
  try { await browser?.closeGracefully(); } finally {
    if (child && child.exitCode===null && child.signalCode===null) {
      const exited = once(child,'exit');
      child.kill();
      await exited;
    }
    await rm(root, {recursive:true, force:true});
  }
}
