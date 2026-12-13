import assert from 'node:assert/strict';
import {spawn} from 'node:child_process';
import {randomBytes} from 'node:crypto';
import {once} from 'node:events';
import {mkdtemp, open, readFile, rm, writeFile} from 'node:fs/promises';
import {tmpdir} from 'node:os';
import {join, resolve} from 'node:path';
import {setTimeout as delay} from 'node:timers/promises';
import {launchChrome, waitFor} from './ui/chromium.mjs';

const [settingsPath, artifact, chrome] = process.argv.slice(2);
if (!settingsPath || !artifact || !chrome || !process.env.JAVA_HOME)
  throw new Error('Usage: JAVA_HOME=... node tests/maxkey-organization-recovery.mjs <isolated-fixture.json> <artifact.jar> <chrome>');
const {mk, rm: origin, issuer, password, clientId, clientSecret, keyId, rsaPublicKey} =
  JSON.parse(await readFile(settingsPath));
for (const url of [mk, origin, issuer]) assert.equal(new URL(url).hostname, '127.0.0.1');
assert.equal(new URL(issuer).origin, mk);
const admin = randomBytes(24).toString('hex');
const work = await mkdtemp(join(tmpdir(), 'rivomesh-maxkey-recovery-'));
const config = join(work, 'platform.json');
const log = await open(join(work, 'server.log'), 'w', 0o600);
await writeFile(config, JSON.stringify({
  bind: '127.0.0.1', port: Number(new URL(origin).port), accessMode: 'MANAGED',
  authToken: '${RM_MAXKEY_RECOVERY_ADMIN}', sessions: {secureCookie: false, publicOrigin: origin},
  dataDirectory: join(work, 'data'), tasksDirectory: join(work, 'tasks'),
}), {mode: 0o600});
const controller = spawn(join(process.env.JAVA_HOME, 'bin/java'),
  ['-Xmx256m', '-jar', resolve(artifact), 'serve', config],
  {env: {...process.env, RM_MAXKEY_RECOVERY_ADMIN: admin}, stdio: ['ignore', log.fd, log.fd]});
let browser, step = 'start controller';
try {
  await waitFor(async () => (await fetch(origin + '/readyz')).ok, step, 30);
  async function api(path, method = 'GET', body) {
    const response = await fetch(origin + '/api' + path, {method, headers: {
      Authorization: 'Bearer ' + admin, 'Content-Type': 'application/json',
      'X-Request-ID': 'maxkey_recovery_' + randomBytes(12).toString('hex'),
    }, body: body === undefined ? undefined : JSON.stringify(body)});
    assert.equal(response.status, 200);
    return response.json();
  }
  step = 'publish isolated provider configuration';
  await api('/oidc/settings', 'PUT', {
    enabled: true, expectedRevision: null, enrollOnFirstSignIn: true,
    issuer, authorizationEndpoint: issuer + '/authz/oauth/v20/authorize',
    tokenEndpoint: issuer + '/authz/oauth/v20/token', clientId, clientSecret, keyId, rsaPublicKey,
    backChannelLogout: false, userInfoEndpoint: issuer + '/api/connect/v10/userinfo',
    maxKeyTicketEndpoint: issuer + '/onlineticket/validate',
  });

  browser = await launchChrome(chrome, join(work, 'chrome'));
  const {cdp, evaluate, key} = browser;
  const quote = JSON.stringify;
  const pageWait = (expr, label) => waitFor(() => evaluate(expr), label, 50);
  const session = () => evaluate("fetch('/api/session').then(r=>r.json())");
  const consoleReady = `location.origin===${quote(origin)}&&location.pathname==='/'&&document.querySelector('#login-dialog')?.open===false`;
  const orgStart = () => cdp('Page.navigate', {url: origin + '/auth/oidc/start'});
  step = 'real MaxKey first sign-in';
  await orgStart();
  await pageWait('location.origin===' + quote(mk) + ' && !!document.querySelector("input[formcontrolname=userName]")', step);
  step = 'authenticate in the MaxKey form';
  await delay(900);
  for (const [selector, value] of [['input[formcontrolname=userName]', 'admin'], ['input[type=password]', password]]) {
    await evaluate('document.querySelector(' + quote(selector) + ').focus()');
    await cdp('Input.insertText', {text: value});
  }
  await pageWait('document.querySelector("form button[type=submit]")?.disabled===false', 'MaxKey form is ready');
  await evaluate('document.querySelector("form button[type=submit]").click()');
  step = 'finish the MaxKey callback';
  await pageWait(consoleReady, step);
  const original = await session();
  assert.match(original.id, /^org-/);
  assert.equal(original.role, 'MEMBER');
  assert.deepEqual(original.permissions, []);

  step = 'delete the member and verify active IdP identity is denied';
  const directory = await api('/accounts');
  await api('/accounts/' + original.id, 'DELETE', {expectedRevision: directory.revision});
  await orgStart();
  await pageWait(`location.origin===${quote(origin)}&&location.pathname==='/auth/oidc/sign-in-help'&&
    new URL(location.href).searchParams.get('reason')==='account'`, step);

  step = 'verify the deleted account is eligible for card recovery';
  const deleted = await api('/accounts');
  assert(deleted.organizationLoginRecoveryAvailable);
  assert(deleted.users.find(user => user.id === original.id)?.organizationLoginRecovery);

  step = 'sign in with the local administrator';
  await cdp('Page.navigate', {url: origin + '/'});
  await pageWait('document.querySelector("#login-dialog")?.open&&document.querySelector("#token")', 'local sign-in');
  await evaluate('document.querySelector("#token").focus()');
  await cdp('Input.insertText', {text: admin});
  await key('Enter', 13);
  await pageWait(consoleReady
    + ' && document.querySelector("#accounts-nav")?.disabled===false'
    + ' && !document.querySelector("#accounts-nav").classList.contains("hidden")', step);
  step = 'recover from the deleted account card';
  await evaluate('document.querySelector("#accounts-nav").click()');
  const cardAction = "document.querySelector('[data-organization-status=accountOrganizationRecoveryReady]')"
    + "?.closest('.account-card')?.querySelector('.account-card-actions button')";
  await pageWait('!!(' + cardAction + ')', step);
  await evaluate(cardAction + '.click()');
  step = 'verify that the recovery form only requires confirmation';
  assert(await evaluate("document.querySelector('#account-dialog')?.open&&"
    + "!document.querySelector('#account-organization-recovery').classList.contains('hidden')&&"
    + "document.querySelector('#account-id').parentElement.classList.contains('hidden')&&"
    + "document.querySelector('#account-external-bind').classList.contains('hidden')"));
  step = 'confirm card recovery';
  await evaluate('document.querySelector("#account-save").click()');
  await pageWait('document.querySelector("#account-dialog")?.open===false', 'recovery confirmation succeeds');

  step = 'real MaxKey first sign-in after recovery';
  await cdp('Network.deleteCookies', {name: 'rivomesh-dev-session', url: origin + '/'});
  await orgStart();
  await pageWait(consoleReady, step);
  const restored = await session();
  assert.match(restored.id, /^org-/);
  assert.notEqual(restored.id, original.id);
  assert.deepEqual(restored.permissions, []);
  const after = await api('/accounts');
  assert(after.users.find(user => user.id === original.id)?.deleted);
  assert(!after.users.find(user => user.id === original.id)?.organizationLoginRecovery);
  assert(after.users.find(user => user.id === restored.id)?.organizationEnrolled);
  step = 'audit recovery and enrollment';
  const report = await api('/audit/export?limit=1000');
  assert(report.events.some(event => event.action === 'ACCOUNT_RECOVER_ORGANIZATION_LOGIN' && event.subjectId === original.id));
  assert.equal(report.events.filter(event => event.action === 'ACCOUNT_EXTERNAL_ENROLL').length, 2);
  assert(![admin, password, clientSecret].some(secret => JSON.stringify(report).includes(secret)));
  console.log('PASS MaxKey OIDC enrollment, deletion, sign-in help, confirmation from the deleted card, zero-grant reenrollment and audit');
} catch {
  // The browser and fixture contain login credentials and authorization response parameters.
  console.error('FAIL MaxKey organization recovery at ' + step);
  const page = await browser?.evaluate(`({
    atConsole: location.origin === ${JSON.stringify(origin)},
    atProvider: location.origin === ${JSON.stringify(mk)},
    callback: location.pathname === '/auth/oidc/callback',
    signInHelp: location.pathname === '/auth/oidc/sign-in-help',
    deniedAccount: new URLSearchParams(location.search).get('reason') === 'account',
    providerForm: !!document.querySelector('input[formcontrolname=userName]'),
    recoveryDialog: !!document.querySelector('#account-dialog')?.open,
    loginDialog: !!document.querySelector('#login-dialog')?.open,
    canOpenAccounts: document.querySelector('#accounts-nav')?.disabled===false,
    accountsOpen: document.querySelector('#accounts-view')?.classList.contains('hidden')===false,
    recoveryStates: [...document.querySelectorAll('[data-organization-status]')].map(el=>el.dataset.organizationStatus),
  })`).catch(() => null);
  if (page) console.error(JSON.stringify(page));
  const issue = (await readFile(join(work, 'server.log'), 'utf8')).match(/OIDC_CALLBACK_REJECTED[^\n]*reason=([A-Z_]+)/g);
  if (issue) console.error(issue.map(status => status.split('reason=')[1]).join(', '));
  process.exitCode = 1;
} finally {
  await browser?.closeGracefully();
  if (controller.exitCode === null && controller.signalCode === null) {
    controller.kill('SIGTERM');
    await once(controller, 'exit');
  }
  await log.close();
  await rm(work, {recursive: true, force: true});
}
