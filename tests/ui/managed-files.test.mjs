import assert from 'node:assert/strict';
import {readFile} from 'node:fs/promises';
import {test} from 'node:test';
import {JSDOM} from 'jsdom';

const asset = name => readFile(new URL('../../runtime/src/main/resources/console/' + name, import.meta.url), 'utf8');
const [html, script] = await Promise.all([asset('index.html'), asset('managed-files.js')]);
const ca = {id:'7c0e563f-8cc2-4c73-a9f9-bfc41b29e5fa', name:'Private CA', kind:'CA', version:3};

function fixture(context) {
  const {window} = new JSDOM(html, {runScripts:'outside-only'});
  context.after(() => window.close());
  const calls = [], uploads = [];
  const messages = {};
  const pages = [];
  window.RivomeshConfiguration = {
    t:key => messages[key] ?? key,
    register:(_, en) => Object.assign(messages, en),
    session:() => ({managedFilesAvailable:true, managedCaParameters:{
      POSTGRESQL:'sslrootcert', OPENGAUSS:'sslrootcert', GAUSSDB:'sslrootcert', MYSQL:'trustCertificateKeyStoreUrl', TIDB:'trustCertificateKeyStoreUrl',
      SQLSERVER:'trustStore', ORACLE:'javax.net.ssl.trustStore'
    }}),
    openPage:name => pages.push(name),
    resourceApi:async (path, options) => {
      calls.push(path);
      if (options?.method === 'POST') {
        uploads.push(JSON.parse(options.body));
        return {};
      }
      if (path === '/managed-files') return {
        files:[ca, {...ca, id:'archived', archived:true}, {...ca, id:'csv', name:'Example CSV', kind:'CSV'}]
      };
      if (path === '/managed-files/' + ca.id + '/versions') return [{version:3}, {version:2}];
      if (path === '/managed-files/' + ca.id + '/references') return {
        connections:[{name:'Warehouse', version:2}], more:false
      };
      throw new Error('Unexpected request ' + path);
    }
  };
  window.eval(script);
  return {window, get:id => window.document.getElementById(id), calls, pages, uploads};
}

async function settled(predicate) {
  for (let i = 0; i < 20 && !predicate(); i++) await new Promise(resolve => setTimeout(resolve, 5));
  assert.ok(predicate(), 'Expected console updates did not appear');
}

test('shows file inventory and the CA connection references from the Files view', async context => {
  const {window, get, pages} = fixture(context);
  get('managed-files-nav').click();
  assert.deepEqual(pages, ['managed-files']);
  window.RivomeshManagedFiles.setVisible(true);
  await settled(() => get('managed-files-list').children.length === 3);
  const [versions, references] = get('managed-files-list').querySelector('article').querySelectorAll('details');
  assert.equal(versions.querySelector('summary').textContent, 'Versions');
  const examples = [...window.document.querySelectorAll('.managed-file-examples code')].map(node => node.textContent);
  assert.equal(examples.length, 7);
  assert.equal(examples.filter(address => address.includes("trustCertificateKeyStoreUrl=rivomesh://files/")).length, 2);
  assert.ok(examples.some(address => address.includes(':8000/app?sslmode=verify-full&sslrootcert=rivomesh://files/')));
  assert.ok(examples.every(address => address.includes('rivomesh://files/')));
  assert.ok(examples.some(address => address.includes(';trustStore=')));
  references.open = true;
  await settled(() => references.textContent.includes('Warehouse'));
  window.RivomeshManagedFiles.setVisible(false);
  assert.equal(get('managed-files-list').children.length, 0);
});

test('pins the chosen CA version in a SQL Server URL without changing its native options', async context => {
  const {window, get} = fixture(context);
  const dialog = get('connection-dialog');
  dialog.setAttribute('open', '');
  const {endpoint,product} = get('connection-form').elements;
  product.append(new window.Option('SQL Server', 'SQLSERVER'));
  endpoint.value = 'jdbc:sqlserver://db.example:1433;databaseName=app;rivomeshCa=older@1';
  window.RivomeshManagedFiles.showConnectionTools('SQLSERVER');
  assert.equal(get('connection-ca-tools').hidden, false);
  get('connection-ca-select').click();
  await settled(() => get('connection-ca-version').options.length === 2);
  assert.equal(get('connection-ca-file').options.length, 1);
  get('connection-ca-version').value = '2';
  get('connection-ca-insert').click();
  assert.equal(endpoint.value, 'jdbc:sqlserver://db.example:1433;databaseName=app;trustStore=rivomesh://files/' + ca.id + '@2');
  assert.equal(window.RivomeshManagedFiles.endpointWithoutCa(endpoint.value), 'jdbc:sqlserver://db.example:1433;databaseName=app');
  assert.match(get('connection-ca-example').textContent, /;trustStore=rivomesh:\/\/files/);
  assert.equal(get('connection-ca-message').textContent, 'Private CA · v2');
});

test('inserts a PostgreSQL CA from an address missing jdbc: and ending in a separator', async context => {
  const {window, get} = fixture(context);
  get('connection-dialog').setAttribute('open', '');
  const {endpoint,product} = get('connection-form').elements;
  product.append(new window.Option('PostgreSQL', 'POSTGRESQL'));
  window.RivomeshManagedFiles.showConnectionTools('POSTGRESQL');
  get('connection-ca-select').click();
  await settled(() => get('connection-ca-version').options.length === 2);
  get('connection-ca-version').value = '2';
  const insert = get('connection-ca-insert');
  const status = get('connection-ca-message');
  insert.click();
  assert.equal(status.textContent, 'Enter the connection address first.');
  endpoint.value = 'jdbc:mysql://db.example:3306/app';
  insert.click();
  assert.match(status.textContent, /starts with jdbc:postgresql:\/\//);
  assert.equal(endpoint.value, 'jdbc:mysql://db.example:3306/app');
  endpoint.value = 'postgresql://db.example.com:5432/app?sslmode=verify-full&';
  insert.click();
  assert.equal(endpoint.value, 'jdbc:postgresql://db.example.com:5432/app?sslmode=verify-full&sslrootcert=rivomesh://files/' + ca.id + '@2');
  assert.equal(status.textContent, 'Private CA · v2');
  assert.equal(window.document.activeElement, endpoint);
});

test('sends JSON by selected kind and rejects an upload over 1 MiB before sending it', async context => {
  const {window, get, uploads} = fixture(context);
  const size = 1024 * 1024;
  const bytes = new TextEncoder().encode('"' + 'A'.repeat(size - 2) + '"');
  const form = get('managed-file-upload');
  const input = form.elements.file;
  const submit = size => {
    Object.defineProperty(input, 'files', {configurable:true, value:[{
      name:'example.crt', size, arrayBuffer:async () => bytes.buffer
    }]});
    form.elements.kind.value = 'JSON';
    form.dispatchEvent(new window.Event('submit', {cancelable:true}));
  };
  window.RivomeshManagedFiles.setVisible(true);
  submit(bytes.length);
  await settled(() => get('managed-files-message').textContent === 'File saved.');
  assert.equal(uploads[0].kind, 'JSON');
  assert.equal(uploads[0].name, 'example.crt');
  assert.equal(Buffer.from(uploads[0].base64, 'base64').compare(Buffer.from(bytes)), 0);
  submit(bytes.length + 1);
  await settled(() => get('managed-files-message').textContent === 'The file exceeds the 1 MiB upload limit.');
  assert.equal(uploads.length, 1);
});

test('broker CA picker pins the selected version without modifying the endpoint', async context => {
  const {window, get} = fixture(context);
  get('connection-dialog').setAttribute('open', '');
  const form = get('connection-form'), input = window.document.createElement('input');
  const button = window.document.createElement('button');
  form.append(input, button);
  form.elements.endpoint.value = 'kafka://broker:9093';
  window.RivomeshManagedFiles.chooseBrokerCa(input, button);
  await settled(() => get('connection-ca-version').options.length === 2);
  get('connection-ca-version').value = '2';
  get('connection-ca-insert').click();
  assert.equal(input.value, 'rivomesh://files/' + ca.id + '@2');
  assert.equal(form.elements.endpoint.value, 'kafka://broker:9093');
  window.RivomeshManagedFiles.showConnectionTools('POSTGRESQL');
  assert.equal(get('connection-ca-select').hidden, false);
});
