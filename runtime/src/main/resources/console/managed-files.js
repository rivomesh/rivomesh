(() => {
'use strict';
const bridge = window.RivomeshConfiguration;
const {resourceApi:api, t} = bridge;
function fileRoles(){
 const choices=bridge.session()?.tenantChoices;
 return choices ? choices.find(row=>row.id===$('tenant-select').value)?.fileRoles??[] : null;
}
const $ = id => document.getElementById(id);
const root = '/managed-files';
const maxFileBytes = 1024 * 1024;
const caFilePrefix = 'rivomesh://files/';
const exampleFile = '11111111-1111-4111-8111-111111111111@2';
const caAddresses = {
 POSTGRESQL:'jdbc:postgresql://db.example.com:5432/app?sslmode=verify-full',
 OPENGAUSS:'jdbc:postgresql://db.example.com:5432/app?sslmode=verify-full',
 GAUSSDB:'jdbc:postgresql://db.example.com:8000/app?sslmode=verify-full',
 trustCertificateKeyStoreUrl:'jdbc:mysql://db.example.com:3306/app?sslMode=VERIFY_IDENTITY',
 SQLSERVER:'jdbc:sqlserver://db.example.com:1433;databaseName=app;encrypt=true',
 ORACLE:'jdbc:oracle:thin:@tcps://db.example.com:2484/app'
};
bridge.register({
 managedFiles:'文件管理', managedFileReload:'刷新', managedFileKind:'文件类型', managedFileCa:'CA 证书',
 managedFileExamples:'JDBC CA 引用示例', managedFileCaExample:'带 CA 的连接地址示例',
 managedFileCaExampleHelp:'此地址使用驱动的原生证书参数，RivoMesh 会从文件管理读取指定版本。',
 managedFileExampleHelp:'上传 CA 证书后，在「连接」的 JDBC URL 编辑器中选择 CA 文件及版本，再点击「插入 CA 引用」。手动填写时，请把示例中 rivomesh://files/ 后面的文件 ID 和版本换成实际值。',
 managedFileContent:'文件（最多 1 MiB）', managedFileUpload:'上传文件', managedFileNewVersion:'上传新版本',
 managedFileArchive:'归档', managedFileArchivePrompt:'归档后，已有引用仍可读取此文件版本。确定归档吗？',
 managedFileDownload:'下载', managedFileVersions:'版本', managedFileReferences:'当前连接引用', managedFileNoReferences:'当前没有连接引用。', managedFileMore:'加载更多', managedFileEmpty:'暂无文件。',
 managedFileInsertCa:'选择 CA 文件', managedFileInsert:'插入 CA 引用',
 managedFileChooseCa:'请选择 CA 文件。', managedFileChooseJdbc:'请先填写连接地址。',
 managedFileInvalidJdbc:'连接地址应以 {prefix} 开头，并包含可访问的主机名。',
 managedFileSaved:'文件已保存。', managedFileExpiredAt:'证书到期时间',
 MANAGED_FILE_INVALID:'文件名或上传请求无效，请重新选择文件。',
 MANAGED_FILE_EMPTY:'请选择一个非空文件。',
 MANAGED_FILE_TOO_LARGE:'文件超过 1 MiB 上传上限。',
 MANAGED_FILE_CA_INVALID:'请选择 PEM 或 DER 格式的 CA 证书。普通 JSON 文件请选择 JSON 类型。',
 MANAGED_FILE_CSV_INVALID:'请选择非空的 UTF-8 CSV 文件。',
 MANAGED_FILE_JSON_INVALID:'请选择包含一个有效 JSON 值的 UTF-8 文件。',
 MANAGED_FILES_UNAVAILABLE:'当前部署的文件管理不可用。',
 MANAGED_FILE_CHANGED:'文件版本已变化，请刷新后重试。',
 MANAGED_FILE_LIMIT:'已达到文件或版本容量上限。',
 MANAGED_FILE_GONE:'文件或版本不存在。',
 managedFileConnectionConfigured:'已绑定托管 CA。',
 CONNECTION_MANAGED_CA_PATH_UNSUPPORTED:'此连接器的当前操作尚未接入托管 CA。',
 CONNECTION_MANAGED_CA_EXPIRED:'此版本的 CA 证书已过期。',
 CONNECTION_MANAGED_CA_INVALID:'请选择有效的 CA 文件版本。',
 CONNECTION_MANAGED_CA_CONFLICT:'请移除 JDBC URL 中与托管 CA 冲突的参数。',
 CONNECTION_MANAGED_CA_UNSUPPORTED:'此连接器当前未接入托管 CA。',
 CONNECTION_MANAGED_CA_UNAVAILABLE:'执行节点无法读取指定的 CA 文件版本。'
},{
 managedFiles:'Files', managedFileReload:'Refresh', managedFileKind:'File type', managedFileCa:'CA certificate',
 managedFileExamples:'JDBC CA reference examples', managedFileCaExample:'Connection address example with CA',
 managedFileCaExampleHelp:'The URL uses the driver’s native certificate parameter. RivoMesh loads the specified version from Files.',
 managedFileExampleHelp:'After uploading a CA certificate, choose the file and version in the connection’s JDBC URL editor and select Insert CA reference. If entering the URL manually, replace the file ID and version after rivomesh://files/.',
 managedFileContent:'File (up to 1 MiB)', managedFileUpload:'Upload file', managedFileNewVersion:'Upload version',
 managedFileArchive:'Archive', managedFileArchivePrompt:'Existing references retain access to archived versions. Archive this file?',
 managedFileDownload:'Download', managedFileVersions:'Versions', managedFileReferences:'Current connection references', managedFileNoReferences:'No current connection references.', managedFileMore:'Load more', managedFileEmpty:'No files yet.',
 managedFileInsertCa:'Choose CA file', managedFileInsert:'Insert CA reference',
 managedFileChooseCa:'Select a CA file.', managedFileChooseJdbc:'Enter the connection address first.',
 managedFileInvalidJdbc:'Enter an address that starts with {prefix} and includes a reachable hostname.',
 managedFileSaved:'File saved.', managedFileExpiredAt:'Certificate expires',
 MANAGED_FILE_INVALID:'The filename or upload request is invalid. Select the file again.',
 MANAGED_FILE_EMPTY:'Choose a nonempty file.',
 MANAGED_FILE_TOO_LARGE:'The file exceeds the 1 MiB upload limit.',
 MANAGED_FILE_CA_INVALID:'Choose a PEM or DER CA certificate. Select JSON for a JSON file.',
 MANAGED_FILE_CSV_INVALID:'Choose a nonempty UTF-8 CSV file.',
 MANAGED_FILE_JSON_INVALID:'Choose a UTF-8 file containing one valid JSON value.',
 MANAGED_FILES_UNAVAILABLE:'File management is unavailable in this deployment.',
 MANAGED_FILE_CHANGED:'The file version changed. Refresh and try again.',
 MANAGED_FILE_LIMIT:'File or version capacity reached.',
 MANAGED_FILE_GONE:'The file or version no longer exists.',
 managedFileConnectionConfigured:'Managed CA is attached.',
 CONNECTION_MANAGED_CA_PATH_UNSUPPORTED:'This connector operation has no managed CA integration.',
 CONNECTION_MANAGED_CA_EXPIRED:'This CA version has expired.',
 CONNECTION_MANAGED_CA_INVALID:'Select a valid CA file version.',
 CONNECTION_MANAGED_CA_CONFLICT:'Remove JDBC URL parameters that conflict with managed CA trust.',
 CONNECTION_MANAGED_CA_UNSUPPORTED:'This connector has no managed CA integration.',
 CONNECTION_MANAGED_CA_UNAVAILABLE:'The execution node cannot read this CA version.'
});
const list = $('managed-files-list'), message = $('managed-files-message');
let rows = [], next, visible = false, generation = 0;
function element(tag, value) {
 const node = document.createElement(tag);
 if (value !== undefined) node.textContent = value;
 return node;
}
function action(label, handler) {
 const button = element('button', t(label));
 button.type = 'button';
 button.onclick = () => run(button, handler);
 return button;
}
async function run(button, operation) {
 button.disabled = true;
 message.textContent = '';
 try { await operation(); }
 catch (failure) { if (visible) message.textContent = failure.message; }
 finally { button.disabled = false; }
}
async function getPage(append = false) {
 const ticket = ++generation;
 const data = await api(root + (append && next ? '?after=' + encodeURIComponent(next) : ''));
 if (!visible || generation !== ticket) return;
 rows = append ? rows.concat(data.files) : data.files;
 next = data.next;
 render();
}
function post(path, value) {
 const headers={'Content-Type':'application/json'};
 if(path===root&&fileRoles())headers['X-Request-ID']=createRequest??=bridge.requestId();
 return api(path, {method:'POST', headers, body:JSON.stringify(value)});
}
async function upload(file, path, options) {
 if (!file || !file.size) throw new Error(t('MANAGED_FILE_EMPTY'));
 if (file.size > maxFileBytes) throw new Error(t('MANAGED_FILE_TOO_LARGE'));
 const ticket=generation;
 const bytes = new Uint8Array(await file.arrayBuffer());
 if(ticket!==generation)throw new Error(t('SESSION_CHANGED'));
 let binary = '';
 for (let offset = 0; offset < bytes.length; offset += 16384) {
  binary += String.fromCharCode(...bytes.subarray(offset, offset + 16384));
 }
 return post(path, {...options, name:file.name, base64:btoa(binary)});
}
async function download(file, version) {
 const content = await api(root + '/' + file.id + '/versions/' + version);
 const bytes = Uint8Array.from(atob(content.base64), character => character.charCodeAt(0));
 const address = URL.createObjectURL(new Blob([bytes]));
 const link = element('a');
 link.href = address;
 link.download = content.metadata.name;
 link.click();
 setTimeout(() => URL.revokeObjectURL(address), 1000);
}
function card(file) {
 const path = root + '/' + file.id;
 const article = element('article');
 article.className = 'panel detail-panel';
 article.append(element('h3', file.name));
 const kind = file.kind === 'CA' ? t('managedFileCa') : file.kind;
 article.append(element('p', kind + ' · v' + file.version + (file.archived ? ' · ' + t('ARCHIVED') : '')));
 const versions = element('details');
 const contents = element('div');
 versions.append(element('summary', t('managedFileVersions')), contents);
 versions.ontoggle = async () => {
  if (!versions.open || contents.hasChildNodes()) return;
  try {
   for (const item of await api(path + '/versions')) {
    const row = element('p');
    const expiry = item.expiresAt ? ' · ' + t('managedFileExpiredAt') + ' ' + new Date(item.expiresAt).toLocaleDateString() : '';
    row.append('v' + item.version + ' · ' + item.size + ' B' + expiry + ' ');
    const roles=fileRoles();
    if(!roles||roles.includes('FILE_DOWNLOADER'))row.append(action('managedFileDownload', () => download(file, item.version)));
    contents.append(row);
   }
  } catch (failure) { if (visible) message.textContent = failure.message; }
 };
 article.append(versions);
 const roles=fileRoles();
 if (file.kind === 'CA' && !roles) {
  const references = element('details');
  const list = element('ul');
  references.append(element('summary', t('managedFileReferences')), list);
  references.ontoggle = async () => {
   if (!references.open || list.hasChildNodes()) return;
   try {
    const result = await api(path + '/references');
    for (const entry of result.connections) list.append(element('li', entry.name + ' · v' + entry.version));
    if (!result.connections.length) list.append(element('li', t('managedFileNoReferences')));
    if (result.more) list.append(element('li', '…'));
   } catch (failure) { if (visible) message.textContent = failure.message; }
  };
  article.append(references);
 }
 if (!file.archived && (!roles||roles.includes('FILE_MANAGER'))) {
  const form = element('form');
  const input = element('input');
  input.type = 'file';
  input.accept = {CA:'.pem,.crt', CSV:'.csv', JSON:'.json,application/json'}[file.kind];
  input.required = true;
  input.setAttribute('aria-label', t('managedFileNewVersion'));
  const submit = element('button', t('managedFileNewVersion'));
  submit.type = 'submit';
  form.append(input, submit);
  form.onsubmit = event => {
   event.preventDefault();
   run(submit, async () => {
    await upload(input.files[0], path + '/versions', {expectedVersion:file.version});
    await getPage();
    message.textContent = t('managedFileSaved');
   });
  };
  article.append(form, action('managedFileArchive', async () => {
   if (!window.confirm(t('managedFileArchivePrompt'))) return;
   await post(path + '/archive', {expectedVersion:file.version});
   await getPage();
  }));
 }
 return article;
}
function render() {
 if (!visible) return;
 list.replaceChildren(...(rows.length ? rows.map(card) : [element('p', t('managedFileEmpty'))]));
 $('managed-files-next').hidden = !next;
}
$('managed-files-nav').onclick = () => {
 if (bridge.session()?.managedFilesAvailable||fileRoles()?.length) bridge.openPage('managed-files');
};
$('managed-files-reload').onclick = event => run(event.currentTarget, () => getPage());
$('managed-files-next').onclick = event => run(event.currentTarget, () => getPage(true));
let createRequest;
$('managed-file-upload').onchange = () => {createRequest=null;};
$('managed-file-upload').onsubmit = event => {
 event.preventDefault();
 const form = event.currentTarget;
 run(form.querySelector('button'), async () => {
  await upload(form.elements.file.files[0], root, {kind:form.elements.kind.value});
  createRequest=null;
  form.reset();
  await getPage();
  message.textContent = t('managedFileSaved');
 });
};
const editor = $('connection-dialog'), caTools = $('connection-ca-tools');
const caFields = $('connection-ca-fields'), caFiles = $('connection-ca-file'), caVersions = $('connection-ca-version');
const caMessage = $('connection-ca-message'), browseCa = $('connection-ca-select');
const caUpload = $('connection-ca-upload'), form = $('connection-form');
const caHome = caTools.parentNode, caNext = caTools.nextSibling;
let brokerInput = null, tenantEditor = null;
const activeEditor=()=>tenantEditor||editor;
let editorRequest = 0;
function caVisible(open) {
 caFields.hidden = !open;
 browseCa.setAttribute('aria-expanded', String(open));
}
function endpointWithoutCa(endpoint, replaceParameter) {
 const separator = endpoint.startsWith('jdbc:sqlserver:') ? ';' : '?';
 const start = endpoint.indexOf(separator);
 if (start < 0) return endpoint;
 const itemSeparator = separator === '?' ? '&' : ';';
 const options = endpoint.slice(start + 1).split(itemSeparator).filter(Boolean).filter(option => {
  const equals = option.indexOf('=');
  if (equals < 0) return true;
  try {
   const key = decodeURIComponent(option.slice(0, equals)).toLowerCase();
   const value = decodeURIComponent(option.slice(equals + 1));
   return key !== 'rivomeshca' && key !== replaceParameter?.toLowerCase() && !value.toLowerCase().startsWith('rivomesh://');
  } catch {
   return true;
  }
 });
 return endpoint.slice(0, start) + (options.length ? separator + options.join(itemSeparator) : '');
}
function addressWithCa(endpoint, parameter, reference) {
 const separator = endpoint.startsWith('jdbc:sqlserver:') ? ';' : endpoint.includes('?') ? '&' : '?';
 return endpoint + separator + parameter + '=' + caFilePrefix + reference;
}
function connectionExample(product) {
 const parameter = bridge.session()?.managedCaParameters?.[product];
 const example = caAddresses[product] || caAddresses[parameter];
 return parameter && example ? addressWithCa(example, parameter, exampleFile) : '';
}
function connectionAddress(product, value) {
 let address = value.trim();
 if (!address) throw new Error(t('managedFileChooseJdbc'));
 const example = caAddresses[product] || caAddresses[bridge.session()?.managedCaParameters?.[product]];
 const prefix = example.slice(0, example.indexOf('://') + 3);
 if (address.startsWith(prefix.slice('jdbc:'.length))) address = 'jdbc:' + address;
 const host = address.slice(prefix.length).split(/[/?;#]/, 1)[0];
 if (!address.startsWith(prefix) || !host || /[\s#]/.test(address))
  throw new Error(t('managedFileInvalidJdbc').replace('{prefix}', prefix));
 return address;
}
function insert(id, version, name) {
 if (!id || !version) throw new Error(t('managedFileChooseCa'));
 if (brokerInput) {
  if (brokerInput.disabled || !activeEditor().open) return;
  brokerInput.value = 'rivomesh://files/' + id + '@' + version;
  brokerInput.dispatchEvent(new Event('input', {bubbles:true}));
  caMessage.textContent = name + ' · v' + version;
  caVisible(false);
  brokerInput.focus();
  return;
 }
 const {endpoint:input, product} = (tenantEditor?.querySelector("form")||form).elements;
 const parameter = bridge.session()?.managedCaParameters?.[product.value];
 if (!parameter) throw new Error(t('CONNECTION_MANAGED_CA_UNSUPPORTED'));
 const endpoint = endpointWithoutCa(connectionAddress(product.value, input.value), parameter);
 input.value = addressWithCa(endpoint, parameter, id + '@' + version);
 input.dispatchEvent(new Event('input', {bubbles:true}));
 caMessage.textContent = name + ' · v' + version;
 caVisible(false);
 input.focus();
}
async function chooseVersions() {
 const ticket = ++editorRequest;
 const id = caFiles.value;
 caVersions.replaceChildren();
 if (!id) return;
 const versions = await api(root + '/' + id + '/versions');
 if (ticket !== editorRequest || !activeEditor().open || caFiles.value !== id) return;
 for (const row of versions) caVersions.append(new Option('v' + row.version, row.version));
}
browseCa.onclick = async () => {
 if (!caFields.hidden) { editorRequest++; caVisible(false); return; }
 browseCa.disabled = true;
 const ticket = ++editorRequest;
 try {
  const options = [];
  let cursor = '';
  do {
   const data = await api(root + (cursor ? '?after=' + encodeURIComponent(cursor) : ''));
   if (!activeEditor().open || ticket !== editorRequest) return;
   options.push(...data.files.filter(file => file.kind === 'CA' && !file.archived)
    .map(file => new Option(file.name, file.id)));
   cursor = data.next;
  } while (cursor);
  caFiles.replaceChildren(...options);
  caVisible(true);
  await chooseVersions();
 } catch (failure) { if (activeEditor().open) caMessage.textContent = failure.message; }
 finally { browseCa.disabled = false; }
};
caFiles.onchange = () => chooseVersions().catch(failure => { caMessage.textContent = failure.message; });
$('connection-ca-insert').onclick = () => {
 try { insert(caFiles.value, caVersions.value, caFiles.selectedOptions[0]?.textContent); }
 catch (failure) { caMessage.textContent = failure.message; }
};
$('connection-ca-new').onclick = () => {
 try {
  if (!brokerInput) connectionAddress(form.elements.product.value, form.elements.endpoint.value);
  caMessage.textContent = '';
  caUpload.click();
 } catch (failure) { caMessage.textContent = failure.message; }
};
caUpload.onchange = async () => {
 const file = caUpload.files[0], ticket = ++editorRequest;
 caUpload.value = '';
 if (!file) return;
 try {
  const saved = await upload(file, root, {kind:'CA'});
  if (activeEditor().open && ticket === editorRequest) insert(saved.id, saved.version, saved.name);
 } catch (failure) { if (activeEditor().open && ticket === editorRequest) caMessage.textContent = failure.message; }
};
function resetCa(){
 editorRequest++;
 caVisible(false);
 caFiles.replaceChildren();
 caVersions.replaceChildren();
 caMessage.textContent = '';
}
editor.addEventListener('close',()=>{if(!tenantEditor)resetCa();});
window.RivomeshManagedFiles = {
 render,
 tenantCaTools(dialog,fields,product){
  this.releaseTenantTools(dialog);
  if(!fileRoles()?.includes('FILE_USER')||!connectionExample(product)||['SQLSERVER','ORACLE'].includes(product))return false;
  tenantEditor=dialog;
  this.showConnectionTools(product);
  fields.elements.endpoint.parentElement.after(caTools);
  $('connection-ca-new').hidden=true;
  return true;
 },
 releaseTenantTools(dialog){
  if(tenantEditor!==dialog)return;
  tenantEditor=null;
  resetCa();
  caHome.insertBefore(caTools,caNext);
  $('connection-ca-new').hidden=false;
  caTools.hidden=true;
 },
 endpointWithoutCa,
 chooseBrokerCa(input, button) {
  if (input.disabled || !(bridge.session()?.managedFilesAvailable || fileRoles()?.includes('FILE_USER'))) return;
  editorRequest++;
  brokerInput = input;
  button.parentNode.insertBefore(caTools,button.nextSibling);
  caTools.hidden = false;
  caTools.querySelector('details').hidden = true;
  browseCa.hidden = true;
  caMessage.textContent = '';
  caVisible(false);
  browseCa.onclick();
 },
 showConnectionTools(product) {
  if (brokerInput) {
   editorRequest++;
   brokerInput = null;
   caHome.insertBefore(caTools,caNext);
   caTools.querySelector('details').hidden = false;
   browseCa.hidden = false;
   caVisible(false);
   caMessage.textContent = '';
  }
  const example = connectionExample(product);
  caTools.hidden = !example;
  $('connection-ca-example').textContent = example;
  if (caTools.hidden) caVisible(false);
 },
 setVisible(value) {
  if (value === visible) return;
  visible = value;
  if (value) {
   $('managed-file-upload').classList.toggle('hidden',fileRoles()?.includes('FILE_MANAGER')===false);
   const examples = Object.keys(bridge.session()?.managedCaParameters || {}).map(product => {
    const address = connectionExample(product);
    if (!address) return null;
    const item = element('li');
    item.append((window.RivomeshConnections?.productLabel(product) || product) + ' ', element('code', address));
    return item;
   }).filter(Boolean);
   const exampleList = $('managed-file-examples-list');
   exampleList.closest('details').hidden = !examples.length;
   exampleList.replaceChildren(...examples);
   run($('managed-files-reload'), () => getPage());
  }
  else {
   generation++;
   rows = [];
   next = null;
   list.replaceChildren();
   message.textContent = '';
   createRequest=null;
   $('managed-file-upload').reset();
  }
 }
};
})();
