import assert from 'node:assert/strict';
import {readFile} from 'node:fs/promises';
import {runInNewContext} from 'node:vm';
import {test} from 'node:test';
import {JSDOM} from 'jsdom';

const code=await readFile(new URL('../../runtime/src/main/resources/console/sql-editor.js',import.meta.url),'utf8');
const window={};
runInNewContext(code,{window});
const {currentStatement,format,formatInput,completionRange,hasClientCommands}=window.RivomeshSqlEditor;

test('PostgreSQL arrays, dollar strings, escape strings and comments use their own lexical boundaries',()=>{
 const options={dialect:'POSTGRESQL'};
 const quoted=String.raw`SELECT ARRAY[[1,2],[3,4]], $x$BEGIN;GO$x$, E'an\'escape;';`;
 const script=quoted+'\nSELECT 42;';
 assert.equal(currentStatement(script,quoted.indexOf('GO'),options),quoted.slice(0,-1));
 assert.equal(currentStatement(script,script.indexOf('42'),options),'SELECT 42');
 const sql="SELECT '-- BEGIN; GO' /* outer /* inner */ comment */ FROM t WHERE n=1";
 assert.equal(format(sql,options),sql.replace(' FROM','\nFROM').replace(' WHERE','\nWHERE'));
 const procedure='CREATE FUNCTION f() RETURNS integer LANGUAGE SQL BEGIN ATOMIC SELECT 1; END;';
 assert.equal(currentStatement(procedure,procedure.indexOf('SELECT'),options),'');
 assert.equal(format(procedure,options),null);
});

test('SQL Server executes the batch at the cursor and keeps identifiers and variable assignments intact',()=>{
 const options={dialect:'SQL_SERVER'};
 const first="DECLARE @id int = 7;\nSELECT @id AS [a;]]GO], 'GO';";
 const second="SELECT 'line one\nGO\nline two' AS [b];";
 const sql=first+'\r\nGO -- next batch\r\n'+second+'\r\nGO';
 assert.equal(currentStatement(sql,sql.indexOf('SELECT'),options),first);
 assert.equal(currentStatement(sql,sql.indexOf('line two'),options),second);
 assert.equal(hasClientCommands(sql,options),true);
 assert.equal(hasClientCommands(second,options),false);
 assert.equal(currentStatement('SELECT 1;\nGO 2\nSELECT 3;',5,options),'');
 assert.equal(format('SELECT 1;\nGO 2\nSELECT 3;',options),null);
});

test('MySQL distinguishes minus from comments and refuses mode-dependent quote boundaries',()=>{
 const mysql={dialect:'MYSQL'};
 const sql='SELECT 2--1; # retained comment;\nSELECT `column;` FROM `orders`;';
 assert.equal(currentStatement(sql,8,mysql),'SELECT 2--1');
 assert.equal(currentStatement(sql,sql.indexOf('orders'),mysql),'# retained comment;\nSELECT `column;` FROM `orders`');
 const ambiguous=String.raw`SELECT 'a\'; SELECT 2;`;
 assert.equal(currentStatement(ambiguous,4,mysql),'');
 assert.equal(format(ambiguous,mysql),null);
 assert.equal(format('DELIMITER //\nSELECT 1//',mysql),null);
 assert.equal(hasClientCommands('DELIMITER //\nSELECT 1//',mysql),true);
});

test('Oracle alternative quotes protect apostrophes and delimiters; PL/SQL blocks require selection',()=>{
 const options={dialect:'ORACLE'};
 const first="SELECT nq'[it's FROM;]' FROM dual";
 const sql=first+';\nSELECT 2 FROM dual;';
 assert.equal(currentStatement(sql,sql.indexOf('it'),options),first);
 assert.equal(format(first,options),first.replace(' FROM dual','\nFROM dual'));
 assert.equal(currentStatement('BEGIN\n  NULL;\nEND;\n/',12,options),'');
 assert.equal(hasClientCommands('BEGIN\n  NULL;\nEND;',options),false);
});

test('completion excludes quoted text, comments and ambiguous SQL, and replaces the exact word',()=>{
 const options={dialect:'POSTGRESQL'};
 for(const sql of ["SELECT 'SEL",'SELECT 1 -- SEL','SELECT /* SEL','SELECT "SEL','SELECT $x$SEL'])
   assert.equal(completionRange(sql,sql.length,options),null);
 const range=completionRange('SELECT 客户编号',9,options);
 assert.equal(range.prefix,'客户');
 assert.equal(range.start,7);
 assert.equal(range.end,11);
});

test('native completion replaces the whole quoted identifier and preserves adjacent SQL',()=>{
 for (const [dialect,open,close] of [
   ['MYSQL','`','`'],['POSTGRESQL','"','"'],['SQL_SERVER','[',']'],['ORACLE','"','"']
 ]) {
   const options={dialect,identifierQuote:open};
   const prefix=dialect==='ORACLE'?'客户 ':('客户 '+close);
   const typed=dialect==='ORACLE'?prefix:prefix+close;
   const lhs='SELECT t.'+open+typed;
   const current=lhs+'suffix'+close+' FROM t';
   for(const script of [lhs,current]) {
     const range=completionRange(script,lhs.length,options);
     assert.equal(range.prefix,prefix,dialect);
     assert.equal(range.start,9,dialect);
     assert.equal(range.end,script.endsWith(' FROM t')?script.length-7:script.length,dialect);
     assert.equal(range.identifierOnly,true,dialect);
   }
   assert.equal(completionRange(current,current.length-7,options),null,dialect);
   assert.equal(completionRange(lhs+' SELECT 2',lhs.length,options),null,dialect);
   const sql='SELECT '+open;
   assert.equal(completionRange(sql,sql.length,options).prefix,'',dialect);
   assert.equal(completionRange("SELECT 'a",9,options),null,dialect);
 }
 const sql='SELECT "placeholder';
 assert.equal(completionRange(sql,sql.length,{dialect:'SQL_SERVER',identifierQuote:'['}),null);
 assert.equal(completionRange(sql,sql.length,{dialect:'MYSQL',identifierQuote:'`'}),null);
});


test('formatting preserves the active SQL and the direction of a text selection',()=>{
 const dom=new JSDOM('<textarea></textarea>');
 try {
   const area=dom.window.document.querySelector('textarea');
   const options={dialect:'MYSQL'};
   const sql="SELECT 'first;'; SELECT id   FROM t   WHERE id=1";
   const formatted="SELECT 'first;'; SELECT id\nFROM t\nWHERE id=1";
   area.value=sql;
   area.setSelectionRange(sql.length,sql.length);
   assert.equal(formatInput(area,options),true);
   assert.equal(area.value,formatted);
   assert.equal(area.selectionStart,formatted.length);
   assert.equal(area.selectionEnd,formatted.length);
   assert.equal(currentStatement(area.value,area.selectionStart,options),'SELECT id\nFROM t\nWHERE id=1');

   area.value=sql;
   area.setSelectionRange(sql.indexOf('SELECT id'),sql.length,'backward');
   assert.equal(formatInput(area,options),true);
   assert.equal(area.value.slice(area.selectionStart,area.selectionEnd),'SELECT id\nFROM t\nWHERE id=1');
   assert.equal(area.selectionDirection,'backward');
 } finally {
   dom.window.close();
 }
});

test('completion resolves aliases in the current flat SELECT only, including FROM after caret',()=>{
 const options={dialect:'POSTGRESQL',identifierQuote:'"'};
 function source(sql){
  const position=sql.indexOf('|'), script=sql.replace('|','');
  const range=completionRange(script,position,options);
  return range&&window.RivomeshSqlEditor.completionSource(script,range.start,options);
 }
 assert.deepEqual({...source('select a.i| from "sales"."Order" AS a where')},{schema:'sales',table:'Order'});
 assert.equal(source("select 'a.|' from users a"),null);
 assert.equal(source('select /* a.| */ 1 from users a'),null);
 assert.equal(source('select a.| from (select * from users) a'),null);
 assert.equal(source('select a.| from users a join persons a'),null);
 assert.equal(source('select * from users a; select a.| from orders a /* from users a */').table,'orders');
});

test('outer aliases of local CTEs never borrow catalog columns from a namesake',()=>{
 const resolve=(sql,options={dialect:'POSTGRESQL'})=>{
  const start=sql.indexOf('|');
  return window.RivomeshSqlEditor.completionSource(sql.replace('|',''),start,options);
 };
 const local=resolve('with x as (select a.id, coalesce(a.n, 0) as amount, \'(\' as label from a) select b.| from x b');
 assert.deepEqual([...local.localColumns].map(item=>item.value),['id','amount','label']);
 assert.deepEqual([...resolve('with x as (select 1), y("A B",n) as (select 1,2 from x) select y.| from y').localColumns].map(item=>item.value),['"A B"','n']);
 assert.deepEqual([...resolve('with x as (select * from t) select x.| from x').localColumns],[]);
 assert.deepEqual({...resolve('with x as (select 1) select x.| from public.x')},{schema:'public',table:'x'});
 assert.equal(resolve('with x as (select 1) select b.| from x b join t b'),null);
 assert.deepEqual([...resolve('with x as (select id from t) select x.| from x',{dialect:'MYSQL'}).localColumns].map(item=>item.value),['id']);
});
