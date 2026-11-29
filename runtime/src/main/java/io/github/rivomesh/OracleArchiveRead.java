package io.github.rivomesh;

import io.github.rivomesh.api.SourcePosition;
import io.github.rivomesh.cdc.Change;
import io.github.rivomesh.cdc.Codec;
import io.github.rivomesh.cdc.OracleDdlEvidence;
import io.github.rivomesh.cdc.SourceTransaction;
import io.github.rivomesh.cdc.TableSchema;

import java.math.BigDecimal;
import java.math.BigInteger;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.sql.CallableStatement;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.regex.Pattern;

/** Inspects a closed archive range using a dedicated, read-only application session. */
final class OracleArchiveRead {
    private static final int QUERY_SECONDS=30;
    private static final int DICTIONARY_SECONDS=120;
    private static final int MAX_PREVIEW_ROWS=10000;
    private static final String DDL_NAME="(\"[A-Z][A-Z0-9_]{0,127}\"|[A-Za-z][A-Za-z0-9_]{0,127})";
    private static final Pattern NULLABLE_COLUMN=Pattern.compile(
            "\\A\\s*ALTER\\s+TABLE\\s+"+DDL_NAME+"\\s*\\.\\s*"+DDL_NAME+"\\s+ADD\\s+"+DDL_NAME
                    +"\\s+(NUMBER\\s*\\(\\s*([1-9][0-9]?)\\s*(?:,\\s*(0|[1-9][0-9]?)\\s*)?\\)"
                    +"|RAW\\s*\\(\\s*([1-9][0-9]{0,3})\\s*\\)|DATE)\\s*;?\\s*\\z",
            Pattern.CASE_INSENSITIVE);

    private OracleArchiveRead(){}

    @FunctionalInterface
    interface Receiver { void committed(SourceTransaction transaction)throws Exception; }

    record ColumnAddition(String owner,String table,String column,String type,int precision,int scale,int length){
        String declaration(){
            return switch(type){
                case "DATE"->"DATE";
                case "RAW"->"RAW("+length+")";
                default->null;
            };
        }

        boolean matches(TableSchema.Column added){
            if(!column.equals(added.name)||!type.equals(added.sourceType)||!added.nullable||added.generationKind!=null)
                return false;
            return switch(type){
                case "NUMBER"->added.precision==precision&&added.scale==scale;
                case "RAW"->added.type==TableSchema.Type.BYTES&&added.length==length;
                case "DATE"->added.type==TableSchema.Type.DATETIME;
                default->false;
            };
        }
    }
    record ReviewedAddition(ColumnAddition column,BigInteger resumeScn){}

    /** Keeps the versioned Oracle dictionary loaded while closed archives extend the same file list. */
    static final class TrackedSession implements AutoCloseable {
        private final Connection root;
        private final List<String> registered=new ArrayList<>();

        TrackedSession(Connection root){this.root=root;}

        void start(OracleArchiveWindow.Coverage range)throws SQLException{
            if(!range.dictionaryTracking||range.files.size()<registered.size()
                    ||!registered.equals(range.files.subList(0,registered.size())))
                throw invalid("ORACLE_ARCHIVE_DICTIONARY_FILE_SET_CHANGED");
            for(int i=registered.size();i<range.files.size();i++){
                String file=range.files.get(i);
                addLog(root,file,i==0);
                registered.add(file);
            }
            startLogMiner(root,range);
        }

        @Override public void close()throws SQLException{
            if(!registered.isEmpty())endLogMiner(root);
        }
    }

    private static final class DdlBlocked extends IllegalStateException {
        final OracleDdlEvidence evidence;
        final ColumnAddition addition;
        DdlBlocked(OracleDdlEvidence evidence,ColumnAddition addition){
            super("ORACLE_REDO_DDL_REQUIRES_PLAN");
            this.evidence=evidence;
            this.addition=addition;
        }
    }

    static OracleDdlEvidence failedDdl(Throwable failure){
        for(Throwable cause=failure;cause!=null;cause=cause.getCause())
            if(cause instanceof DdlBlocked blocked)return blocked.evidence;
        return null;
    }

    static Map<String,Object> inspect(Connection root,String pdb,OracleArchiveWindow.Coverage range,
                                     Map<String,TableSchema> tables,SourcePosition anchor)throws Exception{
        Preview preview=new Preview();
        visit(root,pdb,range,tables,anchor,null,"oracle-preview",MAX_PREVIEW_ROWS,preview::record);
        return preview.result();
    }

    static Map<String,Object> inspectBlockedDdl(Connection root,String pdb,OracleArchiveWindow.Coverage range,
            Map<String,TableSchema> tables,SourcePosition anchor,BigInteger after,String generation,
            OracleDdlEvidence expected)throws Exception{
        try{
            visit(root,pdb,range,tables,anchor,after,generation,1,true,null,null,transaction->{
                throw invalid("ORACLE_DDL_REVIEW_ORIGINAL_EVENT_CHANGED");
            });
        }catch(DdlBlocked blocked){
            if(!expected.equals(blocked.evidence))throw invalid("ORACLE_DDL_REVIEW_ORIGINAL_EVENT_CHANGED");
            if(blocked.addition==null)return Map.of("state","UNCLASSIFIED");
            var event=blocked.addition;
            if(event.declaration()!=null)
                return Map.of("state","MATCHED","kind","ADD_NULLABLE_"+event.type(),"owner",event.owner(),"table",event.table(),
                        "column",event.column(),"oracleType",event.declaration());
            return Map.of("state","MATCHED","kind","ADD_NULLABLE_NUMBER","owner",event.owner(),"table",event.table(),
                    "column",event.column(),"precision",event.precision(),"scale",event.scale());
        }
        throw invalid("ORACLE_DDL_REVIEW_ORIGINAL_EVENT_CHANGED");
    }

    static void visit(Connection root,String pdb,OracleArchiveWindow.Coverage range,Map<String,TableSchema> tables,
                      SourcePosition anchor,BigInteger after,String generation,int maxTransactionRows,Receiver receiver)throws Exception{
        visit(root,pdb,range,tables,anchor,after,generation,maxTransactionRows,false,null,null,receiver);
    }

    static void visit(Connection root,String pdb,OracleArchiveWindow.Coverage range,Map<String,TableSchema> tables,
                      SourcePosition anchor,BigInteger after,String generation,int maxTransactionRows,
                      TrackedSession session,Receiver receiver)throws Exception{
        visit(root,pdb,range,tables,anchor,after,generation,maxTransactionRows,false,null,session,receiver);
    }

    static ReviewedAddition requireDrainedDdlPrefix(Connection root,String pdb,OracleArchiveWindow.Coverage range,Map<String,TableSchema> tables,
            SourcePosition anchor,BigInteger after,String generation,OracleDdlEvidence exact)throws Exception{
        return visit(root,pdb,range,tables,anchor,after,generation,1,false,exact,null,transaction->{
            throw invalid("ORACLE_DDL_PRECEDING_TRANSACTIONS_REQUIRE_REPLAY");
        });
    }

    private static ReviewedAddition visit(Connection root,String pdb,OracleArchiveWindow.Coverage range,Map<String,TableSchema> tables,
                      SourcePosition anchor,BigInteger after,String generation,int maxTransactionRows,boolean reviewDdl,
                      OracleDdlEvidence drainedThrough,TrackedSession session,Receiver receiver)throws Exception{
        if(tables.isEmpty()||tables.size()>200)throw invalid("ORACLE_ARCHIVE_TABLE_LIMIT");
        if(maxTransactionRows<1)throw invalid("ORACLE_ARCHIVE_ROW_LIMIT");
        if(range.files.isEmpty())throw invalid("ORACLE_ARCHIVE_LOG_GAP");
        if(tables.values().stream().flatMap(table->table.columns.stream()).anyMatch(OracleDate::isColumn))
            OracleDate.prepareSession(root);
        if(session!=null){
            session.start(range);
            return read(root,pdb,range,tables,anchor,after,generation,maxTransactionRows,reviewDdl,drainedThrough,receiver);
        }
        try(AutoCloseable cleanup=()->endLogMiner(root)){
            registerLogs(root,range);
            startLogMiner(root,range);
            return read(root,pdb,range,tables,anchor,after,generation,maxTransactionRows,reviewDdl,drainedThrough,receiver);
        }
    }

    static void registerLogs(Connection root,OracleArchiveWindow.Coverage range)throws SQLException{
        if(range.files.isEmpty())throw invalid("ORACLE_ARCHIVE_LOG_GAP");
        for(int i=0;i<range.files.size();i++)addLog(root,range.files.get(i),i==0);
    }

    private static void addLog(Connection root,String file,boolean first)throws SQLException{
        String mode=first?"NEW":"ADDFILE";
        try(CallableStatement add=root.prepareCall("BEGIN DBMS_LOGMNR.ADD_LOGFILE(?, DBMS_LOGMNR."+mode+"); END;")){
            add.setQueryTimeout(QUERY_SECONDS);
            add.setString(1,file);
            add.execute();
        }catch(SQLException unavailable){
            if(unavailable.getErrorCode()==308||unavailable.getErrorCode()==1284)
                throw new IllegalStateException("ORACLE_ARCHIVE_LOG_GAP",unavailable);
            throw unavailable;
        }
    }

    private static void startLogMiner(Connection root,OracleArchiveWindow.Coverage range)throws SQLException{
        String dictionary=range.dictionaryTracking?"DBMS_LOGMNR.DICT_FROM_REDO_LOGS+DBMS_LOGMNR.DDL_DICT_TRACKING"
                :"DBMS_LOGMNR.DICT_FROM_ONLINE_CATALOG";
        try(CallableStatement start=root.prepareCall("BEGIN DBMS_LOGMNR.START_LOGMNR(STARTSCN=>?, ENDSCN=>?, "
                +"OPTIONS=>"+dictionary+"+DBMS_LOGMNR.COMMITTED_DATA_ONLY); END;")){
            start.setQueryTimeout(range.dictionaryTracking?DICTIONARY_SECONDS:QUERY_SECONDS);
            start.setBigDecimal(1,new BigDecimal(range.start));
            start.setBigDecimal(2,new BigDecimal(range.end.subtract(BigInteger.ONE)));
            start.execute();
        }
    }

    private static void endLogMiner(Connection root)throws SQLException{
        try(CallableStatement end=root.prepareCall("BEGIN DBMS_LOGMNR.END_LOGMNR; END;")){
            end.setQueryTimeout(QUERY_SECONDS);
            end.execute();
        }
    }

    private static ReviewedAddition read(Connection root,String pdb,OracleArchiveWindow.Coverage range,
                             Map<String,TableSchema> tables,SourcePosition anchor,BigInteger after,String generation,
                             int maxTransactionRows,boolean reviewDdl,OracleDdlEvidence drainedThrough,Receiver receiver)throws Exception{
        String scope=String.join(" OR ",Collections.nCopies(tables.size(),"(seg_owner=? AND table_name=?)"));
        String matches=drainedThrough==null?scope
                :"("+scope+") AND operation NOT IN ('START','COMMIT','ROLLBACK','DDL','INTERNAL')";
        String upper=drainedThrough==null||range.dictionaryTracking?"":" AND %s<=?";
        String order=range.dictionaryTracking
                ?"CASE WHEN operation='MISSING_SCN' THEN 0 ELSE 1 END,CASE WHEN operation='DDL' THEN scn ELSE commit_scn END,"
                    +"CASE WHEN operation='DDL' THEN 0 ELSE 1 END,RAWTOHEX(xid),scn,rs_id,ssn"
                :"CASE WHEN operation IN ('MISSING_SCN','DDL') THEN 0 ELSE 1 END,commit_scn,RAWTOHEX(xid),scn,rs_id,ssn";
        String sql="SELECT operation,seg_owner,table_name,start_scn,commit_scn,RAWTOHEX(xid),csf,status,sql_redo,sql_undo,rollback,RAWTOHEX(src_con_guid),src_con_uid,scn,rs_id,ssn,info "
                +"FROM v$logmnr_contents WHERE operation='MISSING_SCN' OR ((src_con_name=? OR RAWTOHEX(src_con_guid)=? OR src_con_uid=?) AND ("
                +(after==null?scope:"(operation='DDL' AND scn>?"+upper.formatted("scn")+") OR (commit_scn>?"
                    +upper.formatted("commit_scn")+" AND ("+matches+"))") +")) "
                +"ORDER BY "+order;
        Commit group=null;
        SourcePosition checkpoint=anchor;
        boolean acceptedDdl=false;
        ColumnAddition addition=null;
        BigInteger endOfApprovedTransaction=null;
        try(PreparedStatement query=root.prepareStatement(sql)){
            query.setQueryTimeout(range.dictionaryTracking?DICTIONARY_SECONDS:QUERY_SECONDS);
            query.setFetchSize(32);
            query.setString(1,pdb);
            query.setString(2,anchor.getPayload().get("pdbGuid"));
            query.setBigDecimal(3,new BigDecimal(anchor.getPayload().get("pdbUid")));
            int index=4;
            if(after!=null){
                BigDecimal cutoff=upper.isEmpty()?null:new BigDecimal(range.end.subtract(BigInteger.ONE));
                query.setBigDecimal(index++,new BigDecimal(after));
                if(cutoff!=null)query.setBigDecimal(index++,cutoff);
                query.setBigDecimal(index++,new BigDecimal(after));
                if(cutoff!=null)query.setBigDecimal(index++,cutoff);
            }
            for(TableSchema table:tables.values()){
                query.setString(index++,table.database);
                query.setString(index++,table.name);
            }
            try(ResultSet rows=query.executeQuery()){
                while(rows.next()){
                    String operation=rows.getString(1);
                    if("MISSING_SCN".equals(operation))throw invalid("ORACLE_ARCHIVE_LOG_GAP");
                    if(acceptedDdl&&range.dictionaryTracking
                            &&scn(rows.getString("DDL".equals(operation)?14:5)).compareTo(endOfApprovedTransaction)>0)break;
                    if("DDL".equals(operation)){
                        if(group!=null){
                            var transaction=group.transaction(anchor,generation);
                            receiver.committed(transaction);
                            checkpoint=transaction.position;
                        }
                        OracleDdlEvidence evidence=after==null?null:ddlEvidence(checkpoint,range,rows);
                        if(drainedThrough!=null&&sameDdlRow(drainedThrough,evidence)&&!acceptedDdl){
                            String recordedCommit=rows.getString(5);
                            BigInteger commit=recordedCommit==null?null:scn(recordedCommit);
                            if(commit!=null&&commit.compareTo(range.end)>=0)
                                throw invalid("ORACLE_DDL_COMMIT_SCN_UNPROVEN");
                            if(range.dictionaryTracking&&(commit==null||commit.compareTo(scn(evidence.eventScn()))<0))
                                throw invalid("ORACLE_DDL_COMMIT_SCN_UNPROVEN");
                            endOfApprovedTransaction=range.dictionaryTracking?commit:range.end.subtract(BigInteger.ONE);
                            if(evidence.kind()==OracleDdlEvidence.Kind.USER_DDL)
                                addition=nullableColumnAddition(rows.getString(9),tables);
                            acceptedDdl=true;
                            continue;
                        }
                        if(drainedThrough!=null)throw invalid("ORACLE_DDL_OTHER_ARCHIVE_EVENT_REQUIRES_PLAN");
                        throw new DdlBlocked(evidence,reviewDdl&&evidence!=null&&evidence.kind()==OracleDdlEvidence.Kind.USER_DDL
                                ?nullableColumnAddition(rows.getString(9),tables):null);
                    }
                    if(drainedThrough!=null)throw invalid("ORACLE_DDL_PRECEDING_TRANSACTIONS_REQUIRE_REPLAY");
                    requirePdb(anchor,rows.getString(12),rows.getString(13));
                    if(!Arrays.asList("INSERT","UPDATE","DELETE").contains(operation))
                        throw invalid("ORACLE_REDO_OPERATION_UNSUPPORTED");
                    if(rows.getInt(7)!=0||rows.getInt(8)!=0)throw invalid("ORACLE_REDO_ROW_UNSUPPORTED");
                    if(rows.getInt(11)!=0)throw invalid("ORACLE_REDO_PARTIAL_ROLLBACK_UNSUPPORTED");
                    BigInteger start=scn(rows.getString(4)),commit=scn(rows.getString(5));
                    if(start.compareTo(range.start)<0||commit.compareTo(range.end)>=0||commit.compareTo(start)<0)
                        throw invalid("ORACLE_ARCHIVE_TRANSACTION_CROSSES_RANGE");
                    String xid=rows.getString(6);
                    if(xid==null||!xid.matches("[0-9A-F]{16}"))throw invalid("ORACLE_REDO_XID_INVALID");
                    if(group==null||!group.commit.equals(commit)){
                        if(group!=null){
                            var transaction=group.transaction(anchor,generation);
                            receiver.committed(transaction);
                            checkpoint=transaction.position;
                        }
                        group=new Commit(start,commit,xid);
                    }else if(!group.xid.equals(xid)||!group.start.equals(start)){
                        throw invalid("ORACLE_REDO_COMMIT_ORDER_UNPROVEN");
                    }
                    if(group.changes.size()>=maxTransactionRows)throw invalid("TRANSACTION_ROW_LIMIT");
                    TableSchema table=tables.get(rows.getString(2)+"."+rows.getString(3));
                    if(table==null)throw invalid("ORACLE_REDO_TABLE_OR_OPERATION_MISMATCH");
                    String redo=rows.getString(9),undo=rows.getString(10);
                    group.textBytes=Math.addExact(group.textBytes,3L*((redo==null?0:redo.length())+(undo==null?0:undo.length())));
                    if(group.textBytes>16L*1024*1024)throw invalid("ORACLE_TRANSACTION_BYTE_LIMIT");
                    Change event=OracleRedoDml.decode(table,operation,redo,undo);
                    event.eventId=group.id+":"+group.changes.size();
                    group.changes.add(event);
                }
            }
        }
        if(drainedThrough!=null&&!acceptedDdl)throw invalid("ORACLE_DDL_REVIEW_ORIGINAL_EVENT_CHANGED");
        if(group!=null)receiver.committed(group.transaction(anchor,generation));
        return addition==null?null:new ReviewedAddition(addition,endOfApprovedTransaction);
    }

    private static boolean sameDdlRow(OracleDdlEvidence expected,OracleDdlEvidence observed){
        return observed!=null&&expected.checkpointSha256().equals(observed.checkpointSha256())
                &&expected.eventScn().equals(observed.eventScn())&&expected.recordSetId().equals(observed.recordSetId())
                &&expected.statementSequence().equals(observed.statementSequence())&&expected.kind()==observed.kind()
                &&expected.decodedSqlSha256().equals(observed.decodedSqlSha256());
    }

    static ColumnAddition nullableColumnAddition(String sql,Map<String,TableSchema> tables){
        var statement=NULLABLE_COLUMN.matcher(sql);
        if(!statement.matches())return null;
        String owner=ddlName(statement.group(1)),table=ddlName(statement.group(2));
        if(owner==null||table==null||!tables.containsKey(owner+"."+table))return null;
        String column=ddlName(statement.group(3));
        if(column==null)return null;
        if(statement.group(5)!=null){
            int precision=Integer.parseInt(statement.group(5));
            int scale=statement.group(6)==null?0:Integer.parseInt(statement.group(6));
            return precision<=38&&scale<=precision?new ColumnAddition(owner,table,column,"NUMBER",precision,scale,0):null;
        }
        if(statement.group(7)!=null){
            int length=Integer.parseInt(statement.group(7));
            return length<=2000?new ColumnAddition(owner,table,column,"RAW",0,0,length):null;
        }
        return new ColumnAddition(owner,table,column,"DATE",0,0,0);
    }

    private static String ddlName(String value){
        String upper=value.toUpperCase(Locale.ROOT);
        if(!value.startsWith("\""))return upper;
        return upper.equals(value)?value.substring(1,value.length()-1):null;
    }

    private static final class Commit {
        final BigInteger start,commit;
        final String xid,id;
        final List<Change> changes=new ArrayList<>();
        long textBytes;

        Commit(BigInteger start,BigInteger commit,String xid){
            this.start=start;this.commit=commit;this.xid=xid;
            this.id="oracle:"+commit+":"+xid;
        }

        SourceTransaction transaction(SourcePosition anchor,String generation){
            Map<String,String> fields=new LinkedHashMap<>(anchor.getPayload());
            fields.put("scn",commit.toString());
            fields.put("xid",xid);
            SourceTransaction out=new SourceTransaction();
            out.id=id;
            out.position=new SourcePosition(1,"ORACLE",anchor.getSourceId(),fields);
            out.attributes.put("startScn",start.toString());
            out.streamGeneration=generation;
            out.changes=changes;
            out.validate();
            return out;
        }
    }

    private static final class Preview {
        final MessageDigest digest=MessageDigest.getInstance("SHA-256");
        final Map<String,Integer> operations=new LinkedHashMap<>();
        int transactions,rows;
        SourcePosition lastCommit;

        Preview()throws Exception{}

        void record(SourceTransaction transaction){
            rows=Math.addExact(rows,transaction.changes.size());
            if(rows>MAX_PREVIEW_ROWS)throw invalid("ORACLE_ARCHIVE_PREVIEW_ROW_LIMIT");
            transactions++;
            lastCommit=transaction.position;
            for(Change event:transaction.changes)operations.merge(event.operation.name(),1,Integer::sum);
            digest.update(Codec.encode(transaction).getBytes(StandardCharsets.UTF_8));
            digest.update((byte)'\n');
        }

        Map<String,Object> result(){
            StringBuilder checksum=new StringBuilder();
            for(byte value:digest.digest())checksum.append(String.format("%02x",value&255));
            Map<String,Object> report=new LinkedHashMap<>();
            report.put("committedTransactions",transactions);
            report.put("operations",operations);
            report.put("contentSha256",checksum.toString());
            if(lastCommit!=null)report.put("lastCommit",lastCommit);
            return report;
        }
    }

    private static void requirePdb(SourcePosition anchor,String guid,String uid){
        if(!matchesPdb(anchor,guid,uid))throw invalid("ORACLE_REDO_PDB_IDENTITY_CHANGED");
    }

    private static boolean matchesPdb(SourcePosition anchor,String guid,String uid){
        boolean guidPresent=guid!=null&&!guid.matches("0{32}");
        boolean uidPresent=uid!=null&&!"0".equals(uid);
        return (guidPresent||uidPresent)
                &&(!guidPresent||guid.equals(anchor.getPayload().get("pdbGuid")))
                &&(!uidPresent||uid.equals(anchor.getPayload().get("pdbUid")));
    }

    private static OracleDdlEvidence ddlEvidence(SourcePosition anchor,OracleArchiveWindow.Coverage range,ResultSet row){
        try{
            return ddlEvidence(anchor,range,row.getString(12),row.getString(13),row.getString(7),row.getString(8),
                    row.getString(11),row.getString(14),row.getString(15),row.getString(16),row.getString(17),row.getString(9));
        }catch(SQLException unavailable){
            // Reading optional evidence cannot change the archive DDL stop.
            return null;
        }
    }

    static OracleDdlEvidence ddlEvidence(SourcePosition anchor,OracleArchiveWindow.Coverage range,
            String guid,String uid,String continues,String status,String rollback,
            String eventScn,String recordSet,String statementSequence,String info,String redo){
        if(!matchesPdb(anchor,guid,uid)||!"0".equals(continues)||!"0".equals(status)||!"0".equals(rollback)
                ||redo==null||redo.isBlank()||redo.length()>4000||recordSet==null
                ||redo.codePoints().anyMatch(cp->cp>=Character.MIN_SURROGATE&&cp<=Character.MAX_SURROGATE))return null;
        OracleDdlEvidence.Kind kind=switch(info==null?"":info){
            case "USER DDL","USER DDL (PlSql=0 RecDep=0)"->OracleDdlEvidence.Kind.USER_DDL;
            case "INTERNAL DDL"->OracleDdlEvidence.Kind.INTERNAL_DDL;
            default->null;
        };
        try{
            return new OracleDdlEvidence(Codec.sha256(Codec.encode(anchor)),range.start.toString(),range.end.toString(),
                    eventScn,recordSet.trim(),statementSequence,kind,Codec.sha256(redo));
        }catch(IllegalArgumentException unavailable){
            return null;
        }
    }

    private static BigInteger scn(String value){
        if(value==null||!value.matches("[1-9][0-9]{0,19}"))throw invalid("ORACLE_REDO_SCN_INVALID");
        return new BigInteger(value);
    }

    private static IllegalStateException invalid(String code){return new IllegalStateException(code);}
}
