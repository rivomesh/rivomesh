package io.github.rivomesh;

import com.github.shyiko.mysql.binlog.GtidSet;
import io.github.rivomesh.api.SourcePosition;
import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.Locale;
import java.util.Map;
import java.util.TreeMap;
import java.util.regex.Pattern;

/** Proves a historical MySQL cut against the selected writer's native retained log. */
final class MysqlHistoricalStart {
    private static final String UUID="[0-9a-f]{8}(?:-[0-9a-f]{4}){3}-[0-9a-f]{12}";
    private static final Pattern PREFIX=Pattern.compile(
            "([0-9a-fA-F]{8}(?:-[0-9a-fA-F]{4}){3}-[0-9a-fA-F]{12}):1(?:-([1-9][0-9]{0,18}))?");
    private static final Pattern LOG_FILE=Pattern.compile("[A-Za-z0-9_.-]{1,255}");
    private static final Pattern SID=Pattern.compile(UUID);
    private static final Pattern NUMBER=Pattern.compile("[1-9][0-9]{0,18}");
    private static final Pattern GTID_EVENT=Pattern.compile("SET @@SESSION\\.GTID_NEXT\\s*=\\s*'("+UUID+":([1-9][0-9]{0,18}))'",
            Pattern.CASE_INSENSITIVE);
    private static final int PAGE=512;
    private static final int MAX_SET_LENGTH=256*1024;

    private MysqlHistoricalStart(){}

    record Prefix(String uuid,long end){
        String set(){return uuid+":1"+(end==1?"":"-"+end);}
    }

    static Prefix prefix(String input){
        if(input!=null&&input.length()<=64){
            var match=PREFIX.matcher(input.strip());
            if(match.matches()){
                try{
                    return new Prefix(match.group(1).toLowerCase(Locale.ROOT),
                            match.group(2)==null?1:Long.parseLong(match.group(2)));
                }catch(NumberFormatException invalid){/* A MySQL transaction number must fit a signed long. */}
            }
        }
        throw new IllegalArgumentException("MYSQL_HISTORICAL_GTID_PREFIX_REQUIRED");
    }

    static SourcePosition origin(SourcePosition head,Prefix requested){
        Prefix executed=prefix(head.getPayload().get("gtidSet"));
        if(!executed.uuid.equalsIgnoreCase(head.getPayload().get("serverUuid"))
                ||!executed.uuid.equals(requested.uuid)||requested.end>executed.end)
            throw new IllegalArgumentException("MYSQL_HISTORICAL_POSITION_NOT_ON_WRITER");
        // GTID auto-positioning supplies the physical filename and offset after connecting.
        return new SourcePosition(1,"MYSQL",head.getSourceId(),
                Map.of("gtidSet",requested.set(),"serverUuid",executed.uuid,"file","","offset","4"));
    }

    static String groupSet(String input){return groupSet(input,false).toString();}

    private static GtidSet groupSet(String input,boolean emptyAllowed){
        if(input!=null&&input.length()<=MAX_SET_LENGTH){
            String canonical=input.replaceAll("\\s+","").toLowerCase(Locale.ROOT);
            if(canonical.isEmpty()&&emptyAllowed)return Gtids.parse("");
            var sids=new TreeMap<String,String>();
            try{
                for(String part:canonical.split(",",-1)){
                    var fields=part.split(":",-1);
                    if(fields.length<2||!SID.matcher(fields[0]).matches()||sids.putIfAbsent(fields[0],part)!=null)
                        throw new IllegalArgumentException();
                    long previous=0;
                    for(int i=1;i<fields.length;i++){
                        String[] interval=fields[i].split("-",-1);
                        if(interval.length>2||!NUMBER.matcher(interval[0]).matches())throw new IllegalArgumentException();
                        long first=Long.parseLong(interval[0]);
                        if(first<=previous||(interval.length==2&&!NUMBER.matcher(interval[1]).matches()))throw new IllegalArgumentException();
                        previous=interval.length==2?Long.parseLong(interval[1]):first;
                        if(previous<first)throw new IllegalArgumentException();
                    }
                }
                return Gtids.parse(String.join(",",sids.values()));
            }catch(IllegalArgumentException invalid){/* Reject unsupported and out-of-range transaction numbers. */}
        }
        throw new IllegalArgumentException("MYSQL_HISTORICAL_GROUP_GTID_SET_INVALID");
    }

    static SourcePosition groupOrigin(SourcePosition head,String requested,String groupUuid){
        if(groupUuid==null||!SID.matcher(groupUuid).matches())throw new IllegalStateException("MYSQL_HISTORICAL_GROUP_UNKNOWN");
        String cut=groupSet(requested);
        if(!Gtids.contains(head.getPayload().get("gtidSet"),cut))
            throw new IllegalArgumentException("MYSQL_HISTORICAL_POSITION_NOT_ON_WRITER");
        // The logical GTID cut is identical after an election. The resumed stream records the physical member.
        return new SourcePosition(1,"MYSQL",head.getSourceId(),
                Map.of("gtidSet",cut,"groupUuid",groupUuid,"serverUuid","","file","","offset","4"));
    }

    private record Header(long offset,GtidSet executed){}

    static void proveGroupCut(Connection connection,SourcePosition head,SourcePosition cut,long deadline)throws SQLException{
        String headFile=head.getPayload().get("file");
        long headOffset=Long.parseLong(head.getPayload().get("offset"));
        var requested=groupSet(cut.getPayload().get("gtidSet"),false);
        var files=new ArrayList<String>();
        try(var query=connection.createStatement()){
            query.setQueryTimeout(5);
            try(var logs=query.executeQuery("SHOW BINARY LOGS")){
                while(logs.next()){
                    String file=logs.getString(1);
                    if(!LOG_FILE.matcher(file).matches())throw unverified();
                    files.add(file);
                    if(file.equals(headFile))break;
                }
            }
            if(files.isEmpty()||!files.getLast().equals(headFile))throw unverified();
            for(int i=files.size()-1;i>=0;i--){
                String file=files.get(i);
                checkDeadline(deadline);
                Header boundary=header(query,file);
                if(file.equals(headFile)&&boundary.offset>headOffset)throw unverified();
                if(!boundary.executed.isContainedWithin(requested))continue;
                if(requested.isContainedWithin(boundary.executed))return;
                scanCut(query,file,boundary,requested,file.equals(headFile)?headOffset:Long.MAX_VALUE,deadline);
                return;
            }
        }
        throw unverified();
    }

    private static Header header(java.sql.Statement query,String file)throws SQLException{
        try(var rows=query.executeQuery("SHOW BINLOG EVENTS IN '"+file+"' FROM 4 LIMIT 4")){
            while(rows.next()){
                if(!file.equals(rows.getString(1)))throw unverified();
                if("Previous_gtids".equals(rows.getString(3))){
                    long offset=rows.getLong(5);
                    if(offset<=rows.getLong(2))throw unverified();
                    return new Header(offset,groupSet(rows.getString(6),true));
                }
            }
        }
        throw unverified();
    }

    private static void scanCut(java.sql.Statement query,String file,Header header,GtidSet requested,
                                long headOffset,long deadline)throws SQLException{
        long offset=header.offset;
        GtidSet executed=header.executed;
        while(offset<headOffset){
            checkDeadline(deadline);
            int count=0;
            try(var rows=query.executeQuery("SHOW BINLOG EVENTS IN '"+file+"' FROM "+offset+" LIMIT "+PAGE)){
                while(rows.next()){
                    count++;
                    long end=rows.getLong(5);
                    String type=rows.getString(3);
                    if(!file.equals(rows.getString(1))||rows.getLong(2)!=offset||end<=offset||end>headOffset)
                        throw unverified();
                    offset=end;
                    if("Gtid".equals(type)){
                        if(addCutTransaction(rows,requested,executed))return;
                    }else if("Anonymous_Gtid".equals(type)||"Gtid_tagged".equals(type))throw unverified();
                }
            }
            if(count<PAGE)break;
        }
        throw unverified();
    }

    private static boolean addCutTransaction(ResultSet rows,GtidSet requested,GtidSet executed)throws SQLException{
        String info=rows.getString(6);
        var transaction=GTID_EVENT.matcher(info==null?"":info);
        if(!transaction.matches())throw unverified();
        String id=transaction.group(1).toLowerCase(Locale.ROOT);
        if(!Gtids.parse(id).isContainedWithin(requested))throw new IllegalArgumentException("MYSQL_HISTORICAL_GTID_CUT_NOT_PREFIX");
        if(!executed.add(id))throw unverified();
        return requested.isContainedWithin(executed);
    }

    private static void checkDeadline(long deadline){
        if(System.nanoTime()-deadline>=0)throw new IllegalStateException("MYSQL_HISTORICAL_PROOF_TIMEOUT");
    }

    private static IllegalStateException unverified(){return new IllegalStateException("MYSQL_HISTORICAL_GROUP_BOUNDARY_UNVERIFIED");}
}
