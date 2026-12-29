package io.github.rivomesh.cdc;

import io.github.rivomesh.api.SourcePosition;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.*;

/** Bounded libobcdc EVENT stream for a single tenant and table, full UTF-8 columns only. */
public final class OceanBaseCdcReader {
    private static List<Cell> image(Iterator<String> tokens,TableSchema table) throws Exception {
        int count=Integer.parseInt(tokens.next());
        if(count==0) return null;
        if(count!=table.columns.size()) throw new IllegalArgumentException("OB_WIDTH");
        var result=new ArrayList<Cell>();
        for(var column:table.columns){
            String token=tokens.next();
            if(token.equals("NULL")){
                if(!column.nullable)throw new IllegalArgumentException("OB_NULL");
                result.add(Cell.value(null));
                continue;
            }
            String value=token.equals("EMPTY")?"":StandardCharsets.UTF_8.newDecoder()
                    .decode(ByteBuffer.wrap(HexFormat.of().parseHex(token))).toString();
            if(column.type==TableSchema.Type.INT64 && !value.matches("-?[0-9]+"))
                throw new IllegalArgumentException("OB_INTEGER");
            if(column.type==TableSchema.Type.DECIMAL){
                if(!value.matches("-?[0-9]{1,10}([.][0-9]{1,2})?"))throw new IllegalArgumentException("OB_DECIMAL");
                var number=new java.math.BigDecimal(value).setScale(column.scale,java.math.RoundingMode.UNNECESSARY);
                if(number.precision()>column.precision)throw new IllegalArgumentException("OB_PRECISION");
                value=number.toPlainString();
            }
            result.add(Cell.value(value));
        }
        return result;
    }

    public static void read(String cluster,long tenant,String generation,TableSchema table,SourcePosition saved,
                            long oldestMicros,Iterable<String> events,SourceAdapter.Receiver receiver) throws Exception {
        read(cluster,tenant,generation,table,saved,oldestMicros,events,receiver,table.database,10000);
    }

    public static void read(String cluster,long tenant,String generation,TableSchema table,SourcePosition saved,
                            long oldestMicros,Iterable<String> events,SourceAdapter.Receiver receiver,
                            String database,int maxRows) throws Exception {
        if(tenant<=0 || oldestMicros<0) throw new IllegalArgumentException("OB_RANGE");
        var out=new LogDelivery("OCEANBASE",cluster,Long.toString(tenant),generation,table,receiver);
        out.resume(saved==null?out.position(Long.toString(oldestMicros),"0"):saved);
        long baseline=Long.parseLong(out.checkpoint().getPayload().get("commit"));
        if(oldestMicros>Long.parseLong(out.checkpoint().getPayload().get("restart")))
            throw new IllegalStateException("OB_ARCHIVE_GAP");
        boolean anchored=saved==null,open=false;
        long last=0;
        var rows=new ArrayList<LogDelivery.Row>();
        for(String line:events) {
            var tokens=Arrays.asList(line.strip().split(" +")).iterator();
            if(!tokens.next().equals("EVENT")) throw new IllegalArgumentException("OB_FRAME");
            int type=Integer.parseInt(tokens.next());
            if(Long.parseLong(tokens.next())!=tenant) throw new IllegalArgumentException("OB_TENANT");
            long scn=Long.parseLong(tokens.next());
            if(type==6) {
                if(open || scn<=last || scn<1000) throw new IllegalStateException("OB_ORDER");
                last=scn;
                open=true;
            } else if(!open || scn!=last) throw new IllegalStateException("OB_BOUNDARY");
            else if(type==7) {
                if(tokens.hasNext() || rows.isEmpty()) throw new IllegalStateException("OB_COMMIT");
                if(scn==baseline) anchored=true;
                if(scn>baseline) {
                    if(!anchored) throw new IllegalStateException("OB_MISSING_OVERLAP");
                    out.publish(Long.toString(scn/1000-1),Long.toString(scn),rows);
                }
                rows.clear();
                open=false;
            } else {
                var op=switch(type) {
                    case 0 -> Change.Operation.INSERT;
                    case 1 -> Change.Operation.UPDATE;
                    case 2 -> Change.Operation.DELETE;
                    default -> throw new IllegalArgumentException("OB_UNSUPPORTED");
                };
                if(!tokens.next().equals(database) || !tokens.next().equals(table.name) || rows.size()>=Math.min(10000,maxRows))
                    throw new IllegalArgumentException("OB_TABLE_OR_LIMIT");
                var before=image(tokens,table);
                var after=image(tokens,table);
                if((before==null)!=(op==Change.Operation.INSERT) || (after==null)!=(op==Change.Operation.DELETE))
                    throw new IllegalArgumentException("OB_INCOMPLETE_IMAGE");
                rows.add(new LogDelivery.Row(op,before,after));
            }
            if(tokens.hasNext()) throw new IllegalArgumentException("OB_TRAILING");
        }
        if(open || !anchored) throw new IllegalStateException("OB_SHORT_RANGE");
    }
}
