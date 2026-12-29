package io.github.rivomesh;

import io.github.rivomesh.cdc.Change;
import io.github.rivomesh.cdc.TableSchema;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import org.junit.jupiter.api.Test;
import static org.junit.jupiter.api.Assertions.*;

class TiOpenProtocolTest {
    private static byte[] frame(boolean key,String... json){
        var buf=ByteBuffer.allocate(2048);
        if(key)buf.putLong(1);
        for(String item:json){
            var data=item.getBytes(StandardCharsets.UTF_8);
            buf.putLong(data.length).put(data);
        }
        return Arrays.copyOf(buf.array(),buf.position());
    }

    private static final String ROW="""
        {"t":1,"ts":471336067233480706,"scm":"fixture","tbl":"orders"}
        """;
    private static final String INSERT="""
        {"u":{"id":{"t":8,"v":9007199254740993}}}
        """;
    private static TableSchema table(){
        var t=new TableSchema();
        t.database="fixture";
        t.name="orders";
        var column=new TableSchema.Column();
        column.name="id";
        t.columns.add(column);
        t.properties.put("mysql.type.id","bigint");
        return t;
    }
    @Test void batchRetainsFullPrecisionAndWatermark()throws Exception{
        var events=TiOpenProtocol.decode(table(),frame(true,ROW,"{\"t\":3,\"ts\":471336067233480707}"),
                frame(false,INSERT,""));
        assertEquals(2,events.size());
        assertEquals(471336067233480706L,events.getFirst().position());
        assertEquals(Change.Operation.INSERT,events.getFirst().image().operation);
        assertEquals("9007199254740993",events.getFirst().image().after.getFirst().value);
        assertNull(events.getLast().image());
    }
    @Test void rejectsWrongSourceSchemaBoundaryAndPartialBatch(){
        for(String invalid:new String[]{ROW.replace("orders","other"),ROW.replace("fixture","other"),
                "{\"t\":2,\"ts\":23}","{\"t\":1,\"ts\":0}"}){
            assertThrows(IllegalArgumentException.class,()->TiOpenProtocol.decode(table(),frame(true,invalid),frame(false,INSERT)));
        }
        for(byte[] invalid:new byte[][]{frame(false,"{\"d\":{}}"),frame(false,INSERT,INSERT),
                frame(false,INSERT.replace("\"t\":8","\"t\":3")),ByteBuffer.allocate(8).putLong(Long.MAX_VALUE).array()}){
            assertThrows(IllegalArgumentException.class,()->TiOpenProtocol.decode(table(),frame(true,ROW),invalid));
        }
    }
}
