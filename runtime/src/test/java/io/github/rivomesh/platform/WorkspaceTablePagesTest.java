package io.github.rivomesh.platform;

import io.github.rivomesh.Model;
import java.time.*;
import java.util.*;
import org.junit.jupiter.api.Test;
import static org.junit.jupiter.api.Assertions.*;

class WorkspaceTablePagesTest {
    private WorkspaceTablePages.Owner owner(String tenant,String revision) {
        return new WorkspaceTablePages.Owner("session","auth",tenant,"actor","conn",revision,"profile","db","public","orders");
    }

    @Test void pagesDoNotCrossScopesOrChangeOrdering() {
        var pages = new WorkspaceTablePages(Clock.systemUTC());
        var rows = java.util.stream.IntStream.range(0,103).mapToObj(i->List.of(""+i)).toList();
        var result = new ConnectionQuery.Result(UUID.randomUUID(),"v1","node",Instant.now(),
                List.of(new ConnectionQuery.OutputColumn("id",false)),rows,true,null,true,false);
        var scope = owner("north","v1");
        var first = pages.first(scope,result);
        assertEquals(50,first.result().rows().size());
        assertEquals("100",pages.read(scope,first.token(),100).result().rows().getFirst().getFirst());
        assertTrue(first.result().moreRows());
        assertFalse(first.result().clipped());
        assertEquals(first,pages.read(scope,first.token(),0));
        assertThrows(TaskService.Conflict.class,()->pages.read(owner("south","v1"),first.token(),50));
        assertThrows(TaskService.Conflict.class,()->pages.read(owner("north","v2"),first.token(),50));
        assertThrows(ConnectionQuery.Failure.class,()->pages.read(scope,first.token(),1));
    }

    @Test void readingDoesNotExtendExpiry() {
        var now=new java.util.concurrent.atomic.AtomicLong();
        var clock=new Clock() {
            public ZoneId getZone() { return ZoneOffset.UTC; }
            public Clock withZone(ZoneId zone) { return Clock.fixed(instant(),zone); }
            public Instant instant() { return Instant.ofEpochMilli(now.get()); }
        };
        var pages=new WorkspaceTablePages(clock);
        var scope=owner("north","v1");
        var result=new ConnectionQuery.Result(UUID.randomUUID(),"v1","node",clock.instant(),
                List.of(new ConnectionQuery.OutputColumn("id",false)),
                Collections.nCopies(51,List.of("id")),true,null,false,true);
        var token=pages.first(scope,result).token();
        now.set(119999);
        assertTrue(pages.read(scope,token,50).result().clipped());
        now.incrementAndGet();
        assertThrows(TaskService.Conflict.class,()->pages.read(scope,token,50));
    }

    @Test void projectionUsesOnlyReadableNames() {
        var request = Model.JSON.createObjectNode().put("expectedRevision","v1").put("queryId","id")
                .put("schema","public").put("table","orders");
        var relation = new ConnectionQueryProfiles.Relation("TABLE",null,List.of(
                new ConnectionQueryProfiles.ColumnDetail("id","int",false,null,true),
                new ConnectionQueryProfiles.ColumnDetail("hidden","int",false,null,false)),Map.of());
        assertEquals("SELECT id FROM public.orders",ConnectionQueryApi.projection(request,relation).path("sql").asText());
        request.put("sql","SELECT * FROM public.orders");
        assertThrows(ConnectionQuery.Failure.class,()->ConnectionQueryApi.projection(request,relation));
    }
}
