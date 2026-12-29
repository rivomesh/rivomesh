package io.github.rivomesh;

import io.github.rivomesh.api.JdbcWorkspaceWriteProvider.*;
import io.github.rivomesh.api.RestrictedJdbcQueryProvider.Endpoint;
import java.lang.reflect.Proxy; import java.lang.reflect.InvocationTargetException;
import java.sql.*;
import java.util.*;
import java.util.concurrent.atomic.AtomicInteger;

public class CommitBoundaryProbe {
    public static void main(String[] args) throws Exception {
        var endpoint = new Endpoint("localhost",Integer.parseInt(args[0]),"postgres","grid_writer",
                System.getenv("RM_GRID_SECRET"),args[1],"verify-full","grid-test");
        var table = new Table("business","grid_test","id",Type.BIGINT,Map.of("note",Type.TEXT),true);
        var opens = new AtomicInteger();
        var commits = new AtomicInteger();
        var provider = new PostgresWorkspaceWriteProvider(target->{
            opens.incrementAndGet();
            var actual = new PostgresRestrictedQueryProvider().open(target);
            return (Connection) Proxy.newProxyInstance(CommitBoundaryProbe.class.getClassLoader(),
                    new Class<?>[]{Connection.class},(proxy,method,values)->{
                        try {
                            Object returned = method.invoke(actual,values);
                            if (method.getName().equals("commit")) {
                                commits.incrementAndGet();
                                actual.close();
                                throw new SQLException("lost acknowledgement","08006");
                            }
                            return returned;
                        } catch (InvocationTargetException failure) { throw failure.getCause(); }
                    });
        });
        var identity=provider.inspect(endpoint,table,false);
        var json=Model.JSON.getNodeFactory();
        var opened=new java.util.concurrent.atomic.AtomicReference<Connection>();
        var disconnected=new PostgresWorkspaceWriteProvider(target->{
            var db=new PostgresRestrictedQueryProvider().open(target);
            opened.set(db);
            return db;
        });
        var before=disconnected.executeBatch(endpoint,table,identity,List.of(
                new Change(Operation.INSERT,json.numberNode(10),Map.of("note",json.textNode("must roll back")),Map.of()),
                new Change(Operation.INSERT,json.numberNode(11),Map.of("note",json.textNode("must roll back")),Map.of())),()->{
            try { opened.get().close(); }
            catch(SQLException e) { throw new java.io.IOException(e); }
            throw new java.io.IOException("disconnected before commit");
        });
        if(before.state()!=State.ROLLED_BACK || opened.get()==null || !opened.get().isClosed())
            throw new AssertionError(before);
        var receipt=provider.executeBatch(endpoint,table,identity,List.of(
                new Change(Operation.INSERT,json.numberNode(8),Map.of("note",json.textNode("once")),Map.of()),
                new Change(Operation.INSERT,json.numberNode(9),Map.of("note",json.textNode("second")),Map.of())),()->{});
        if(receipt.state()!=State.OUTCOME_UNKNOWN || commits.get()!=1 || opens.get()!=1)
            throw new AssertionError(receipt);
    }
}
