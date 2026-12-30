import io.github.rivomesh.api.WorkspaceExtension;
import io.github.rivomesh.api.WorkspaceExtension.*;
import java.sql.Connection;
import java.util.List;
import java.sql.DriverManager;
import java.sql.Types;
import java.util.ServiceLoader;

class ResultOriginProbe {
    private static int apply(Connection connection, Origin origin, Statement plan) throws Exception {
        try (var sql = connection.prepareStatement(plan.template())) {
            int i=0;
            for (var field : plan.parameters())
                sql.setObject(++i,field.value(),origin.columns().get(field.ordinal()).jdbcType());
            return sql.executeUpdate();
        }
    }

    public static void main(String[] args) throws Exception {
        var provider = (WorkspaceExtension.Lineage) ServiceLoader.load(WorkspaceExtension.class).stream()
                .map(ServiceLoader.Provider::get).filter(p -> p instanceof WorkspaceExtension.Lineage
                        && p.descriptor().product().equals("POSTGRESQL")).findFirst().orElseThrow();
        try (var connection = DriverManager.getConnection("jdbc:postgresql://127.0.0.1:" + Integer.parseInt(args[0])
                + "/postgres", "admin", System.getenv("PGTEST_PASSWORD"));
             var statement = connection.createStatement()) {
            connection.setAutoCommit(false);
            statement.execute("CREATE SCHEMA origin_probe");
            statement.execute("CREATE TABLE origin_probe.items (id bigint PRIMARY KEY, note text)");
            statement.execute("CREATE TABLE origin_probe.unkeyed (id bigint, note text)");
            for (String query : new String[]{"SELECT * FROM origin_probe.items LIMIT 0",
                    "SELECT note, id FROM \"origin_probe\".\"items\";"}) {
                try (var rows = statement.executeQuery(query)) {
                    var origin = provider.inspect(connection, rows.getMetaData(), query);
                    if (origin.denial()!=null || rows.next() || origin.columns().size()!=2
                            || origin.columns().stream().noneMatch(c -> c.key() && !c.writable() && c.name().equals("id")))
                        throw new AssertionError(origin);
                }
            }
            for (String query : new String[]{"SELECT * FROM origin_probe.unkeyed",
                    "SELECT note FROM origin_probe.items", "SELECT id AS other FROM origin_probe.items",
                    "SELECT count(*) FROM origin_probe.items",
                    "SELECT a.* FROM origin_probe.items a JOIN origin_probe.items b ON a.id=b.id"}) {
                try (var rows = statement.executeQuery(query)) {
                    if (provider.inspect(connection,rows.getMetaData(),query).denial()==null) throw new AssertionError(query);
                }
            }
            for (String definition : List.of(
                    "id bigint, note bigint, PRIMARY KEY(id,note)",
                    "id bigint UNIQUE NOT NULL, note text",
                    "id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY, note text",
                    "id bigint PRIMARY KEY, note bigint GENERATED ALWAYS AS (id+1) STORED",
                    "id bigint PRIMARY KEY, note bytea")) {
                statement.execute("CREATE TABLE origin_probe.guarded ("+definition+")");
                String query="SELECT * FROM origin_probe.guarded";
                try (var rows=statement.executeQuery(query)) {
                    if (provider.inspect(connection,rows.getMetaData(),query).denial()==null)
                        throw new AssertionError(definition);
                }
                statement.execute("DROP TABLE origin_probe.guarded");
            }
            statement.execute("CREATE TABLE origin_probe.scalars (id bigint PRIMARY KEY, amount numeric(35,15), created timestamptz)");
            String scalars = "SELECT * FROM origin_probe.scalars";
            try (var rows = statement.executeQuery(scalars)) {
                var origin = provider.inspect(connection, rows.getMetaData(), scalars);
                if (origin.denial() != null || origin.columns().size() != 3) throw new AssertionError(origin);
                var amount = origin.columns().get(1);
                var created = origin.columns().get(2);
                if (!amount.writable() || amount.jdbcType() != Types.NUMERIC
                        || !created.writable() || created.jdbcType() != Types.TIMESTAMP_WITH_TIMEZONE)
                    throw new AssertionError(origin);
            }
            var planner = (Planner) ServiceLoader.load(WorkspaceExtension.class).stream()
                    .map(ServiceLoader.Provider::get).filter(p -> p instanceof Planner
                            && p.descriptor().product().equals("POSTGRESQL")).findFirst().orElseThrow();
            String select = "SELECT * FROM origin_probe.items";
            Origin origin;
            try (var rows=statement.executeQuery(select)) {
                origin=provider.inspect(connection,rows.getMetaData(),select);
            }
            var key = new Value(0,"9223372036854775807");
            var before = List.of(key,new Value(1,null));
            var after = new Value(1,"value ' ? ");
            var insert = planner.compile(origin,new Change(Action.INSERT,List.of(),before));
            var update = planner.compile(origin,new Change(Action.UPDATE,before,List.of(after)));
            var delete = planner.compile(origin,new Change(Action.DELETE,List.of(key,after),List.of()));
            try (var rows=statement.executeQuery(select)) {
                if (rows.next() || update.template().contains(after.value())) throw new AssertionError();
            }
            try {
                planner.compile(origin,new Change(Action.UPDATE,before,List.of(key)));
                throw new AssertionError("key edit");
            } catch (IllegalArgumentException expected) {}
            if (apply(connection,origin,insert)!=1 || apply(connection,origin,update)!=1
                    || apply(connection,origin,update)!=0 || apply(connection,origin,delete)!=1)
                throw new AssertionError("unexpected affected rows");
            connection.rollback();
            System.out.println("PostgreSQL lineage probe passed");
        }
    }
}
