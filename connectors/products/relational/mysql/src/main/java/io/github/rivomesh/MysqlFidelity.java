package io.github.rivomesh;

import io.github.rivomesh.api.ConversionPlan;
import io.github.rivomesh.api.FidelityProvider;
import io.github.rivomesh.api.JdbcTargetPairing.PhysicalTable;
import io.github.rivomesh.api.TargetPreflightAdvisor;
import io.github.rivomesh.cdc.Codec;
import io.github.rivomesh.cdc.MysqlNativeTargetPairing;
import io.github.rivomesh.cdc.TableSchema;

import java.sql.Connection;
import java.sql.SQLException;
import java.util.*;

/** Evidence for the ordinary MySQL 8.4 InnoDB writer. The open reader owns the source selection. */
public final class MysqlFidelity implements FidelityProvider {
    private static final String RULES = "mysql-innodb-scalar-v1";
    private final Map<Scope,Description> observations = new HashMap<>();
    private final Map<String,Claim> results = new HashMap<>();

    private MysqlFidelity() {}

    @Override public Optional<Description> describe(Scope scope) {
        return Optional.ofNullable(observations.get(scope));
    }

    @Override public Optional<Claim> compare(Check check, Description from, Description to) {
        if (!"TRANSACTION_LOG".equals(check.route()) || !observations.containsKey(from.scope())
                || !observations.containsKey(to.scope())) return Optional.empty();
        boolean supported = switch (check.stage()) {
            case "RESOURCE" -> Set.of("STRUCTURE","IDENTITY","ORDER","TRANSACTION","DELIVERY","LIFECYCLE","QUERY")
                    .contains(check.dimension());
            case "JOURNAL","CONVERT","BIND","READBACK","SNAPSHOT","DECODE","HANDOFF" ->
                    Set.of("TYPE","VALUE","PRECISION","ENCODING","TIME").contains(check.dimension());
            default -> false;
        };
        return supported ? Optional.ofNullable(results.get(check.fieldPath())) : Optional.empty();
    }

    public static Optional<Binding> bind(MysqlNativeTargetPairing codec, TargetPreflightAdvisor.Task task,
                                         TargetPreflightAdvisor.Target target, List<ConversionPlan> plans) {
        if (!codec.sourceProduct().equals(task.sourceProduct()) || !codec.targetProducts().contains(target.product())
                || !(task.openedSource() instanceof MysqlCdcSource reader)) return Optional.empty();
        var endpoint = reader.inspectionEndpoint();
        var tables = new HashMap<String,TableSchema>();
        for (var table : reader.inspectionTables()) tables.put(table.id,table);
        var evidence = new MysqlFidelity();
        try (var src = endpoint.connect(); var dst = target.open(Map.of())) {
            var origin = identity(src,task.connectionRevision());
            var destination = identity(dst,task.connectionRevision());
            if (!endpoint.isKnownNonGroupWriter() || !origin.stableResourceId().equalsIgnoreCase(endpoint.identity())
                    || origin.stableResourceId().equals(destination.stableResourceId()))
                throw new IllegalStateException("MYSQL_FIDELITY_ENDPOINT");
            var sources = new ArrayList<Descriptor>();
            var targets = new ArrayList<Descriptor>();
            for (var plan : plans) {
                var table = tables.get(plan.source().tableId());
                if (table == null || !plan.source().sha256().equals(Codec.sha256(Codec.encode(table)))) return Optional.empty();
                var out = plan.destination();
                String reason = null;
                String object = "UNKNOWN";
                Definition definition = null;
                try {
                    requireTriggerVisibility(src,table.database,table.name);
                    requireTriggerVisibility(dst,out.namespace(),out.table());
                    object = sourceIdentity(src,table);
                    definition = inspect(src,table.database,table.name,table);
                    if (plan.partition() != null || !plan.uniquePolicy().equals("PRESERVE")
                            || table.keyless() || plan.columns().size()!=table.columns.size())
                        throw new UnsupportedOperationException();
                    if (present(dst,out.namespace(),out.table())) definition.verify(dst,out.namespace(),out.table(),table);
                } catch (SQLException e) {
                    reason = switch (e.getErrorCode()) {
                        case 1044, 1142, 1227 -> "MYSQL_CATALOG_PERMISSION_REQUIRED";
                        default -> "MYSQL_CATALOG_UNAVAILABLE";
                    };
                } catch (UnsupportedOperationException e) {
                    reason = "MYSQL_DEFINITION_UNSUPPORTED";
                } catch (IllegalArgumentException e) {
                    reason = "MYSQL_CATALOG_UNPARSEABLE";
                } catch (IllegalStateException e) {
                    reason = "MYSQL_DEFINITION_MISMATCH";
                }
                var claim = result(reason);
                evidence.results.put(table.id,claim);
                for (int i=0;i<table.columns.size();i++) {
                    var field = table.columns.get(i);
                    var nativeType = codec.nativeType(codec.fidelityProfile(),table,field);
                    var mapping = plan.columns().get(i);
                    boolean exact = nativeType != null && nativeType.declaration().equals(mapping.type())
                            && field.name.equals(mapping.destination()) && field.nullable == mapping.nullable();
                    evidence.results.put(table.id+"/"+field.name,exact ? claim : result("MYSQL_TYPE_UNSUPPORTED"));
                }
                sources.add(resource(table.database,table.name,plan.source().sha256(),object,table,definition));
                targets.add(resource(out.namespace(),out.table(),plan.digest(),"EXPECTED",table,definition));
            }
            evidence.record(origin,sources);
            evidence.record(destination,targets);
            return Optional.of(new Binding(origin,destination,evidence,evidence,evidence,RULES));
        } catch (SQLException e) {
            throw new IllegalStateException("MYSQL_CATALOG_UNAVAILABLE",e);
        } catch (Exception e) {
            throw new IllegalStateException("MYSQL_FIDELITY_INSPECTION_FAILED",e);
        }
    }

    private static Claim result(String reason) {
        if (reason == null) return new Claim(Grade.EXACT,"MYSQL_NATIVE_MATCH","",List.of());
        var grade = reason.startsWith("MYSQL_CATALOG_") ? Grade.UNKNOWN : Grade.UNSUPPORTED;
        return new Claim(grade,reason,"CHECK_NATIVE_DEFINITION",List.of());
    }

    private static Scope identity(Connection db, String revision) throws SQLException {
        try (var st=db.createStatement(); var rs=st.executeQuery(
                "SELECT @@server_uuid,@@version,@@version_comment,@@global.read_only,@@global.super_read_only,"
                +"(SELECT COUNT(*) FROM performance_schema.replication_group_members WHERE MEMBER_STATE='ONLINE')")) {
            if (!rs.next() || !rs.getString(2).startsWith("8.4.") || !rs.getString(3).contains("MySQL")
                    || rs.getBoolean(4) || rs.getBoolean(5) || rs.getInt(6)!=0)
                throw new IllegalStateException("MYSQL_FIDELITY_TOPOLOGY");
            return new Scope("MYSQL",rs.getString(2),"InnoDB","SINGLE",rs.getString(1),revision);
        }
    }

    // An empty TRIGGERS catalog is meaningful only when the account can see the triggers.
    private static void requireTriggerVisibility(Connection db,String schema,String table) throws SQLException {
        try (var q=db.prepareStatement("""
                SELECT 1 FROM (
                  SELECT GRANTEE FROM information_schema.USER_PRIVILEGES WHERE PRIVILEGE_TYPE='TRIGGER'
                  UNION ALL SELECT GRANTEE FROM information_schema.SCHEMA_PRIVILEGES
                    WHERE PRIVILEGE_TYPE='TRIGGER' AND BINARY TABLE_SCHEMA=?
                  UNION ALL SELECT GRANTEE FROM information_schema.TABLE_PRIVILEGES
                    WHERE PRIVILEGE_TYPE='TRIGGER' AND BINARY TABLE_SCHEMA=? AND BINARY TABLE_NAME=?
                ) grants_scope
                WHERE BINARY GRANTEE=CONCAT(QUOTE(SUBSTRING_INDEX(CURRENT_USER(),'@',1)),'@',
                                            QUOTE(SUBSTRING_INDEX(CURRENT_USER(),'@',-1))) LIMIT 1
                """)) {
            q.setString(1,schema);
            q.setString(2,schema);
            q.setString(3,table);
            try (var rs=q.executeQuery()) {
                if (!rs.next()) throw new java.sql.SQLInvalidAuthorizationSpecException("MYSQL_CATALOG_PERMISSION_REQUIRED","42000",1142);
            }
        }
    }

    private static String sourceIdentity(Connection db, TableSchema table) throws SQLException {
        try (var q=db.prepareStatement("SELECT TABLE_ID FROM information_schema.INNODB_TABLES WHERE BINARY NAME=?")) {
            q.setString(1,table.database+"/"+table.name);
            try (var rs=q.executeQuery()) {
                if (!rs.next()) throw new UnsupportedOperationException();
                return rs.getString(1);
            }
        }
    }

    private static boolean present(Connection db, String namespace, String name) throws SQLException {
        // An empty information_schema result can also indicate a privilege failure.
        try (var st=db.createStatement(); var ignored=st.executeQuery("SELECT * FROM "
                +MysqlTableRows.quote(namespace)+"."+MysqlTableRows.quote(name)+" LIMIT 0")) {
            return true;
        } catch (SQLException e) {
            if (e.getErrorCode()==1146 || e.getErrorCode()==1049) return false;
            throw e;
        }
    }

    public static void prepareSession(Connection db, Description verified) throws SQLException {
        try (var st=db.createStatement(); var rs=st.executeQuery("SELECT @@server_uuid,@@version")) {
            if (!rs.next() || !verified.scope().stableResourceId().equals(rs.getString(1))
                    || !verified.scope().version().equals(rs.getString(2))) throw new IllegalStateException("FIDELITY_PLAN_CHANGED");
        }
        // Explicit zero keys must never ask the server for the next generated id.
        try (var st=db.createStatement()) {
            st.execute("SET SESSION sql_mode=CONCAT_WS(',',NULLIF(@@SESSION.sql_mode,''),'NO_AUTO_VALUE_ON_ZERO')");
        }
    }

    public static PhysicalTable physicalTable(Description verified, ConversionPlan plan) {
        if (verified == null) throw new IllegalStateException("FIDELITY_INSPECTION_REQUIRED");
        String digest = plan.digest();
        for (var node : verified.root().children()) {
            if (node.nativeDefinition().equals(digest)) {
                var attrs = node.parameters();
                var modifiers = new TreeMap<String,String>();
                for (var child : node.children()) modifiers.put(child.name(),suffix(child.parameters()));
                return new Definition(attrs.get("collation"),node.children(),modifiers);
            }
        }
        throw new IllegalStateException("FIDELITY_PLAN_CHANGED");
    }

    private record Definition(String tableCollation, List<Descriptor> columns, Map<String,String> modifiers)
            implements PhysicalTable {
        Definition {
            if (tableCollation == null || !tableCollation.matches("utf8mb4_[a-z0-9_]+"))
                throw new UnsupportedOperationException();
            columns = List.copyOf(columns);
            modifiers = Map.copyOf(modifiers);
        }

        @Override public boolean identity(String name) {
            return columns.stream().anyMatch(c -> c.name().equals(name) && c.parameters().containsKey("identity"));
        }

        @Override public String columnSuffix(String name) { return modifiers.getOrDefault(name,""); }

        @Override public void verify(Connection db,String schema,String name,TableSchema source) throws Exception {
            if (!equals(inspect(db,schema,name,source))) throw new IllegalStateException("MYSQL_DEFINITION_MISMATCH");
        }
    }

    private static String suffix(Map<String,String> attributes) {
        if (attributes.containsKey("identity")) return " AUTO_INCREMENT";
        var value = attributes.get("default");
        if (value == null) return "";
        // SQL literals are limited to a mode-independent subset, never expressions or driver SQL.
        if (value.indexOf((char)92)>=0 || value.chars().anyMatch(Character::isISOControl))
            throw new UnsupportedOperationException();
        return " DEFAULT '" + value.replace("'", "''") + "'";
    }

    private static Definition inspect(Connection db, String namespace, String name, TableSchema expected) throws Exception {
        String collation;
        try (var q=db.prepareStatement("""
                SELECT t.ENGINE,t.TABLE_COLLATION,t.CREATE_OPTIONS,t.TABLE_COMMENT,
                  (SELECT COUNT(*) FROM information_schema.COLUMNS c WHERE c.TABLE_SCHEMA=t.TABLE_SCHEMA
                     AND c.TABLE_NAME=t.TABLE_NAME AND (c.EXTRA NOT IN ('','auto_increment') OR c.COLUMN_COMMENT<>'')),
                  (SELECT COUNT(*) FROM information_schema.TABLE_CONSTRAINTS k WHERE k.TABLE_SCHEMA=t.TABLE_SCHEMA
                     AND k.TABLE_NAME=t.TABLE_NAME AND k.CONSTRAINT_TYPE NOT IN ('PRIMARY KEY','UNIQUE')),
                  (SELECT COUNT(*) FROM information_schema.TRIGGERS g WHERE g.EVENT_OBJECT_SCHEMA=t.TABLE_SCHEMA
                     AND g.EVENT_OBJECT_TABLE=t.TABLE_NAME),
                  (SELECT COUNT(*) FROM information_schema.STATISTICS s WHERE s.TABLE_SCHEMA=t.TABLE_SCHEMA
                     AND s.TABLE_NAME=t.TABLE_NAME AND (s.IS_VISIBLE<>'YES' OR s.INDEX_COMMENT<>'' OR
                     s.INDEX_TYPE<>'BTREE' OR s.SUB_PART IS NOT NULL OR s.COLLATION<>'A' OR s.EXPRESSION IS NOT NULL))
                FROM information_schema.TABLES t WHERE BINARY t.TABLE_SCHEMA=? AND BINARY t.TABLE_NAME=?
                """)) {
            q.setString(1,namespace);
            q.setString(2,name);
            try (var rs=q.executeQuery()) {
                if (!rs.next()) throw new IllegalStateException("MYSQL_CATALOG_MISSING");
                collation = rs.getString(2);
                if (!"InnoDB".equals(rs.getString(1))
                        || !rs.getString(3).isEmpty() || !rs.getString(4).isEmpty()
                        || rs.getInt(5)+rs.getInt(6)+rs.getInt(7)+rs.getInt(8)!=0)
                    throw new UnsupportedOperationException("MYSQL_DEFINITION_UNSUPPORTED");
            }
        }
        var actual = MysqlTableRows.describe(db,namespace,name,expected.properties.get("mysql.sqlMode"));
        if (!actual.primaryKey.equals(expected.primaryKey) || !Codec.encode(actual.columns).equals(Codec.encode(expected.columns))
                || !Codec.encode(actual.indexes).equals(Codec.encode(expected.indexes)))
            throw new IllegalStateException("MYSQL_DEFINITION_MISMATCH");
        var columns = new ArrayList<Descriptor>();
        var modifiers = new TreeMap<String,String>();
        try (var q = db.prepareStatement("""
                SELECT COLUMN_NAME,DATA_TYPE,COLUMN_DEFAULT,EXTRA FROM information_schema.COLUMNS
                WHERE BINARY TABLE_SCHEMA=? AND BINARY TABLE_NAME=? ORDER BY ORDINAL_POSITION
                """)) {
            q.setString(1,namespace);
            q.setString(2,name);
            try (var rows=q.executeQuery()) {
                for (var column : expected.columns) {
                    if (!rows.next() || !column.name.equals(rows.getString(1))) throw new IllegalStateException();
                    String type=rows.getString(2), value=rows.getString(3), extra=rows.getString(4);
                    Map<String,String> attrs;
                    if ("auto_increment".equals(extra) && value==null && expected.primaryKey.equals(List.of(column.name)))
                        attrs=Map.of("identity","AUTO_INCREMENT");
                    else if (!extra.isEmpty()) throw new UnsupportedOperationException();
                    else if (value==null) continue;
                    else if (Set.of("tinyint","smallint","mediumint","int","bigint","decimal","varchar","enum","set","datetime").contains(type))
                        attrs=Map.of("default",value);
                    else throw new UnsupportedOperationException();
                    columns.add(new Descriptor("COLUMN",column.name,type,"MODIFIER",attrs,List.of(),"MYSQL"));
                    modifiers.put(column.name,suffix(attrs));
                }
                if (rows.next()) throw new IllegalStateException();
            }
        }
        return new Definition(collation,columns,modifiers);
    }

    private static Descriptor resource(String namespace,String name,String digest,String identity,TableSchema table,
                                       Definition definition) {
        return new Descriptor("TABLE",name,digest,"ROW",Map.of("namespace",namespace,"identity",identity,
                "collation",definition==null?"UNKNOWN":definition.tableCollation(),
                "indexCount",Integer.toString(table.indexes.size())),definition==null?List.of():definition.columns(),"MYSQL");
    }

    private void record(Scope scope,List<Descriptor> resources) {
        observations.put(scope,new Description(1,scope,new Descriptor("CATALOG","",RULES,"SQL",
                Map.of(),resources,"MYSQL")));
    }
}
