package io.github.rivomesh.cdc;

import io.github.rivomesh.MysqlQueryEvidence;
import io.github.rivomesh.api.JdbcTargetSchemaChanges.IndexChange;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.regex.Pattern;

/** Parses the exact decoded query and proves its effect against the old and live source catalogs. */
public final class MysqlSchemaChangeReview {
    private MysqlSchemaChangeReview() {}

    private static final String IDENTIFIER = "[A-Za-z_][A-Za-z0-9_]{0,62}";
    private static final String TOKEN = "(?:`" + IDENTIFIER + "`|" + IDENTIFIER + ")";
    private static final String NAME = "(" + TOKEN + ")";
    private static final String ALTER = "\\A\\s*ALTER\\s+TABLE\\s+" + NAME + "(?:\\s*\\.\\s*" + NAME + ")?\\s+";
    private static final String END = "\\s*;?\\s*\\z";
    private static final Pattern ADD_COLUMN = Pattern.compile(
            ALTER + "ADD\\s+(?:COLUMN\\s+)?" + NAME + "\\s+(INT|BIGINT|JSON|DECIMAL)"
                    + "(?:\\s*\\(\\s*([0-9]{1,2})\\s*,\\s*([0-9]{1,2})\\s*\\))?(?:\\s+(UNSIGNED))?(?:\\s+NULL)?" + END,
            Pattern.CASE_INSENSITIVE);
    private static final Pattern ADD_INDEX = Pattern.compile(
            ALTER + "ADD\\s+(?:(UNIQUE)\\s+)?(?:INDEX|KEY)\\s+" + NAME + "\\s*\\(\\s*("
                    + TOKEN + "(?:\\s*,\\s*" + TOKEN + ")*)\\s*\\)" + END, Pattern.CASE_INSENSITIVE);
    private static final Pattern DROP_INDEX = Pattern.compile(
            ALTER + "DROP\\s+(?:INDEX|KEY)\\s+" + NAME + END, Pattern.CASE_INSENSITIVE);
    private static final Pattern RENAME_INDEX = Pattern.compile(
            ALTER + "RENAME\\s+(?:INDEX|KEY)\\s+" + NAME + "\\s+TO\\s+" + NAME + END,
            Pattern.CASE_INSENSITIVE);
    public static final int MAX_SQL_BYTES = 4096;

    public sealed interface Addition permits ColumnAddition,IndexAddition,IndexRemoval,IndexRename {
        String database();
        String table();
    }

    record ColumnAddition(String database, String table, String column, String mysqlType,
                          int precision, int scale, boolean unsigned) implements Addition {
        String declaration() {
            if(unsigned)return mysqlType+" unsigned";
            return precision == 0 ? mysqlType : mysqlType + "(" + precision + "," + scale + ")";
        }

        TableSchema.Type type() {
            if(unsigned)return TableSchema.Type.UINT64;
            return switch (mysqlType) {
                case "json" -> TableSchema.Type.JSON;
                case "decimal" -> TableSchema.Type.DECIMAL;
                default -> TableSchema.Type.INT64;
            };
        }
    }
    record IndexAddition(String database,String table,IndexChange index) implements Addition {}

    record IndexRemoval(String database,String table,String indexName) implements Addition {}

    record IndexRename(String database,String table,String indexName,String replacement) implements Addition {}

    public record Verified(TableSchema after, String column, String nativeDeclaration, IndexChange index) {}

    public static Verified verify(Addition addition, TableSchema before, TableSchema live) {
        return switch (addition) {
            case ColumnAddition column -> new Verified(approvedLayout(column, before, live),
                    column.column(), column.declaration(), null);
            case IndexAddition index -> new Verified(approvedIndex(index, before, live), null, null, index.index());
            case IndexRemoval removal -> new Verified(approvedRemoval(removal, before, live),
                    null, null, removedIndex(before, removal));
            case IndexRename rename -> {
                var after = approvedRename(rename, before, live);
                var original = reviewedSecondaryIndex(before, rename.indexName());
                yield new Verified(after, null, null, new IndexChange(original.name,
                        List.copyOf(original.columns), original.unique, false, rename.replacement()));
            }
        };
    }

    public static Addition parse(MysqlQueryEvidence evidence, byte[] sql) {
        if (sql.length != evidence.decodedSqlBytes() || !Codec.sha256(sql).equals(evidence.decodedSqlSha256()))
            throw new IllegalStateException("MYSQL_DDL_ORIGINAL_QUERY_MISMATCH");
        String query = new String(sql, StandardCharsets.UTF_8);
        var column=ADD_COLUMN.matcher(query);
        if (column.matches()) {
            String type = column.group(4).toLowerCase(java.util.Locale.ROOT);
            boolean decimal = "decimal".equals(type);
            boolean unsigned = column.group(7) != null;
            if (decimal != (column.group(5) != null) || unsigned && !"bigint".equals(type))
                throw new IllegalStateException("MYSQL_DDL_OPERATION_REQUIRES_PLAN");
            int precision = decimal ? Integer.parseInt(column.group(5)) : 0;
            int scale = decimal ? Integer.parseInt(column.group(6)) : 0;
            if (decimal && (precision < 1 || precision > 65 || scale > 30 || scale > precision))
                throw new IllegalStateException("MYSQL_DDL_OPERATION_REQUIRES_PLAN");
            return new ColumnAddition(database(evidence,column),table(column),identifier(column.group(3)),
                    type, precision, scale, unsigned);
        }
        var index=ADD_INDEX.matcher(query);
        if(index.matches()){
            List<String> columns=java.util.Arrays.stream(index.group(5).split(",")).map(String::strip)
                    .map(MysqlSchemaChangeReview::identifier).toList();
            return new IndexAddition(database(evidence,index),table(index),
                    new IndexChange(identifier(index.group(4)),columns,index.group(3)!=null,false,null));
        }
        var removal=DROP_INDEX.matcher(query);
        if(removal.matches())
            return new IndexRemoval(database(evidence,removal),table(removal),identifier(removal.group(3)));
        var rename=RENAME_INDEX.matcher(query);
        if(rename.matches())
            return new IndexRename(database(evidence,rename),table(rename),identifier(rename.group(3)),identifier(rename.group(4)));
        throw new IllegalStateException("MYSQL_DDL_OPERATION_REQUIRES_PLAN");
    }

    private static String database(MysqlQueryEvidence evidence,java.util.regex.Matcher parsed){
        String database=parsed.group(2)==null?evidence.defaultDatabase():identifier(parsed.group(1));
        if(database==null)throw new IllegalStateException("MYSQL_DDL_OPERATION_REQUIRES_PLAN");
        return database;
    }

    private static String table(java.util.regex.Matcher parsed){
        return identifier(parsed.group(2)==null?parsed.group(1):parsed.group(2));
    }

    private static String identifier(String name) {
        return name.startsWith("`") ? name.substring(1, name.length() - 1) : name;
    }

    static TableSchema approvedLayout(ColumnAddition addition, TableSchema old, TableSchema live) {
        if (old.primaryKey.isEmpty() || live.columns.size() != old.columns.size() + 1)
            throw new IllegalStateException("MYSQL_DDL_LAYOUT_REQUIRES_PLAN");
        TableSchema candidate = Codec.decode(Codec.encode(live), TableSchema.class);
        TableSchema.Column newColumn = candidate.columns.removeLast();
        String nativeType = candidate.properties.remove("mysql.type." + newColumn.name);
        candidate.version = old.version;
        boolean exactDecimal = addition.type() != TableSchema.Type.DECIMAL
                || (addition.declaration().equals(newColumn.sourceType)
                    && addition.precision() == newColumn.precision && addition.scale() == newColumn.scale);
        if (!addition.column().equals(newColumn.name) || !addition.mysqlType().equals(nativeType)
                || newColumn.type != addition.type() || !exactDecimal || !newColumn.nullable
                || newColumn.generationKind != null || newColumn.defaultExpression != null
                || !Codec.encode(old).equals(Codec.encode(candidate))) {
            throw new IllegalStateException("MYSQL_DDL_LAYOUT_REQUIRES_PLAN");
        }
        candidate.columns.add(newColumn);
        candidate.properties.put("mysql.type." + newColumn.name, nativeType);
        candidate.version = Math.addExact(old.version, 1);
        candidate.validate();
        return candidate;
    }

    private static TableSchema approvedIndex(IndexAddition addition,TableSchema old,TableSchema live){
        if(old.primaryKey.isEmpty()||live.indexes.size()!=old.indexes.size()+1)
            throw new IllegalStateException("MYSQL_DDL_LAYOUT_REQUIRES_PLAN");
        TableSchema candidate=Codec.decode(Codec.encode(live),TableSchema.class);
        var change=addition.index();
        TableSchema.Index added=candidate.indexes.stream().filter(index->change.name().equals(index.name)).findFirst()
                .orElseThrow(()->new IllegalStateException("MYSQL_DDL_INDEX_REQUIRES_PLAN"));
        if(added.primary||!"BTREE".equalsIgnoreCase(added.method)||added.unique!=change.sourceUnique()
                ||added.expression!=null||!change.columns().equals(added.columns)
                ||added.prefixLengths.stream().anyMatch(length->length!=0)||added.descending.contains(true))
            throw new IllegalStateException("MYSQL_DDL_INDEX_REQUIRES_PLAN");
        int ordinal=candidate.indexes.indexOf(added);
        candidate.indexes.remove(ordinal);
        candidate.version=old.version;
        if(!Codec.encode(old).equals(Codec.encode(candidate)))throw new IllegalStateException("MYSQL_DDL_LAYOUT_REQUIRES_PLAN");
        candidate.indexes.add(ordinal,added);
        candidate.version=Math.addExact(old.version,1);
        candidate.validate();
        return candidate;
    }

    private static TableSchema.Index reviewedSecondaryIndex(TableSchema before,String name){
        TableSchema.Index index=before.indexes.stream().filter(i->name.equals(i.name)).findFirst()
                .orElseThrow(()->new IllegalStateException("MYSQL_DDL_INDEX_REQUIRES_PLAN"));
        if(before.primaryKey.isEmpty()||index.primary||!"BTREE".equalsIgnoreCase(index.method)
                ||index.expression!=null||index.prefixLengths.stream().anyMatch(length->length!=0)||index.descending.contains(true))
            throw new IllegalStateException("MYSQL_DDL_INDEX_REQUIRES_PLAN");
        return index;
    }

    private static IndexChange removedIndex(TableSchema before,IndexRemoval removal){
        TableSchema.Index index=reviewedSecondaryIndex(before,removal.indexName());
        return new IndexChange(index.name,List.copyOf(index.columns),index.unique,true,null);
    }

    private static TableSchema approvedRename(IndexRename rename,TableSchema before,TableSchema live){
        reviewedSecondaryIndex(before,rename.indexName());
        if(before.indexes.stream().anyMatch(index->index.name.equalsIgnoreCase(rename.replacement())))
            throw new IllegalStateException("MYSQL_DDL_INDEX_REQUIRES_PLAN");
        TableSchema expected=Codec.decode(Codec.encode(before),TableSchema.class);
        expected.indexes.stream().filter(index->index.name.equals(rename.indexName())).findFirst().orElseThrow()
                .name=rename.replacement();
        // Compare the remaining definition by name because the source catalog sorts entries by index name.
        Map<String,TableSchema.Index> definitions=new TreeMap<>();
        for(var index:expected.indexes)definitions.put(index.name,index);
        if(live.indexes.size()!=definitions.size())
            throw new IllegalStateException("MYSQL_DDL_LAYOUT_REQUIRES_PLAN");
        expected.indexes=live.indexes.stream().map(index->definitions.get(index.name)).toList();
        TableSchema candidate=Codec.decode(Codec.encode(live),TableSchema.class);
        candidate.version=before.version;
        if(!Codec.encode(expected).equals(Codec.encode(candidate)))
            throw new IllegalStateException("MYSQL_DDL_LAYOUT_REQUIRES_PLAN");
        candidate.version=Math.addExact(before.version,1);
        candidate.validate();
        return candidate;
    }

    private static TableSchema approvedRemoval(IndexRemoval removal,TableSchema before,TableSchema live){
        removedIndex(before,removal);
        TableSchema expected=Codec.decode(Codec.encode(before),TableSchema.class);
        expected.indexes.removeIf(index->removal.indexName().equals(index.name));
        TableSchema candidate=Codec.decode(Codec.encode(live),TableSchema.class);
        candidate.version=before.version;
        if(!Codec.encode(expected).equals(Codec.encode(candidate)))
            throw new IllegalStateException("MYSQL_DDL_LAYOUT_REQUIRES_PLAN");
        candidate.version=Math.addExact(before.version,1);
        candidate.validate();
        return candidate;
    }
}
