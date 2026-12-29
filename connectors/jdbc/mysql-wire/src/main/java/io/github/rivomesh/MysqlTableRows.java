package io.github.rivomesh;

import io.github.rivomesh.cdc.Cell;
import io.github.rivomesh.cdc.TableSchema;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.util.LinkedHashMap;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.HashSet;
import java.util.Arrays;
import java.util.stream.Collectors;

final class MysqlTableRows {
    private MysqlTableRows() {}

    static String quote(String identifier) {
        return "`" + identifier.replace("`", "``") + "`";
    }

    static TableSchema describe(Connection c,String database,String name,String sqlMode)throws Exception{
        TableSchema table=new TableSchema();table.id=TableSchema.identity(database,"",name);table.database=database;table.name=name;table.sourceEngine="InnoDB";table.properties.put("mysql.sqlMode",sqlMode);
        try(PreparedStatement p=c.prepareStatement("SELECT COLUMN_NAME,DATA_TYPE,COLUMN_TYPE,CHARACTER_SET_NAME,COLLATION_NAME,IS_NULLABLE,CHARACTER_MAXIMUM_LENGTH,NUMERIC_PRECISION,NUMERIC_SCALE,EXTRA,GENERATION_EXPRESSION FROM information_schema.COLUMNS WHERE TABLE_SCHEMA=? AND TABLE_NAME=? ORDER BY ORDINAL_POSITION")){
            p.setString(1,database);p.setString(2,name);try(ResultSet rs=p.executeQuery()){while(rs.next()){
                TableSchema.Column col=new TableSchema.Column();col.name=rs.getString(1);col.sourceType=rs.getString(3);col.charset=rs.getString(4);col.collation=rs.getString(5);col.nullable="YES".equals(rs.getString(6));col.length=rs.getLong(7);col.precision=rs.getInt(8);col.scale=rs.getInt(9);
                String extra=rs.getString(10).toUpperCase(Locale.ROOT);col.generationKind=extra.contains("VIRTUAL GENERATED")?"VIRTUAL":extra.contains("STORED GENERATED")?"STORED":null;col.generationExpression=rs.getString(11);
                if(col.generationKind!=null)validateExpression(col.generationExpression);
                String type=rs.getString(2);table.properties.put("mysql.type."+col.name,type);
                switch(type){
                    case "tinyint":case "smallint":case "mediumint":case "int":case "bigint":case "year":col.type=col.sourceType.toLowerCase(Locale.ROOT).contains("unsigned")?TableSchema.Type.UINT64:TableSchema.Type.INT64;break;
                    case "bit":
                        if(!col.sourceType.matches("bit\\(([1-9]|[1-5][0-9]|6[0-3])\\)"))throw new IllegalArgumentException("MYSQL_BIT_WIDTH");
                        col.type=TableSchema.Type.INT64;break;
                    case "enum":case "set":
                        MysqlColumn.labels(col.sourceType,type);
                        MysqlColumn.charset(col.charset);col.type=TableSchema.Type.STRING;break;
                    case "decimal":col.type=TableSchema.Type.DECIMAL;break;
                    case "float":col.type=TableSchema.Type.FLOAT32;break;case "double":col.type=TableSchema.Type.FLOAT64;break;
                    case "char":case "varchar":case "tinytext":case "text":case "mediumtext":case "longtext":col.type=TableSchema.Type.STRING;MysqlColumn.charset(col.charset);break;
                    case "binary":case "varbinary":case "tinyblob":case "blob":case "mediumblob":case "longblob":col.type=TableSchema.Type.BYTES;break;
                    case "date":col.type=TableSchema.Type.DATE;break;case "time":col.type=TableSchema.Type.TIME;break;case "datetime":col.type=TableSchema.Type.DATETIME;break;case "timestamp":col.type=TableSchema.Type.TIMESTAMP;break;
                    case "json":col.type=TableSchema.Type.JSON;break;
                    default:throw new IllegalArgumentException("SOURCE_TYPE_REQUIRES_PROFILE: "+type);
                }
                table.columns.add(col);
            }}
        }
        Map<String,TableSchema.Index> indexes=new LinkedHashMap<>();
        try(PreparedStatement p=c.prepareStatement("SELECT INDEX_NAME,NON_UNIQUE,COLUMN_NAME,SUB_PART,COLLATION,INDEX_TYPE FROM information_schema.STATISTICS WHERE TABLE_SCHEMA=? AND TABLE_NAME=? ORDER BY INDEX_NAME,SEQ_IN_INDEX")){
            p.setString(1,database);p.setString(2,name);try(ResultSet rs=p.executeQuery()){while(rs.next()){
                String indexName=rs.getString(1);TableSchema.Index index=indexes.computeIfAbsent(indexName,k->{TableSchema.Index i=new TableSchema.Index();i.name=k;return i;});index.unique=!rs.getBoolean(2);index.primary="PRIMARY".equals(indexName);index.method=rs.getString(6);
                String column=rs.getString(3);if(column==null)index.expression="MYSQL_FUNCTIONAL_INDEX_REQUIRES_PLAN";else index.columns.add(column);index.prefixLengths.add(rs.getInt(4));index.descending.add("D".equals(rs.getString(5)));if(index.primary)table.primaryKey.add(column);
            }}
        }
        table.indexes.addAll(indexes.values());table.validate();return table;
    }
    private static MysqlColumn converter(TableSchema table, TableSchema.Column column) {
        var converter = new MysqlColumn();
        converter.name = column.name;
        converter.mysqlType = table.properties.get("mysql.type." + column.name);
        converter.definition = column.sourceType;
        converter.charset = column.charset;
        converter.type = column.type;
        return converter;
    }

    static Cell binlog(TableSchema table, int index, Object value) {
        var column = table.columns.get(index);
        if (column.type == TableSchema.Type.TIME) {
            if (value != null && !(value instanceof Long)) {
                throw new IllegalArgumentException("MYSQL_DURATION_ROW_IMAGE_INVALID");
            }
            return Cell.value(value == null ? null : MysqlDuration.format((Long) value));
        }
        return Cell.value(converter(table, column).fromBinlog(value));
    }

    static Cell jdbc(TableSchema table,int column,ResultSet rs,int resultColumn)throws Exception{
        if(table.columns.get(column).type==TableSchema.Type.TIME)return Cell.value(MysqlDuration.canonical(rs.getString(resultColumn)));
        TableSchema.Column col=table.columns.get(column);if(table.properties.get("mysql.type."+col.name).equals("year")){int year=rs.getInt(resultColumn);return Cell.value(rs.wasNull()?null:Integer.toString(year));}
        return Cell.value(converter(table,col).fromJdbc(rs,resultColumn));
    }
    static String readColumns(TableSchema table){
        return table.columns.stream().map(column -> readExpression(quote(column.name), column))
                .collect(Collectors.joining(","));
    }
    static String readExpression(String expression, TableSchema.Column column){
        if (column.type == TableSchema.Type.TIME) return "CAST((" + expression + ") AS CHAR)";
        if ("latin1".equals(column.charset))
            return "CONVERT((" + expression + ") USING utf8mb4)";
        return expression;
    }
    private static void validateExpression(String expression){
        if(expression==null||expression.isEmpty()||expression.indexOf(';')>=0||expression.indexOf('@')>=0)throw new IllegalArgumentException("GENERATED_EXPRESSION_REQUIRES_PLAN");
        Set<String> allowed=new HashSet<>(Arrays.asList("abs","ceil","ceiling","floor","round","truncate","mod","pow","power","sqrt","sign","concat","concat_ws","lower","lcase","upper","ucase","length","char_length","character_length","substring","substr","left","right","trim","ltrim","rtrim","replace","reverse","coalesce","ifnull","nullif","if","cast","convert","json_extract","json_unquote","json_length","json_type","json_valid","json_object","json_array"));
        java.util.regex.Matcher functions=java.util.regex.Pattern.compile("(?i)([a-z_][a-z0-9_]*)\\s*\\(").matcher(expression);while(functions.find())if(!allowed.contains(functions.group(1).toLowerCase(Locale.ROOT)))throw new IllegalArgumentException("GENERATED_FUNCTION_REQUIRES_PLAN");
    }
    static String cast(TableSchema.Column col){
        switch(col.type){case INT64:return "CAST(? AS SIGNED)";case UINT64:return "CAST(? AS UNSIGNED)";case DECIMAL:return "CAST(? AS DECIMAL("+col.precision+","+col.scale+"))";case FLOAT32:case FLOAT64:return "(? + 0e0)";
            case BYTES:return "CAST(? AS BINARY)";case DATE:return "CAST(? AS DATE)";case TIME:return "CAST(? AS TIME(6))";case DATETIME:case TIMESTAMP:return "CAST(? AS DATETIME(6))";case JSON:return "CAST(? AS JSON)";
            default:if(col.charset==null||col.collation==null||!col.charset.matches("[A-Za-z0-9_]+")||!col.collation.matches("[A-Za-z0-9_]+"))throw new IllegalArgumentException("GENERATED_CHARSET_REQUIRES_PLAN");return "CAST(? AS CHAR CHARACTER SET "+col.charset+") COLLATE "+col.collation;}
    }
}
