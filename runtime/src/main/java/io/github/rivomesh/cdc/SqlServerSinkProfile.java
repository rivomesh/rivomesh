package io.github.rivomesh.cdc;

import java.sql.*;
import java.util.*;

/** SQL Server JDBC profile shared by releases 2017, 2019, 2022 and 2025. */
public final class SqlServerSinkProfile {
    public static final String DRIVER = "com.microsoft.sqlserver.jdbc.SQLServerDriver";

    private SqlServerSinkProfile() {}

    public static boolean product(Connection c)throws SQLException {
        return "Microsoft SQL Server".equalsIgnoreCase(c.getMetaData().getDatabaseProductName());
    }

    public static Map<String,String> check(Connection c)throws SQLException {
        DatabaseMetaData metadata=c.getMetaData();
        int major=metadata.getDatabaseMajorVersion();
        if(!product(c)||major<14||major>17)throw new IllegalArgumentException("SQLSERVER_VERSION_UNSUPPORTED");
        try(Statement sql=c.createStatement()){
            sql.execute("SET QUOTED_IDENTIFIER ON");
            try(ResultSet row=sql.executeQuery("""
                    SELECT DB_NAME(), CONVERT(nvarchar(16),DATABASEPROPERTYEX(DB_NAME(),'Updateability')),
                           CONVERT(varchar(32),SERVERPROPERTY('ProductVersion'))
                    """)){
                if(!row.next()||!"READ_WRITE".equalsIgnoreCase(row.getString(2)))
                    throw new SQLTransientConnectionException("SQLSERVER_WRITABLE_DATABASE_REQUIRED","08006");
                return Map.of("product","Microsoft SQL Server","version",row.getString(3),
                        "database",row.getString(1));
            }
        }
    }

    static boolean schemaExists(Connection c,String schema)throws SQLException {
        return lookup(c,"SELECT 1 FROM sys.schemas WHERE name=?",schema);
    }

    public static boolean tableExists(Connection c,String schema,String table)throws SQLException {
        return lookup(c,"""
                SELECT 1 FROM sys.tables t JOIN sys.schemas s ON s.schema_id=t.schema_id
                WHERE s.name=? AND t.name=?
                """,schema,table);
    }

    public static void checkDependencies(Connection c,String schema,String table)throws SQLException {
        if(lookup(c,"""
                SELECT 1 FROM sys.tables t JOIN sys.schemas s ON s.schema_id=t.schema_id
                JOIN sys.triggers tr ON tr.parent_id=t.object_id WHERE s.name=? AND t.name=?
                """,schema,table))
            throw new IllegalStateException("TARGET_TRIGGERS_REQUIRE_PLAN");
        if(lookup(c,"""
                SELECT 1 FROM sys.tables t JOIN sys.schemas s ON s.schema_id=t.schema_id
                JOIN sys.foreign_keys fk ON fk.parent_object_id=t.object_id OR fk.referenced_object_id=t.object_id
                WHERE s.name=? AND t.name=?
                """,schema,table))
            throw new IllegalStateException("TARGET_FOREIGN_KEYS_REQUIRE_PLAN");
    }

    static void requireBaselineVisibility(Connection c)throws SQLException {
        if(!lookup(c,"SELECT 1 WHERE HAS_PERMS_BY_NAME(DB_NAME(),'DATABASE','VIEW DEFINITION')=1"))
            throw new IllegalStateException("TARGET_BASELINE_SQLSERVER_METADATA_VISIBILITY_REQUIRED");
    }

    static void lockBaselineTable(Connection c,String qualified)throws SQLException {
        // Keep the table write lock until all baseline receipts and ownership changes commit.
        try(var sql=c.createStatement();var row=sql.executeQuery("SELECT TOP (1) 1 FROM "+qualified+" WITH (TABLOCKX,HOLDLOCK) OPTION (EXPAND VIEWS)")){
            row.next();
        }
    }

    static void requirePlainBaselineTable(Connection c,String schema,String table)throws SQLException {
        if(!lookup(c,"""
                SELECT 1 FROM sys.tables t JOIN sys.schemas s ON s.schema_id=t.schema_id
                WHERE s.name=? AND t.name=? AND t.temporal_type=0 AND t.is_memory_optimized=0
                  AND t.is_filetable=0 AND t.is_node=0 AND t.is_edge=0 AND t.is_tracked_by_cdc=0
                  AND t.is_replicated=0 AND t.is_merge_published=0
                  AND NOT EXISTS (SELECT 1 FROM sys.security_predicates p WHERE p.target_object_id=t.object_id)
                  AND NOT EXISTS (SELECT 1 FROM sys.columns c WHERE c.object_id=t.object_id
                                  AND (c.is_computed=1 OR c.is_identity=1 OR c.is_hidden=1 OR c.generated_always_type<>0
                                       OR c.encryption_type IS NOT NULL))
                  AND NOT EXISTS (SELECT 1 FROM sys.check_constraints k WHERE k.parent_object_id=t.object_id)
                  AND NOT EXISTS (SELECT 1 FROM sys.indexes i WHERE i.object_id=t.object_id
                                  AND (i.type NOT IN (0,1,2) OR (i.is_unique=1 AND i.is_primary_key=0)
                                       OR (i.is_primary_key=1 AND i.is_disabled=1)))
                  AND NOT EXISTS (SELECT 1 FROM sys.sql_expression_dependencies d
                                  JOIN sys.views v ON v.object_id=d.referencing_id
                                  JOIN sys.indexes i ON i.object_id=v.object_id AND i.index_id>0
                                  WHERE d.referenced_id=t.object_id)
                """,schema,table))
            throw new IllegalStateException("TARGET_BASELINE_UNSUPPORTED_TABLE");
    }

    private static boolean lookup(Connection c,String sql,String... values)throws SQLException {
        try (PreparedStatement query=c.prepareStatement(sql)){
            for(int i=0;i<values.length;i++)query.setString(i+1,values[i]);
            try(ResultSet rows=query.executeQuery()){return rows.next();}
        }
    }

    static String type(TableSchema.Column c){
        return switch(c.type){
            case BOOLEAN -> "BIT";
            case INT64 -> "BIGINT";
            case UINT64 -> "DECIMAL(20,0)";
            case DECIMAL -> {
                if(c.precision<1||c.precision>38||c.scale<0||c.scale>c.precision)
                    throw new IllegalArgumentException("SQLSERVER_DECIMAL_REQUIRES_PLAN");
                yield "DECIMAL("+c.precision+","+c.scale+")";
            }
            case STRING -> unboundedText(c)?"NVARCHAR(MAX)":"NVARCHAR("+(2*c.length)+")";
            case BYTES -> "VARBINARY(MAX)";
            case JSON -> "NVARCHAR(MAX)";
            default -> throw new IllegalArgumentException("SQLSERVER_TYPE_REQUIRES_PLAN");
        };
    }

    private static boolean unboundedText(TableSchema.Column c){return c.length<1||c.length>2000;}

    static void validate(TableSchema table,String targetName,List<String> keys,List<IndexPolicy.Decision> indexes){
        targetName=targetName.toLowerCase(Locale.ROOT);
        if(targetName.startsWith("rm3_sink_")||targetName.startsWith("rm_sink_"))
            throw new IllegalArgumentException("RESERVED_TARGET_TABLE_NAME");
        for(var c:table.columns){
            type(c);
            if(keys.contains(c.name)&&(c.type==TableSchema.Type.STRING||c.type==TableSchema.Type.BYTES||c.type==TableSchema.Type.JSON))
                throw new IllegalArgumentException("SQLSERVER_IDENTITY_REQUIRES_PLAN");
        }
        for(var index:indexes)for(String name:index.columns){
            var c=table.columns.get(table.column(name));
            if(c.type==TableSchema.Type.BYTES||c.type==TableSchema.Type.JSON
                    ||c.type==TableSchema.Type.STRING&&(index.unique||c.length<1||c.length>200))
                throw new IllegalArgumentException("SQLSERVER_INDEX_REQUIRES_PLAN");
        }
    }

    static boolean matches(TableSchema.Column c,ResultSetMetaData m,int i)throws SQLException{
        int jdbc=m.getColumnType(i);
        return switch(c.type){
            case BOOLEAN -> jdbc==Types.BIT||jdbc==Types.BOOLEAN;
            case INT64 -> jdbc==Types.BIGINT;
            case UINT64,DECIMAL -> (jdbc==Types.NUMERIC||jdbc==Types.DECIMAL)
                    &&m.getPrecision(i)>=(c.type==TableSchema.Type.UINT64?20:c.precision)
                    &&m.getScale(i)==(c.type==TableSchema.Type.UINT64?0:c.scale);
            case STRING -> (jdbc==Types.NVARCHAR||jdbc==Types.LONGNVARCHAR)
                    &&m.getPrecision(i)>=(unboundedText(c)?Integer.MAX_VALUE/2:2*c.length);
            case JSON -> (jdbc==Types.NVARCHAR||jdbc==Types.LONGNVARCHAR)&&m.getPrecision(i)>=Integer.MAX_VALUE/2;
            case BYTES -> (jdbc==Types.VARBINARY||jdbc==Types.LONGVARBINARY)&&m.getPrecision(i)>=Integer.MAX_VALUE/2;
            default -> false;
        };
    }
}
