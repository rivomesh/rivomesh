package io.github.rivomesh;

import io.github.rivomesh.api.SourcePosition;
import io.github.rivomesh.cdc.Cell;
import io.github.rivomesh.cdc.SourceAdapter;
import io.github.rivomesh.cdc.SourceColumnFailure;
import io.github.rivomesh.cdc.TableSchema;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.List;

/** Shared JDBC snapshot and wire-type handling for PostgreSQL-family sources. */
final class PostgresFamilySql {
    private static final String SNAPSHOT_RELATIONS = """
            SELECT c.relname,c.oid::text,c.relkind='r' AND c.relpersistence='p' AND %s
            FROM pg_catalog.pg_class c JOIN pg_catalog.pg_namespace n ON n.oid=c.relnamespace
            WHERE n.nspname=? AND c.relkind IN ('r','p','f','m') ORDER BY c.relname
            """;

    private PostgresFamilySql() {}

    static String snapshotRelations(String storageFilter) {
        return SNAPSHOT_RELATIONS.formatted(storageFilter);
    }

    static void configureType(TableSchema.Column column,int oid,int modifier){
        switch(oid){
            case 16:column.type=TableSchema.Type.BOOLEAN;break;
            case 17:column.type=TableSchema.Type.BYTES;break;
            case 20:case 21:case 23:column.type=TableSchema.Type.INT64;break;
            case 700:column.type=TableSchema.Type.FLOAT32;break;
            case 701:column.type=TableSchema.Type.FLOAT64;break;
            case 25:case 1043:
                column.type=TableSchema.Type.STRING;
                if(oid==1043&&modifier>=4)column.length=modifier-4;
                break;
            case 2950:
                column.type=TableSchema.Type.STRING;
                column.length=36;
                break;
            case 114:case 3802:column.type=TableSchema.Type.JSON;break;
            case PostgresDate.OID:column.type=TableSchema.Type.DATE;break;
            case PostgresClock.OID:column.type=TableSchema.Type.TIME;break;
            case PostgresTimestamp.CIVIL_OID:column.type=TableSchema.Type.DATETIME;break;
            case PostgresTimestamp.INSTANT_OID:column.type=TableSchema.Type.TIMESTAMP;break;
            case 1700:configureNumeric(column,modifier);break;
            default:throw invalid("POSTGRESQL_TYPE_UNSUPPORTED");
        }
    }

    static void configureNumeric(TableSchema.Column column,int modifier){
        if(modifier<4)throw invalid("POSTGRESQL_NUMERIC_PRECISION_REQUIRED");
        int numeric=modifier-4;
        int declaredPrecision=numeric>>>16;
        int declaredScale=numeric&0x7ff;
        // PostgreSQL packs an 11-bit signed scale in the type modifier.
        if(declaredScale>=1024)declaredScale-=2048;
        int scale=Math.max(0,declaredScale);
        int precision=Math.max(declaredPrecision-declaredScale,0)+scale;
        if(declaredPrecision<1||precision>65||scale>30)
            throw invalid("POSTGRESQL_NUMERIC_PROFILE_UNSUPPORTED");
        column.type=TableSchema.Type.DECIMAL;
        column.precision=precision;
        column.scale=scale;
    }

    static void configureSnapshot(Statement sql)throws SQLException{
        sql.execute("SET LOCAL bytea_output='hex'");
        sql.execute("SET LOCAL DateStyle TO 'ISO, YMD'");
        sql.execute("SET LOCAL TimeZone TO 'UTC'");
        sql.execute("SET LOCAL extra_float_digits TO 3");
    }

    static String validateSqlAsciiUtf8(String textExpression) {
        // Force the server to validate the bytes before the JDBC driver decodes the text.
        return "pg_catalog.convert_from(pg_catalog.convert_to(" + textExpression + ",'SQL_ASCII'),'UTF8')";
    }

    static SourceAdapter.Snapshot snapshotRows(Connection read,TableSchema table,SourcePosition baseline,
                                 boolean ownsConnection)throws Exception{
        return snapshotRows(read, table, baseline, ownsConnection, false, false);
    }

    static SourceAdapter.Snapshot snapshotRows(Connection read,TableSchema table,SourcePosition baseline,
                                 boolean ownsConnection,boolean sqlAscii,boolean nativeTimestampRange)throws Exception{
        StringBuilder query=new StringBuilder("SELECT ");
        for(TableSchema.Column column:table.columns){
            if(query.length()>7)query.append(',');
            String expression = PgIdentifier.quote(column.name) + "::text";
            query.append(sqlAscii ? validateSqlAsciiUtf8(expression) : expression);
        }
        query.append(" FROM ").append(PgIdentifier.quote(table.database)).append('.').append(PgIdentifier.quote(table.name));
        PreparedStatement select=read.prepareStatement(query.toString());
        select.setFetchSize(1000);
        ResultSet rows;
        try{rows=select.executeQuery();}
        catch(SQLException failure){
            try{select.close();}catch(SQLException close){failure.addSuppressed(close);}
            throw failure;
        }
        return new SourceAdapter.Snapshot(){
            public SourcePosition baseline(){return baseline;}
            public List<List<Cell>> next(int maximum)throws Exception{
                if(maximum<1||maximum>10000)throw invalid("SNAPSHOT_READ_INVALID");
                List<List<Cell>> result=new ArrayList<>();
                while(result.size()<maximum&&rows.next()){
                    List<Cell> values=new ArrayList<>();
                    for(int i=0;i<table.columns.size();i++){
                        var column = table.columns.get(i);
                        try {
                            values.add(PgTextValues.value(column, rows.getString(i+1), nativeTimestampRange));
                        } catch (IllegalStateException failure) {
                            if (!PostgresTimestamp.OUT_OF_RANGE.equals(failure.getMessage())) throw failure;
                            String oid = column.sourceType;
                            String type = column.type == TableSchema.Type.TIMESTAMP ? "timestamptz" : "timestamp";
                            throw new SourceColumnFailure(PostgresTimestamp.OUT_OF_RANGE,
                                    new SourceColumnFailure.Detail(table.database,table.name,column.name,type,oid,null,null),failure);
                        }
                    }
                    result.add(values);
                }
                return result;
            }
            public void close()throws Exception{
                try{rows.close();}finally{try{select.close();}finally{if(ownsConnection)read.close();}}
            }
        };
    }

    private static IllegalStateException invalid(String code) {
        return new IllegalStateException(code);
    }
}
