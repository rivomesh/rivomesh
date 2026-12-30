package io.github.rivomesh.cdc;

import java.util.*;

public final class TableSchema {
    public static final String GAUSSDB_DEFAULT_REPLICA_IDENTITY = "gaussdb.defaultPrimaryKeyIdentity";
    public enum Type { BOOLEAN,INT64,UINT64,DECIMAL,FLOAT32,FLOAT64,STRING,BYTES,DATE,TIME,DATETIME,TIMESTAMP,JSON,GEOMETRY }
    public static final class Column {
        public String name,sourceType,charset,collation,generationKind,generationExpression,defaultExpression;
        public Type type;
        public boolean nullable=true;
        public long length;
        public int precision,scale;

        /** Synthetic snapshot columns have no vendor source type in the schema fingerprint. */
        public static Column projected(String name, Type type, boolean nullable) {
            var column = new Column();
            column.name = name;
            column.type = type;
            column.nullable = nullable;
            return column;
        }

        /** Column projected from a message record, with a RivoMesh type as its source type. */
        public static Column messageField(String name, Type type, boolean nullable) {
            var column = projected(name, type, nullable);
            column.sourceType = type.name();
            return column;
        }
    }

    /** Each broker owns its field order and the native cursor used as the row identity. */
    public static TableSchema messageTable(String id, String database, String engine,
                                           List<String> primaryKey, List<Column> columns) {
        var table = new TableSchema();
        table.id = id;
        table.database = database;
        table.name = "messages";
        table.sourceEngine = engine;
        table.columns = columns;
        table.primaryKey = primaryKey;
        table.identityKey = primaryKey;
        table.validate();
        return table;
    }

    public static final class Index {
        public String name,method;
        public boolean unique,primary;
        public List<String> columns=new ArrayList<>();
        public List<Integer> prefixLengths=new ArrayList<>();
        public List<Boolean> descending=new ArrayList<>();
        public String expression;
    }
    public String id,database,schema="",name,sourceEngine;
    public int version=1;
    public List<Column> columns=new ArrayList<>();
    public List<String> primaryKey=new ArrayList<>(),identityKey=new ArrayList<>();
    public List<Index> indexes=new ArrayList<>();
    public Map<String,String> properties=new TreeMap<>();
    public void validate(){
        if(id==null||id.length()>64||database==null||name==null||name.isEmpty()||version<1||columns==null||columns.isEmpty())throw new IllegalArgumentException("SCHEMA_INVALID");
        Set<String> names=new HashSet<>();
        for(Column c:columns)if(c.name==null||c.name.isEmpty()||c.type==null||!names.add(c.name))throw new IllegalArgumentException("COLUMN_INVALID");
        if(!names.containsAll(primaryKey)||!names.containsAll(identityKey))throw new IllegalArgumentException("IDENTITY_COLUMN_MISSING");
    }
    public int column(String name){for(int i=0;i<columns.size();i++)if(columns.get(i).name.equals(name))return i;throw new IllegalArgumentException("COLUMN_NOT_FOUND");}
    public boolean keyless(){return primaryKey.isEmpty()&&identityKey.isEmpty();}
    public String qualifiedName(){return database+"."+(schema==null||schema.isEmpty()?"":schema+".")+name;}
    public static String identity(String database,String schema,String table){return Codec.sha256(database+"\u0000"+(schema==null?"":schema)+"\u0000"+table);}
}
