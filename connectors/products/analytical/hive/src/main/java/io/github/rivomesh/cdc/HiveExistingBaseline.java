package io.github.rivomesh.cdc;

import io.github.rivomesh.api.AnalyticalBaseline;

import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.TreeMap;

final class HiveExistingBaseline {
    static final String CAPTURE="HDFS_BASELINE";
    static final String VISIBLE="HDFS_VISIBLE";
    private static final int MAX_ROWS=4096;
    private static final int MAX_BYTES=1024*1024;

    record Content(long count,String sha256) {}
    record Cut(String tableId,String schemaSha256,String snapshotId,String positionSha256,long rows) {}
    record Seal(Cut cut,Content content,HiveMaterializer.HdfsBaseline seed,HiveHdfsSnapshot.Identity identity) {}

    private HiveExistingBaseline() {}

    static Cut cut(TableSchema table,Journal.SnapshotState snapshot) {
        table.validate();
        if(table.primaryKey.size()!=1||table.columns.size()>8)throw fail("TABLE_UNSUPPORTED");
        var key=table.columns.get(table.column(table.primaryKey.getFirst()));
        if(key.nullable||key.type!=TableSchema.Type.INT64)throw fail("TABLE_UNSUPPORTED");
        for(var column:table.columns){
            if(!column.name.equals(column.name.toLowerCase(Locale.ROOT))
                    || (column.type!=TableSchema.Type.INT64&&column.type!=TableSchema.Type.STRING
                        &&(column.type!=TableSchema.Type.DECIMAL||column.precision>38))
                    || column.generationKind!=null&&!column.generationKind.isBlank()
                    || column.generationExpression!=null&&!column.generationExpression.isBlank())
                throw fail("TABLE_UNSUPPORTED");
        }
        if(snapshot==null||!"COMPLETE".equals(snapshot.state)||!table.id.equals(snapshot.tableId)
                ||snapshot.schemaVersion!=table.version||snapshot.columnCount!=table.columns.size()
                ||snapshot.baseline==null||!"MYSQL".equals(snapshot.baseline.getSourceType())
                ||snapshot.snapshotId==null||!snapshot.snapshotId.matches("[a-f0-9]{8}(-[a-f0-9]{4}){3}-[a-f0-9]{12}")
                ||snapshot.rows<0||snapshot.rows>MAX_ROWS||snapshot.nextPart<0||snapshot.nextPart>snapshot.rows)
            throw fail("SNAPSHOT_MANIFEST_CHANGED");
        return new Cut(table.id,Codec.sha256(Codec.encode(table)),snapshot.snapshotId,
                Codec.sha256(Codec.encode(snapshot.baseline)),snapshot.rows);
    }

    static Content source(Journal journal,TableSchema table,Journal.SnapshotState snapshot,AnalyticalBaseline.Health health, AnalyticalBaseline.RowEncoder encoder)
            throws Exception {
        if(!snapshot.retained)throw fail("SNAPSHOT_ROWS_LOST");
        var contents=new Rows(table, encoder);
        for(int part=0;part<snapshot.nextPart;part++){
            health.check();
            var loaded=journal.snapshotParts(snapshot.scope,table.id,snapshot.snapshotId,part,1);
            if(loaded.size()!=1||loaded.getFirst().part!=part)throw fail("SNAPSHOT_ROWS_LOST");
            for(var row:loaded.getFirst().rows)contents.add(row);
        }
        if(contents.rows.size()!=snapshot.rows)throw fail("SNAPSHOT_MANIFEST_CHANGED");
        return contents.finish();
    }

    static String relation(HiveMaterializer.HdfsBaseline seed) {
        return HiveRows.q(seed.database())+"."+HiveRows.q(seed.table());
    }

    static void requireExternalOrc(HiveSqlClient sql,HiveMaterializer.HdfsBaseline seed,TableSchema table)throws Exception {
        var headers=sql.query("DESCRIBE "+relation(seed));
        if(headers.size()!=table.columns.size())throw fail("SEED_SHAPE_CHANGED");
        for(int index=0;index<table.columns.size();index++){
            var column=table.columns.get(index);
            var header=headers.get(index);
            String actualType=header.get("data_type");
            if(!column.name.equals(header.get("col_name"))
                    ||actualType==null||!HiveRows.type(column).equalsIgnoreCase(actualType.replace(" ","")))
                throw fail("SEED_SHAPE_CHANGED");
        }
        var definition=new TreeMap<String,String>();
        for(var row:sql.query("DESCRIBE FORMATTED "+relation(seed))){
            String key=row.get("col_name"),value=row.get("data_type");
            if(key!=null&&value!=null&&List.of("Table Type:","Location:","InputFormat:","SerDe Library:").contains(key.trim())){
                if(definition.putIfAbsent(key.trim(),value.trim())!=null)throw fail("SEED_SHAPE_CHANGED");
            }
        }
        if(!"EXTERNAL_TABLE".equals(definition.get("Table Type:"))
                ||!seed.location().equals(definition.get("Location:"))
                ||!"org.apache.hadoop.hive.ql.io.orc.OrcInputFormat".equals(definition.get("InputFormat:"))
                ||!"org.apache.hadoop.hive.ql.io.orc.OrcSerde".equals(definition.get("SerDe Library:")))
            throw fail("SEED_SHAPE_CHANGED");
    }

    static Content scan(HiveSqlClient sql,TableSchema table,String relation,boolean copied, AnalyticalBaseline.RowEncoder encoder)throws Exception {
        var projection=new ArrayList<String>();
        for(int i=0;i<table.columns.size();i++)projection.add("CAST("+HiveRows.q(table.columns.get(i).name)+" AS STRING) AS rm_c"+i);
        String keys=copied?",`_rivomesh_key` AS rm_key":"";
        String filter=copied?" WHERE `_rivomesh_version`=0 AND `_rivomesh_deleted`=0":"";
        // Identical version-zero writes are allowed when Hive committed a batch before H2 acknowledged it.
        String distinct=copied?"DISTINCT ":"";
        var nativeRows=sql.query("SELECT "+distinct+String.join(",",projection)+keys+" FROM "+relation+filter+" LIMIT "+(MAX_ROWS+1));
        if(nativeRows.size()>MAX_ROWS)throw fail("ROW_LIMIT");
        var contents=new Rows(table, encoder);
        for(var record:nativeRows){
            var cells=new ArrayList<Cell>();
            for(int i=0;i<table.columns.size();i++){
                if(!record.containsKey("rm_c"+i))throw fail("SEED_SHAPE_CHANGED");
                cells.add(Cell.value(record.get("rm_c"+i)));
            }
            if(copied&&!Codec.sha256(key(table,cells,encoder)).equals(record.get("rm_key")))
                throw fail("COPIED_IDENTITY_CHANGED");
            contents.add(cells);
        }
        return contents.finish();
    }

    private static String key(TableSchema table, List<Cell> row, AnalyticalBaseline.RowEncoder encoder) {
        List<String> names = table.primaryKey.isEmpty() ? table.identityKey : table.primaryKey;
        var keys = new TableSchema();
        var values = new ArrayList<Cell>();
        for (String name : names) {
            int column = table.column(name);
            Cell value = row.get(column);
            if (value == null || !value.present || value.value == null)
                throw new IllegalArgumentException("IDENTITY_VALUE_MISSING");
            keys.columns.add(table.columns.get(column));
            values.add(value);
        }
        return table.id + ":" + Codec.sha256(encoder.encode(keys,values));
    }

    private static final class Rows {
        private final TableSchema schema;
        private final Map<String,String> rows=new TreeMap<>();
        private long bytes;

        private final AnalyticalBaseline.RowEncoder encoder;

        Rows(TableSchema schema, AnalyticalBaseline.RowEncoder encoder) {
            this.schema = schema;
            this.encoder = encoder;
        }
        void add(List<Cell> cells) {
            if(cells.size()!=schema.columns.size())throw fail("SEED_SHAPE_CHANGED");
            for(int i=0;i<cells.size();i++){
                var cell=cells.get(i);
                if(cell==null||!cell.present||cell.value==null&&!schema.columns.get(i).nullable)throw fail("SEED_VALUE_INVALID");
            }
            var canonical=encoder.encode(schema,cells);
            bytes+=canonical.getBytes(StandardCharsets.UTF_8).length;
            if(bytes>MAX_BYTES)throw fail("ROW_BYTES_LIMIT");
            var normalized = Codec.decode(canonical, Cell[].class);
            var key = new ArrayList<Cell>();
            for (String name : schema.primaryKey.isEmpty() ? schema.identityKey : schema.primaryKey) {
                Cell cell = normalized[schema.column(name)];
                if (cell.value == null) throw new IllegalArgumentException("VALIDATION_NULL_IDENTITY");
                key.add(cell);
            }
            if(rows.putIfAbsent(Codec.encode(key),canonical)!=null)throw fail("DUPLICATE_PRIMARY_KEY");
            if(rows.size()>MAX_ROWS)throw fail("ROW_LIMIT");
        }
        Content finish(){return new Content(rows.size(),Codec.sha256(Codec.encode(rows)));}
    }

    static IllegalStateException fail(String reason){return new IllegalStateException("HIVE_HDFS_BASELINE_"+reason);}
}
