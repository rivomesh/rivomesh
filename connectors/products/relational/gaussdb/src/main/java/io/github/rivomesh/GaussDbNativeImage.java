package io.github.rivomesh;

import io.github.rivomesh.cdc.Change;
import io.github.rivomesh.cdc.TableSchema;
import java.io.IOException;
import java.util.List;
import java.util.Map;

/** Complete native text tuples only. Transaction framing and position validation stay with the slot reader. */
public final class GaussDbNativeImage {
    private GaussDbNativeImage() {}

    public static Change decode(TableSchema table, String eventId, String tuple) throws IOException {
        var row=GaussDbTextDecoding.change(tuple);
        if(eventId==null || eventId.isBlank() || !row.relation().equals(table.database+"."+table.name)
                || table.primaryKey.isEmpty() || "true".equals(table.properties.get(TableSchema.GAUSSDB_DEFAULT_REPLICA_IDENTITY)))
            throw new IllegalArgumentException("GAUSSDB_NATIVE_FULL_IDENTITY_REQUIRED");
        row=new GaussDbSqlDecoding.Change(row.relation(),row.operation(),utc(row.columns()),utc(row.oldKeys()));
        // The native text interface requires the same OIDs and complete images as a coordinator frame.
        var transaction=new GaussDbSqlDecoding.Transaction(eventId,0,List.of(row));
        return GaussDbCdcSource.projectChanges(transaction,Map.of(row.relation(),table),eventId,
                GaussDbCdcSource.TupleProfile.COORDINATOR).getFirst();
    }

    private static List<GaussDbSqlDecoding.Column> utc(List<GaussDbSqlDecoding.Column> columns) {
        return columns.stream().map(column -> {
            String value=column.value();
            if(value==null || !(column.type().equals("timestamptz") || column.type().equals("timestamp with time zone"))
                    || value.endsWith("+00") || value.endsWith("+00:00"))return column;
            if(!value.matches("[0-9]{4}-[0-9]{2}-[0-9]{2} [0-9]{2}:[0-9]{2}:[0-9]{2}([.][0-9]{1,6})?[+-][0-9]{2}(:[0-9]{2})?"))
                throw new IllegalArgumentException("GAUSSDB_NATIVE_OFFSET_REQUIRED");
            if(value.matches(".*[+-][0-9]{2}"))value+=":00";
            var instant=java.time.OffsetDateTime.parse(value.replace(' ','T')).withOffsetSameInstant(java.time.ZoneOffset.UTC);
            return new GaussDbSqlDecoding.Column(column.name(),column.type(),
                    PostgresTimestamp.formatNative(instant.toLocalDateTime())+"+00");
        }).toList();
    }
}
