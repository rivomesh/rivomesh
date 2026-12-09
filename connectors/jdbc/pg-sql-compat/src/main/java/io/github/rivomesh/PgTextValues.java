package io.github.rivomesh;

import io.github.rivomesh.cdc.Cell;
import io.github.rivomesh.cdc.TableSchema;
import java.math.BigDecimal;
import java.util.Base64;
import java.util.regex.Pattern;

/** Decodes PostgreSQL-compatible text values from SQL result sets and replication frames. */
final class PgTextValues {
    private static final Pattern UUID_TEXT = Pattern.compile("[0-9a-f]{8}(?:-[0-9a-f]{4}){3}-[0-9a-f]{12}");

    private PgTextValues() {}

    static Cell value(TableSchema.Column column,String text){
        return value(column, text, false);
    }

    static Cell value(TableSchema.Column column,String text,boolean nativeTimestampRange){
        if(text==null)return Cell.value(null);
        switch(column.type){
            case BOOLEAN:
                if("t".equals(text)||"true".equals(text))return Cell.value("true");
                if("f".equals(text)||"false".equals(text))return Cell.value("false");
                throw invalid("POSTGRESQL_BOOLEAN_INVALID");
            case INT64:return Cell.value(Long.toString(Long.parseLong(text)));
            case DECIMAL:
                if("NaN".equals(text)||"Infinity".equals(text)||"-Infinity".equals(text))
                    throw invalid("POSTGRESQL_NUMERIC_NONFINITE");
                return Cell.value(new BigDecimal(text).toPlainString());
            case FLOAT32:
                float single=Float.parseFloat(text);
                if(!Float.isFinite(single))throw invalid("POSTGRESQL_FLOAT_NONFINITE");
                return Cell.value(single==0?"0":Float.toString(single));
            case FLOAT64:
                double wide=Double.parseDouble(text);
                if(!Double.isFinite(wide))throw invalid("POSTGRESQL_FLOAT_NONFINITE");
                return Cell.value(wide==0?"0":Double.toString(wide));
            case DATE:return Cell.value(PostgresDate.canonicalSource(text));
            case TIME:return Cell.value(PostgresClock.canonical(text));
            case DATETIME:return Cell.value(PostgresTimestamp.canonicalSource(text,false,nativeTimestampRange));
            case TIMESTAMP:return Cell.value(PostgresTimestamp.canonicalSource(text,true,nativeTimestampRange));
            case BYTES:
                if(!text.startsWith("\\x")||(text.length()&1)!=0)throw invalid("POSTGRESQL_BYTEA_HEX_REQUIRED");
                byte[] bytes=new byte[(text.length()-2)/2];
                for(int i=0;i<bytes.length;i++){
                    int high=Character.digit(text.charAt(i*2+2),16),low=Character.digit(text.charAt(i*2+3),16);
                    if(high<0||low<0)throw invalid("POSTGRESQL_BYTEA_HEX_REQUIRED");
                    bytes[i]=(byte)((high<<4)|low);
                }
                return Cell.value(Base64.getEncoder().encodeToString(bytes));
            case STRING:
                if("2950".equals(column.sourceType)&&!UUID_TEXT.matcher(text).matches())
                    throw invalid("POSTGRESQL_UUID_TEXT_INVALID");
                return Cell.value(text);
            case JSON:return Cell.value(text);
            default:throw invalid("POSTGRESQL_TYPE_UNSUPPORTED");
        }
    }

    private static IllegalStateException invalid(String code) {
        return new IllegalStateException(code);
    }
}
