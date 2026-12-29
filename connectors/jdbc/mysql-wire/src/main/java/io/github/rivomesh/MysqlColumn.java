package io.github.rivomesh;

import com.github.shyiko.mysql.binlog.event.deserialization.json.JsonBinary;
import io.github.rivomesh.cdc.JsonText;
import io.github.rivomesh.cdc.TableSchema;
import java.math.BigDecimal;
import java.math.BigInteger;
import java.nio.charset.Charset;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Timestamp;
import java.text.SimpleDateFormat;
import java.util.Base64;
import java.util.Locale;
import java.util.TimeZone;

final class MysqlColumn {
    String name;
    String mysqlType;
    String definition;
    String charset;
    TableSchema.Type type;

    static String[] labels(String definition,String type){
        if(!definition.startsWith(type+"('")||!definition.endsWith("')"))
            throw new IllegalArgumentException("MYSQL_LABEL_DEFINITION");
        String[] values=definition.substring(type.length()+2,definition.length()-2).split("','",-1);
        for(String label:values)if(!label.matches("[\\p{L}][\\p{L}0-9 _-]*")||label.endsWith(" "))
            throw new IllegalArgumentException("MYSQL_LABEL_DEFINITION");
        if("set".equals(type)&&values.length>63)throw new IllegalArgumentException("MYSQL_SET_WIDTH");
        return values;
    }
    private boolean binary() { return type == TableSchema.Type.BYTES; }
    String fromJdbc(ResultSet rs, int index) throws SQLException {
        if ("bit".equals(mysqlType)){
            long bits=rs.getLong(index);
            return rs.wasNull()?null:Long.toString(bits);
        }
        if ("json".equals(mysqlType)) return JsonText.normalize(rs.getString(index));
        if (binary()) {
            byte[] value = rs.getBytes(index);
            return value == null ? null : Base64.getEncoder().encodeToString(value);
        }
        if (type == TableSchema.Type.DATE) {
            java.sql.Date value = rs.getDate(index);
            return value == null ? null : value.toString();
        }
        if (type == TableSchema.Type.DATETIME) {
            // Civil time has no UTC offset. getTimestamp converts the connection zone into the JVM zone.
            var value = rs.getObject(index, java.time.LocalDateTime.class);
            return value == null ? null : value.format(java.time.format.DateTimeFormatter.ofPattern(
                    "yyyy-MM-dd HH:mm:ss.SSSSSS", Locale.ROOT));
        }
        if (type == TableSchema.Type.TIMESTAMP) {
            Timestamp value = rs.getTimestamp(index);
            return value == null ? null : value.toLocalDateTime().format(java.time.format.DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss.SSSSSS"));
        }
        return rs.getString(index);
    }
    String fromBinlog(Object value) {
        if (value == null) return null;
        if ("bit".equals(mysqlType) && value instanceof java.util.BitSet bits){
            if(bits.length()>63)throw new IllegalArgumentException("MYSQL_BIT_WIDTH");
            return bits.isEmpty()?"0":Long.toString(bits.toLongArray()[0]);
        }
        if ("enum".equals(mysqlType)||"set".equals(mysqlType)){
            var options=labels(definition,mysqlType);
            long number=((Number)value).longValue();
            if ("enum".equals(mysqlType)){
                if(number<=0||number>options.length)throw new IllegalArgumentException("MYSQL_ENUM_INDEX");
                return options[(int)number-1];
            }
            if((number>>>options.length)!=0)throw new IllegalArgumentException("MYSQL_SET_INDEX");
            var text=new java.util.StringJoiner(",");
            for(int i=0;i<options.length;i++)if((number&(1L<<i))!=0)text.add(options[i]);
            return text.toString();
        }
        if ("json".equals(mysqlType)) return json(value);
        if ((mysqlType.equals("date") || mysqlType.equals("datetime") || mysqlType.equals("timestamp")) && value instanceof Long) {
            long micros = (Long) value;
            if (micros == Long.MIN_VALUE) throw new IllegalArgumentException("不支持零日期: " + name);
            java.time.LocalDateTime date = java.time.LocalDateTime.ofInstant(java.time.Instant.ofEpochSecond(
                    Math.floorDiv(micros, 1000000L), Math.floorMod(micros, 1000000L) * 1000), java.time.ZoneOffset.UTC);
            return mysqlType.equals("date") ? date.toLocalDate().toString()
                    : date.format(java.time.format.DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss.SSSSSS"));
        }
        if (binary()) return Base64.getEncoder().encodeToString((byte[]) value);
        if (value instanceof byte[] bytes) {
            String text = decodeText(bytes, charset);
            // MySQL returns CHAR values without trailing pad spaces to ordinary JDBC readers.
            if (mysqlType.equals("char")) {
                int end = text.length(); while (end > 0 && text.charAt(end - 1) == ' ') end--;
                text = text.substring(0, end);
            }
            return text;
        }
        if (value instanceof BigDecimal) return ((BigDecimal) value).toPlainString();
        if (value instanceof Number && definition.toLowerCase(Locale.ROOT).contains("unsigned") && ((Number) value).longValue() < 0) {
            int bits;
            switch (mysqlType) {
                case "tinyint": bits = 8; break;
                case "smallint": bits = 16; break;
                case "mediumint": bits = 24; break;
                case "int": bits = 32; break;
                case "bigint": bits = 64; break;
                default: return value.toString();
            }
            return BigInteger.valueOf(((Number) value).longValue()).add(BigInteger.ONE.shiftLeft(bits)).toString();
        }
        if (value instanceof java.util.Date) {
            String pattern = mysqlType.equals("date") ? "yyyy-MM-dd" : "yyyy-MM-dd HH:mm:ss";
            SimpleDateFormat format = new SimpleDateFormat(pattern, Locale.ROOT);
            format.setTimeZone(TimeZone.getTimeZone("UTC"));
            String result = format.format(value);
            if (value instanceof Timestamp && !mysqlType.equals("date")) {
                return result + String.format(Locale.ROOT, ".%06d", ((Timestamp) value).getNanos() / 1000);
            }
            if (!mysqlType.equals("date")) return result + String.format(Locale.ROOT, ".%03d", Math.floorMod(((java.util.Date) value).getTime(), 1000));
            return result;
        }
        return value.toString();
    }

    private static String decodeText(byte[] bytes, String charset) {
        String text = new String(bytes, charset(charset));
        if (!"latin1".equals(charset) || text.indexOf('\uFFFD') < 0) return text;
        // MySQL maps the five undefined Windows-1252 bytes to matching Unicode C1 controls.
        char[] characters = text.toCharArray();
        for (int i = 0; i < characters.length; i++) {
            if (characters[i] == '\uFFFD') characters[i] = (char) Byte.toUnsignedInt(bytes[i]);
        }
        return new String(characters);
    }

    private static String json(Object value) {
        try {
            String text = value instanceof byte[] bytes ? JsonBinary.parseAsString(bytes) : value.toString();
            return JsonText.normalize(text);
        } catch (Exception failure) {
            throw new IllegalArgumentException("MYSQL_JSON_INVALID", failure);
        }
    }

    static Charset charset(String name) {
        if (name == null || name.startsWith("utf8")) return java.nio.charset.StandardCharsets.UTF_8;
        if (name.equals("ascii")) return java.nio.charset.StandardCharsets.US_ASCII;
        // MySQL latin1 is Windows-1252.
        if (name.equals("latin1")) return Charset.forName("windows-1252");
        throw new IllegalArgumentException("暂不支持的源字符集: " + name);
    }
}
