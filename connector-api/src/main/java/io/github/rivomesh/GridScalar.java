package io.github.rivomesh;

import io.github.rivomesh.api.JdbcWorkspaceWriteProvider.Parameter;
import io.github.rivomesh.api.WorkspaceExtension.Column;
import com.fasterxml.jackson.databind.JsonNode;
import java.math.BigDecimal;
import java.sql.*;
import io.github.rivomesh.api.WorkspaceExtension.Origin;
import java.time.*;
import java.util.*;

/** Lossless scalar boundary for an already verified base column. No driver-specific OTHER fallback. */
public final class GridScalar {
    private GridScalar() {}
    public static boolean supported(int type) {
        return switch(type) {
            case Types.SMALLINT, Types.INTEGER, Types.BIGINT, Types.CHAR, Types.VARCHAR, Types.NVARCHAR,
                 Types.NUMERIC, Types.BOOLEAN, Types.DATE, Types.TIME, Types.TIMESTAMP, Types.REAL, Types.DOUBLE -> true;
            default -> false;
        };
    }
    public static boolean key(int type) { return type==Types.INTEGER || type==Types.BIGINT; }

    /** Only report a visible result column, never another column discovered in a catalog scan. */
    public static Origin unsupported(ResultSetMetaData metadata,int index) throws SQLException {
        String name=metadata.getColumnLabel(index), type=metadata.getColumnTypeName(index);
        String detail=name!=null && type!=null && name.length()<=128 && type.length()<=100
                && (name+type).codePoints().noneMatch(Character::isISOControl) ? name+" ("+type+")" : null;
        return new Origin(null,null,null,List.of(),"UNSUPPORTED_COLUMN",null,detail);
    }

    public static Origin explain(ResultSetMetaData metadata,java.util.function.IntPredicate allowed) throws SQLException {
        for(int i=1;i<=metadata.getColumnCount();i++)
            if(!allowed.test(metadata.getColumnType(i)))return unsupported(metadata,i);
        return new Origin(null,null,null,List.of(),"UNSUPPORTED_TABLE");
    }

    private static boolean bool(String value) {
        return switch(value.toLowerCase(Locale.ROOT)) {
            case "1","true","t" -> true;
            case "0","false","f" -> false;
            default -> throw invalid();
        };
    }
    private static IllegalArgumentException invalid() { return new IllegalArgumentException("INVALID_CHANGE"); }
    private static LocalDateTime timestamp(String s) { return LocalDateTime.parse(s.replace(' ','T')); }

    public static void validate(int type,String value) {
        if(value==null)return;
        if(value.length()>8192 || value.indexOf(0)>=0)throw invalid();
        try {
            switch(type) {
                case Types.BIGINT -> { if(!Long.toString(Long.parseLong(value)).equals(value))throw invalid(); }
                case Types.INTEGER -> { if(!Integer.toString(Integer.parseInt(value)).equals(value))throw invalid(); }
                case Types.SMALLINT -> { if(!Short.toString(Short.parseShort(value)).equals(value))throw invalid(); }
                case Types.NUMERIC -> { if(!value.matches("-?[0-9]+([.][0-9]+)?"))throw invalid(); }
                case Types.BOOLEAN -> bool(value);
                case Types.DATE -> LocalDate.parse(value);
                case Types.TIME -> LocalTime.parse(value);
                case Types.TIMESTAMP -> timestamp(value);
                case Types.REAL,Types.DOUBLE -> {
                    if(!Double.isFinite(Double.parseDouble(value)))throw invalid();
                    new BigDecimal(value);
                }
                default -> { if(!supported(type))throw invalid(); }
            }
        } catch (DateTimeException | NumberFormatException e) { throw invalid(); }
    }

    public static void bind(PreparedStatement st,int type,JsonNode value,List<Parameter> params)throws SQLException {
        String raw=value.isNull()?null:value.asText();
        validate(type,raw);
        var binding=Column.bindingType(type);
        if(raw!=null && switch(binding) {
            case INTEGER -> !value.isIntegralNumber() || !value.canConvertToInt();
            case BIGINT -> !value.isIntegralNumber() || !value.canConvertToLong();
            case TEXT -> !value.isTextual();
            default -> true;
        })throw invalid();
        params.add(new Parameter(binding,raw));
        int i=params.size();
        if(raw==null) { st.setNull(i,type);return; }
        switch(type) {
            case Types.INTEGER, Types.SMALLINT -> st.setInt(i,Integer.parseInt(raw));
            case Types.BIGINT -> st.setLong(i,Long.parseLong(raw));
            case Types.NUMERIC -> st.setBigDecimal(i,new BigDecimal(raw));
            case Types.BOOLEAN -> st.setBoolean(i,bool(raw));
            case Types.DATE -> st.setObject(i,LocalDate.parse(raw));
            case Types.TIME -> st.setObject(i,LocalTime.parse(raw));
            case Types.TIMESTAMP -> st.setObject(i,timestamp(raw));
            case Types.REAL -> st.setFloat(i,Float.parseFloat(raw));
            case Types.DOUBLE -> st.setDouble(i,Double.parseDouble(raw));
            case Types.NVARCHAR -> st.setNString(i,raw);
            case Types.VARCHAR, Types.CHAR -> st.setString(i,raw);
            default -> throw invalid();
        }
    }

    public static boolean same(int type,String expected,String stored) {
        if(Objects.equals(expected,stored))return true;
        if(expected==null || stored==null)return false;
        try {
            return switch(type) {
                case Types.NUMERIC,Types.DOUBLE,Types.REAL -> new BigDecimal(expected).compareTo(new BigDecimal(stored))==0;
                case Types.BOOLEAN -> bool(expected)==bool(stored);
                case Types.TIME -> LocalTime.parse(expected).equals(LocalTime.parse(stored));
                case Types.TIMESTAMP -> timestamp(expected).equals(timestamp(stored));
                case Types.CHAR -> stored.startsWith(expected) && stored.substring(expected.length()).chars().allMatch(c->c==' ');
                default -> false;
            };
        } catch (DateTimeException | IllegalArgumentException e) { return false; }
    }
}
