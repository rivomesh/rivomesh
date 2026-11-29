package io.github.rivomesh;

import io.github.rivomesh.cdc.Cell;
import io.github.rivomesh.cdc.TableSchema;

import java.math.BigDecimal;
import java.math.RoundingMode;
import java.util.ArrayList;
import java.util.List;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/** Exact arithmetic over bounded physical Oracle NUMBER columns. */
final class OracleVirtualNumbers {
    private static final Pattern NAME=Pattern.compile("[A-Z][A-Z0-9_]{0,29}");
    private static final String OPERAND="\"([A-Z][A-Z0-9_]{0,29})\"";
    private static final Pattern ARITHMETIC=Pattern.compile(OPERAND
            +"\\h*(?:\\*\\h*([1-9][0-9]{0,2})|([-+*])\\h*"+OPERAND+")");

    private static final Pattern SCALED_PAIR=Pattern.compile("\\(\\h*"+OPERAND
            +"\\h*([+-])\\h*"+OPERAND+"\\h*\\)\\h*\\*\\h*([1-9][0-9]{0,2})");

    private OracleVirtualNumbers(){}

    static boolean isVirtual(TableSchema.Column column){
        return "VIRTUAL".equals(column.generationKind);
    }

    static Plan plan(TableSchema table){
        List<Formula> formulas=new ArrayList<>();
        for(int index=0;index<table.columns.size();index++){
            TableSchema.Column generated=table.columns.get(index);
            if(!isVirtual(generated))continue;
            if(!boundedNumber(generated)||!NAME.matcher(generated.name).matches())
                throw invalid("ORACLE_VIRTUAL_TYPE_UNSUPPORTED");
            if(table.primaryKey.contains(generated.name)||table.identityKey.contains(generated.name))
                throw invalid("ORACLE_VIRTUAL_PRIMARY_KEY_UNSUPPORTED");

            String expression=generated.generationExpression;
            if(expression==null||expression.length()>100)throw invalid("ORACLE_VIRTUAL_EXPRESSION_UNSUPPORTED");
            Formula formula=formula(table,index,generated,expression.trim());
            if(formula.requiredScale()>generated.scale||formula.maximum().compareTo(limit(generated))>=0)
                throw invalid("ORACLE_VIRTUAL_PRECISION_UNSUPPORTED");
            formulas.add(formula);
        }
        return new Plan(table.columns.size()-formulas.size(),List.copyOf(formulas));
    }

    private static Formula formula(TableSchema table,int index,TableSchema.Column generated,String expression){
        Matcher pair=SCALED_PAIR.matcher(expression);
        if(pair.matches()){
            return new Formula(index,operand(table,pair.group(1)),operand(table,pair.group(3)),
                    Operation.parse(pair.group(2)),Integer.parseInt(pair.group(4)),generated.scale,generated.nullable);
        }
        Matcher operation=ARITHMETIC.matcher(expression);
        if(!operation.matches())throw invalid("ORACLE_VIRTUAL_EXPRESSION_UNSUPPORTED");
        Operand left=operand(table,operation.group(1));
        if(operation.group(2)!=null)
            return new Formula(index,left,null,Operation.ADD,Integer.parseInt(operation.group(2)),generated.scale,generated.nullable);
        return new Formula(index,left,operand(table,operation.group(4)),
                Operation.parse(operation.group(3)),1,generated.scale,generated.nullable);
    }

    private static Operand operand(TableSchema table,String name){
        int index;
        try{index=table.column(name);}
        catch(IllegalArgumentException missing){throw invalid("ORACLE_VIRTUAL_EXPRESSION_UNSUPPORTED");}
        TableSchema.Column column=table.columns.get(index);
        if(column.generationKind!=null||!boundedNumber(column))
            throw invalid("ORACLE_VIRTUAL_OPERAND_UNSUPPORTED");
        return new Operand(index,column.scale,limit(column));
    }

    private static boolean boundedNumber(TableSchema.Column column){
        return "NUMBER".equals(column.sourceType)&&column.precision>=1&&column.precision<=38
                &&column.scale>=0&&column.scale<=column.precision
                &&column.type==(column.scale==0&&column.precision<=18?TableSchema.Type.INT64:TableSchema.Type.DECIMAL);
    }

    private static BigDecimal limit(TableSchema.Column column){
        return BigDecimal.TEN.pow(column.precision-column.scale);
    }

    record Plan(int physicalColumns,List<Formula> formulas){
        void populate(List<Cell> row){
            for(Formula formula:formulas){
                BigDecimal value=formula.value(row);
                row.set(formula.output,Cell.value(value==null?null:value.toPlainString()));
            }
        }

        void verifySnapshot(List<Cell> row){
            for(Formula formula:formulas){
                BigDecimal expected=formula.value(row);
                String actual=row.get(formula.output).value;
                if(expected==null?actual!=null:actual==null||expected.compareTo(new BigDecimal(actual))!=0)
                    throw invalid("ORACLE_VIRTUAL_SNAPSHOT_MISMATCH");
            }
        }
    }

    private record Operand(int index,int scale,BigDecimal limit){
        BigDecimal maximum(){return limit.subtract(BigDecimal.ONE.movePointLeft(scale));}

        BigDecimal value(List<Cell> row){
            Cell input=row.get(index);
            if(input==null||!input.present)throw invalid("ORACLE_FULL_ROW_IMAGE_REQUIRED");
            if(input.value==null)return null;
            BigDecimal number;
            try{number=new BigDecimal(input.value).setScale(scale,RoundingMode.UNNECESSARY);}
            catch(IllegalArgumentException|ArithmeticException unsupported){throw invalid("ORACLE_VIRTUAL_VALUE_OUT_OF_RANGE");}
            if(number.abs().compareTo(limit)>=0)throw invalid("ORACLE_VIRTUAL_VALUE_OUT_OF_RANGE");
            return number;
        }
    }

    private enum Operation {
        ADD, SUBTRACT, MULTIPLY;

        static Operation parse(String symbol){
            return switch(symbol){
                case "+" -> ADD;
                case "-" -> SUBTRACT;
                case "*" -> MULTIPLY;
                default -> throw invalid("ORACLE_VIRTUAL_EXPRESSION_UNSUPPORTED");
            };
        }
    }

    private record Formula(int output,Operand left,Operand right,Operation operation,int factor,int outputScale,boolean nullable){
        int requiredScale(){
            if(right==null)return left.scale;
            return operation==Operation.MULTIPLY?left.scale+right.scale:Math.max(left.scale,right.scale);
        }

        BigDecimal maximum(){
            BigDecimal magnitude=left.maximum();
            if(right!=null){
                magnitude=operation==Operation.MULTIPLY
                        ? magnitude.multiply(right.maximum()) : magnitude.add(right.maximum());
            }
            return magnitude.multiply(BigDecimal.valueOf(factor));
        }

        BigDecimal value(List<Cell> row){
            BigDecimal first=left.value(row);
            BigDecimal second=right==null?BigDecimal.ZERO:right.value(row);
            if(first==null||second==null){
                if(!nullable)throw invalid("ORACLE_REDO_UNEXPECTED_NULL");
                return null;
            }
            BigDecimal result=switch(operation){
                case ADD -> first.add(second);
                case SUBTRACT -> first.subtract(second);
                case MULTIPLY -> first.multiply(second);
            };
            return result.multiply(BigDecimal.valueOf(factor)).setScale(outputScale,RoundingMode.UNNECESSARY);
        }
    }

    private static IllegalStateException invalid(String code){
        return new IllegalStateException(code);
    }
}
