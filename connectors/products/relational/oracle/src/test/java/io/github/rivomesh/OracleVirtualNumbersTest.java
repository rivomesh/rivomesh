package io.github.rivomesh;

import io.github.rivomesh.cdc.Cell;
import io.github.rivomesh.cdc.Change;
import io.github.rivomesh.cdc.TableSchema;
import org.junit.jupiter.api.Test;

import java.util.List;

import static org.junit.jupiter.api.Assertions.*;

class OracleVirtualNumbersTest {
    private static TableSchema.Column number(String name,int precision){
        TableSchema.Column column=new TableSchema.Column();
        column.name=name;
        column.sourceType="NUMBER";
        column.type=TableSchema.Type.INT64;
        column.precision=precision;
        return column;
    }

    private static TableSchema table(boolean keyless){
        TableSchema schema=new TableSchema();
        schema.database="RIVO_APP";
        schema.name=keyless?"RIVO_VIRTUAL_KEYLESS":"RIVO_VIRTUAL_ROWS";
        schema.id=TableSchema.identity("FREEPDB1",schema.database,schema.name);
        schema.sourceEngine="ORACLE";
        if(!keyless){
            schema.columns.add(number("ID",12));
            schema.primaryKey.add("ID");
        }
        schema.columns.add(number("AMOUNT",12));
        TableSchema.Column derived=number("DERIVED",16);
        derived.generationKind="VIRTUAL";
        derived.generationExpression="\"AMOUNT\"*2";
        schema.columns.add(derived);
        return schema;
    }

    @Test void verifiesNativeFlashbackValueIndependently(){
        OracleVirtualNumbers.Plan plan=OracleVirtualNumbers.plan(table(false));
        plan.verifySnapshot(List.of(Cell.value("1"),Cell.value("-7"),Cell.value("-14")));
        plan.verifySnapshot(List.of(Cell.value("2"),Cell.value(null),Cell.value(null)));
        assertEquals("ORACLE_VIRTUAL_SNAPSHOT_MISMATCH",assertThrows(IllegalStateException.class,()->
                plan.verifySnapshot(List.of(Cell.value("1"),Cell.value("7"),Cell.value("15")))).getMessage());
    }

    private static TableSchema sums(){
        TableSchema schema=table(false);
        schema.columns.add(2,number("ADJUSTMENT",12));
        schema.columns.get(3).generationExpression="\"AMOUNT\" + \"ADJUSTMENT\"";
        TableSchema.Column difference=number("DIFFERENCE",16);
        difference.generationKind="VIRTUAL";
        difference.generationExpression="\"AMOUNT\"-\"ADJUSTMENT\"";
        schema.columns.add(difference);
        return schema;
    }

    @Test void computesSumsAndDifferencesFromEachFullPhysicalImage()throws Exception{
        TableSchema schema=sums();
        String target="\"RIVO_APP\".\"RIVO_VIRTUAL_ROWS\"";
        String redo="update "+target+" set \"AMOUNT\"='-8',\"ADJUSTMENT\"='4'"
                +" where \"ID\"='1' and \"AMOUNT\"='7' and \"ADJUSTMENT\"='-2'";
        String undo="update "+target+" set \"AMOUNT\"='7',\"ADJUSTMENT\"='-2'"
                +" where \"ID\"='1' and \"AMOUNT\"='-8' and \"ADJUSTMENT\"='4'";
        Change change=OracleRedoDml.decode(schema,"UPDATE",redo,undo);
        assertEquals(List.of("1","7","-2","5","9"),change.before.stream().map(cell->cell.value).toList());
        assertEquals(List.of("1","-8","4","-4","-12"),change.after.stream().map(cell->cell.value).toList());
        var plan=OracleVirtualNumbers.plan(schema);
        plan.verifySnapshot(List.of(Cell.value("1"),Cell.value(null),Cell.value("2"),Cell.value(null),Cell.value(null)));
        plan.verifySnapshot(List.of(Cell.value("1"),Cell.value("2"),Cell.value(null),Cell.value(null),Cell.value(null)));
        plan.verifySnapshot(List.of(Cell.value("1"),Cell.value("999999999999"),Cell.value("999999999999"),
                Cell.value("1999999999998"),Cell.value("0")));
    }

    @Test void checksGroupedArithmeticAcrossBothInputDomains(){
        var schema=sums();
        var sum=schema.columns.get(3);
        sum.generationExpression="(\"AMOUNT\"+\"ADJUSTMENT\")*3";
        var difference=schema.columns.get(4);
        difference.generationExpression="(\"AMOUNT\" - \"ADJUSTMENT\") * 9";
        var plan=OracleVirtualNumbers.plan(schema);
        plan.verifySnapshot(List.of(Cell.value("1"),Cell.value("-8"),Cell.value("4"),Cell.value("-12"),Cell.value("-108")));
        plan.verifySnapshot(List.of(Cell.value("1"),Cell.value("999999999999"),Cell.value("999999999999"),
                Cell.value("5999999999994"),Cell.value("0")));
        plan.verifySnapshot(List.of(Cell.value("1"),Cell.value(null),Cell.value("4"),Cell.value(null),Cell.value(null)));
        sum.precision=12;
        assertEquals("ORACLE_VIRTUAL_PRECISION_UNSUPPORTED",assertThrows(IllegalStateException.class,
                ()->OracleVirtualNumbers.plan(schema)).getMessage());
    }

    @Test void multipliesTwoPhysicalColumnsWithinDeclaredPrecision(){
        var schema=sums();
        schema.columns.get(1).precision=9;
        schema.columns.get(2).precision=9;
        var product=schema.columns.get(3);
        product.precision=18;
        product.generationExpression="\"AMOUNT\"*\"ADJUSTMENT\"";
        var plan=OracleVirtualNumbers.plan(schema);
        plan.verifySnapshot(List.of(Cell.value("1"),Cell.value("999999999"),Cell.value("-999999999"),
                Cell.value("-999999998000000001"),Cell.value("1999999998")));
        plan.verifySnapshot(List.of(Cell.value("1"),Cell.value(null),Cell.value("4"),Cell.value(null),Cell.value(null)));
        product.precision=17;
        assertEquals("ORACLE_VIRTUAL_PRECISION_UNSUPPORTED",assertThrows(IllegalStateException.class,
                ()->OracleVirtualNumbers.plan(schema)).getMessage());
    }

    @Test void preservesDecimalProductsAndSumsInEachImage() throws Exception {
        TableSchema schema=table(false);
        var amount=schema.columns.get(1);
        amount.type=TableSchema.Type.DECIMAL;
        amount.precision=8;
        amount.scale=2;
        var adjustment=number("ADJUSTMENT",7);
        adjustment.type=TableSchema.Type.DECIMAL;
        adjustment.scale=3;
        schema.columns.add(2,adjustment);
        var product=schema.columns.get(3);
        product.type=TableSchema.Type.DECIMAL;
        product.precision=15;
        product.scale=5;
        product.generationExpression="\"AMOUNT\"*\"ADJUSTMENT\"";
        var sum=number("SUM_VALUE",11);
        sum.type=TableSchema.Type.DECIMAL;
        sum.scale=3;
        sum.generationKind="VIRTUAL";
        sum.generationExpression="(\"AMOUNT\"+\"ADJUSTMENT\")*3";
        schema.columns.add(sum);

        OracleVirtualNumbers.plan(schema).verifySnapshot(List.of(Cell.value("1"),Cell.value("0.1"),
                Cell.value("-1.005"),Cell.value("-0.1005"),Cell.value("-2.715")));
        String target="\"RIVO_APP\".\"RIVO_VIRTUAL_ROWS\"";
        String redo="update "+target+" set \"AMOUNT\"='-8.12',\"ADJUSTMENT\"='4.005'"
                +" where \"ID\"='1' and \"AMOUNT\"='0.1' and \"ADJUSTMENT\"='-1.005'";
        String undo="update "+target+" set \"AMOUNT\"='0.1',\"ADJUSTMENT\"='-1.005'"
                +" where \"ID\"='1' and \"AMOUNT\"='-8.12' and \"ADJUSTMENT\"='4.005'";
        Change change=OracleRedoDml.decode(schema,"UPDATE",redo,undo);
        assertEquals(List.of("1","0.10","-1.005","-0.10050","-2.715"),change.before.stream().map(cell->cell.value).toList());
        assertEquals(List.of("1","-8.12","4.005","-32.52060","-12.345"),change.after.stream().map(cell->cell.value).toList());
        product.scale=4;
        assertEquals("ORACLE_VIRTUAL_PRECISION_UNSUPPORTED",assertThrows(IllegalStateException.class,
                ()->OracleVirtualNumbers.plan(schema)).getMessage());
        product.scale=5;
        product.precision=14;
        assertEquals("ORACLE_VIRTUAL_PRECISION_UNSUPPORTED",assertThrows(IllegalStateException.class,
                ()->OracleVirtualNumbers.plan(schema)).getMessage());
    }

    @Test void requiresBothOperandsAndPrecisionForBothInputDomains()throws Exception{
        TableSchema schema=sums();
        String target="\"RIVO_APP\".\"RIVO_VIRTUAL_ROWS\"";
        String redo="insert into "+target+" (\"ID\",\"AMOUNT\") values ('1','2')";
        String undo="delete from "+target+" where \"ID\"='1' and \"AMOUNT\"='2'";
        assertEquals("ORACLE_FULL_ROW_IMAGE_REQUIRED",assertThrows(IllegalStateException.class,()->
                OracleRedoDml.decode(schema,"INSERT",redo,undo)).getMessage());
        schema.columns.get(4).precision=12;
        assertEquals("ORACLE_VIRTUAL_PRECISION_UNSUPPORTED",assertThrows(IllegalStateException.class,()->
                OracleVirtualNumbers.plan(schema)).getMessage());
        schema.columns.get(4).precision=16;
        schema.columns.get(2).generationKind="STORED";
        assertEquals("ORACLE_VIRTUAL_OPERAND_UNSUPPORTED",assertThrows(IllegalStateException.class,()->
                OracleVirtualNumbers.plan(schema)).getMessage());
    }

    @Test void acceptsNullAndRejectsTruncatedPhysicalImages()throws Exception{
        TableSchema schema=table(false);
        String target="\"RIVO_APP\".\"RIVO_VIRTUAL_ROWS\"";
        String redo="insert into "+target+" (\"ID\",\"AMOUNT\") values ('2',NULL)";
        String undo="delete from "+target+" where \"ID\"='2' and \"AMOUNT\" IS NULL";
        Change event=OracleRedoDml.decode(schema,"INSERT",redo,undo);
        assertTrue(event.after.get(2).present);
        assertNull(event.after.get(2).value);
        assertEquals("ORACLE_FULL_ROW_IMAGE_REQUIRED",assertThrows(IllegalStateException.class,()->
                OracleRedoDml.decode(schema,"INSERT",redo.replace(",\"AMOUNT\"","").replace(",NULL",""),
                        undo.replace(" and \"AMOUNT\" IS NULL",""))).getMessage());
    }

    @Test void validatesPrecisionBeforeEvaluationAndRefusesInvalidOperands(){
        TableSchema schema=table(false);
        schema.columns.get(2).precision=13;
        OracleVirtualNumbers.Plan plan=OracleVirtualNumbers.plan(schema);
        plan.verifySnapshot(List.of(Cell.value("1"),Cell.value("999999999999"),Cell.value("1999999999998")));
        plan.verifySnapshot(List.of(Cell.value("1"),Cell.value("-999999999999"),Cell.value("-1999999999998")));
        assertEquals("ORACLE_VIRTUAL_VALUE_OUT_OF_RANGE",assertThrows(IllegalStateException.class,()->
                plan.verifySnapshot(List.of(Cell.value("1"),Cell.value("9223372036854775807"),Cell.value("0")))).getMessage());
        assertEquals("ORACLE_VIRTUAL_VALUE_OUT_OF_RANGE",assertThrows(IllegalStateException.class,()->
                plan.verifySnapshot(List.of(Cell.value("1"),Cell.value("1000000000000"),Cell.value("0")))).getMessage());
        schema.columns.get(2).precision=12;
        assertEquals("ORACLE_VIRTUAL_PRECISION_UNSUPPORTED",assertThrows(IllegalStateException.class,()->
                OracleVirtualNumbers.plan(schema)).getMessage());
        schema.columns.get(1).precision=18;
        schema.columns.get(2).precision=18;
        assertEquals("ORACLE_VIRTUAL_PRECISION_UNSUPPORTED",assertThrows(IllegalStateException.class,()->
                OracleVirtualNumbers.plan(schema)).getMessage());
    }

    @Test void neverTreatsUnexpectedVirtualLiteralAsAStoredColumn()throws Exception{
        TableSchema schema=table(false);
        String target="\"RIVO_APP\".\"RIVO_VIRTUAL_ROWS\"";
        String redo="insert into "+target+" (\"ID\",\"AMOUNT\",\"DERIVED\") values ('2','3','6')";
        String undo="delete from "+target+" where \"ID\"='2' and \"AMOUNT\"='3'";
        assertEquals("ORACLE_FULL_ROW_IMAGE_REQUIRED",assertThrows(IllegalStateException.class,()->
                OracleRedoDml.decode(schema,"INSERT",redo,undo)).getMessage());
    }

    @Test void refusesFunctionsQualifiedAndAmbiguousIdentifiers(){
        TableSchema schema=table(false);
        TableSchema.Column derived=schema.columns.get(2);
        for(String expression:List.of("ABS(\"AMOUNT\")","\"RIVO_VIRTUAL_ROWS\".\"AMOUNT\"*2",
                "\"Amount\"*2","\"AMOUNT\"*2+1","2*\"AMOUNT\"","\"AMOUNT\"*02")){
            derived.generationExpression=expression;
            assertEquals("ORACLE_VIRTUAL_EXPRESSION_UNSUPPORTED",assertThrows(IllegalStateException.class,()->
                    OracleVirtualNumbers.plan(schema)).getMessage(),expression);
        }
        derived.generationExpression="\"DERIVED\"*2";
        assertEquals("ORACLE_VIRTUAL_OPERAND_UNSUPPORTED",assertThrows(IllegalStateException.class,()->
                OracleVirtualNumbers.plan(schema)).getMessage());
        derived.generationExpression="\"AMOUNT\"*2";
        schema.primaryKey.add("DERIVED");
        assertEquals("ORACLE_VIRTUAL_PRIMARY_KEY_UNSUPPORTED",assertThrows(IllegalStateException.class,()->
                OracleVirtualNumbers.plan(schema)).getMessage());
    }

}
