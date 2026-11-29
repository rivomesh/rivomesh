package io.github.rivomesh;

import io.github.rivomesh.api.SourcePosition;
import io.github.rivomesh.cdc.Codec;
import io.github.rivomesh.cdc.OracleDdlEvidence;
import io.github.rivomesh.cdc.TableSchema;
import org.junit.jupiter.api.Test;

import java.math.BigInteger;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.*;

class OracleArchiveDdlEvidenceTest {
    private static final String GUID = "1234567890ABCDEF1234567890ABCDEF";

    private final SourcePosition checkpoint = new SourcePosition(1, "ORACLE", "fixture",
            Map.of("scn","100","archiveStartScn","80","pdbGuid",GUID,"pdbUid","42"));
    private final OracleArchiveWindow.Coverage range =
            new OracleArchiveWindow.Coverage(BigInteger.valueOf(80),BigInteger.valueOf(120));

    @Test void keepsOnlyBoundedFingerprintsOfTheObservedRow() {
        String ddl = "ALTER TABLE RIVO_APP.RIVO_ORDERS ADD EXTRA NUMBER(12)";
        OracleDdlEvidence row = OracleArchiveRead.ddlEvidence(checkpoint,range,GUID,"42","0","0","0",
                "110"," 0x000005.00000010.0010 ","0","USER DDL (PlSql=0 RecDep=0)",ddl);
        assertNotNull(row);
        assertEquals("0x000005.00000010.0010",row.recordSetId());
        assertEquals("110",row.eventScn());
        assertEquals("120",row.archiveEndScnExclusive());
        assertEquals(OracleDdlEvidence.Kind.USER_DDL,row.kind());
        assertEquals(Codec.sha256(ddl),row.decodedSqlSha256());
        assertEquals(row,OracleArchiveRead.ddlEvidence(checkpoint,range,GUID,"42","0","0","0",
                "110"," 0x000005.00000010.0010 ","0","USER DDL",ddl));
        assertFalse(Codec.encode(row).contains("ALTER TABLE"));
        assertFalse(Codec.encode(row).contains(GUID));
    }

    @Test void refusesIncompleteWrongPdbAndOutOfRangeEvidence() {
        assertNull(OracleArchiveRead.ddlEvidence(checkpoint,range,GUID,"43","0","0","0",
                "110","0x000005.00000010.0010","0","USER DDL","ADD"));
        assertNull(OracleArchiveRead.ddlEvidence(checkpoint,range,null,null,"0","0","0",
                "110","0x000005.00000010.0010","0","USER DDL","ADD"));
        assertNull(OracleArchiveRead.ddlEvidence(checkpoint,range,GUID,"42","1","0","0",
                "110","0x000005.00000010.0010","0","USER DDL","ADD"));
        assertNull(OracleArchiveRead.ddlEvidence(checkpoint,range,GUID,"42","0","2","0",
                "110","0x000005.00000010.0010","0","USER DDL","ADD"));
        assertNull(OracleArchiveRead.ddlEvidence(checkpoint,range,GUID,"42","0","0","0",
                "120","0x000005.00000010.0010","0","USER DDL","ADD"));
        assertNull(OracleArchiveRead.ddlEvidence(checkpoint,range,GUID,"42","0","0","0",
                "110","0x000005.00000010.0010",null,"USER DDL","ADD"));
        assertNull(OracleArchiveRead.ddlEvidence(checkpoint,range,GUID,"42","0","0","0",
                "110","0x000005.00000010.0010","0",null,"ADD"));
        assertNull(OracleArchiveRead.ddlEvidence(checkpoint,range,GUID,"42","0","0","0",
                "110","0x000005.00000010.0010","0","USER DDL (PlSql=1 RecDep=0)","ADD"));
    }

    @Test void classifiesOnlyExactNullableScalarAdditions() {
        var tables=Map.of("APP.ORDERS",new TableSchema());
        String prefix="ALTER TABLE APP.ORDERS ADD EXTRA ";
        var date=OracleArchiveRead.nullableColumnAddition(prefix+"DATE;",tables);
        var raw=OracleArchiveRead.nullableColumnAddition(prefix+"RAW ( 16 )",tables);
        var number=OracleArchiveRead.nullableColumnAddition(prefix+"NUMBER(12,3)",tables);
        assertEquals("DATE",date.declaration());
        assertEquals("RAW(16)",raw.declaration());
        assertEquals(12,number.precision());
        assertEquals(3,number.scale());
        assertNull(number.declaration());

        var column=new TableSchema.Column();
        column.name="EXTRA";
        column.sourceType="RAW";
        column.type=TableSchema.Type.BYTES;
        column.nullable=true;
        column.length=16;
        assertTrue(raw.matches(column));
        column.length=17;
        assertFalse(raw.matches(column));
        column.length=16;
        column.nullable=false;
        assertFalse(raw.matches(column));

        for(String unapproved:new String[]{"RAW(2001)","DATE DEFAULT SYSDATE","DATE NOT NULL",
                "DATE; DROP TABLE APP.ORDERS","TIMESTAMP(6)","NUMBER(3,4)","RAW(8), OTHER DATE"})
            assertNull(OracleArchiveRead.nullableColumnAddition(prefix+unapproved,tables),unapproved);
        assertNull(OracleArchiveRead.nullableColumnAddition("ALTER TABLE OTHER.ORDERS ADD EXTRA DATE",tables));
    }
}
