package io.github.rivomesh;

import org.junit.jupiter.api.Test;
import static org.junit.jupiter.api.Assertions.*;

class ConversionTest {
    @Test void identifierQuotingCannotChangeTheSqlStructure() {
        assertEquals("\"a\"\";drop schema x;--\"", Sql.pg("a\";drop schema x;--"));
        assertEquals("`a``b`", Sql.quoteCatalogIdentifier("MYSQL", "a`b"));
        assertThrows(IllegalArgumentException.class, () -> Sql.pg(new String(new char[64]).replace('\0', 'a')));
    }
}
