package io.github.rivomesh.platform;

import io.github.rivomesh.api.JdbcWorkspaceProvider.CompletionProfile;
import io.github.rivomesh.platform.ConnectionFormProfile.LoginFields;
import org.junit.jupiter.api.Test;

import java.util.List;

import static io.github.rivomesh.platform.ConnectionFormProfile.Authentication.*;
import static org.junit.jupiter.api.Assertions.*;

class WorkspaceProfileTest {
    @Test void authenticationSnapshots() {
        assertEquals(new LoginFields(1, false, false, false, false), LoginFields.forMode(NONE));
        assertEquals(new LoginFields(1, false, true, false, false), LoginFields.forMode(TOKEN));
        assertEquals(new LoginFields(1, true, true, true, false), LoginFields.forMode(SASL));
        assertEquals(new LoginFields(1, true, true, false, true), LoginFields.forMode(ACCESS_KEY_PAIR));
        assertEquals(new LoginFields(1, true, true, false, false), LoginFields.forMode(PASSWORD));
    }

    @Test void completionIsBoundedAndDeclarative() {
        for (String quote : List.of("\"", "`", "[")) {
            var profile = new CompletionProfile(1, quote, List.of("GROUP BY"), List.of("COUNT"));
            assertEquals(quote, profile.identifierQuote());
        }
        assertThrows(IllegalArgumentException.class,
                () -> new CompletionProfile(1, "'", List.of(), List.of()));
        assertThrows(IllegalArgumentException.class,
                () -> new CompletionProfile(1, "[", List.of(), List.of("CALL();")));
        assertThrows(IllegalArgumentException.class,
                () -> new CompletionProfile(1, "[", java.util.Collections.nCopies(513, "SELECT"), List.of()));
    }
}
