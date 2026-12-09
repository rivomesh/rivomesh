package io.github.rivomesh.platform;

import com.fasterxml.jackson.databind.PropertyNamingStrategies;
import io.github.rivomesh.LegacyJdbcOperations;
import io.github.rivomesh.MessageRecoveryV1;

final class TaskPropertyNames extends PropertyNamingStrategies.NamingBase {
    private static final MessageRecoveryV1.PropertyNames MESSAGE_NAMES = new MessageRecoveryV1.PropertyNames();

    @Override public String translate(String name) {
        return LegacyJdbcOperations.property(MESSAGE_NAMES.translate(name));
    }
}
