package io.github.rivomesh;

import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.*;

class RedisPipelineConfigTest {
    @Test void requiresAnExplicitStreamAndDirectEndpoint() {
        var task = new PipelineConfigTest().config();
        var target = task.targets.getFirst();
        target.setProductId("REDIS_STREAMS");
        target.url = "redis://redis:6379/0";
        target.username = null;
        target.messaging = new PipelineConfig.Messaging();
        assertThrows(IllegalArgumentException.class, task::validate);
        target.messaging.stream = "sales.events";
        task.validate();

        String fingerprint = task.fingerprint();
        target.password = "rotated";
        assertEquals(fingerprint, task.fingerprint());
        target.messaging.replicas = 2;
        assertNotEquals(fingerprint, task.fingerprint());
        target.messaging.replicas = 1;
        target.messaging.stream = "other.events";
        assertNotEquals(fingerprint, task.fingerprint());

        target.messaging.endpoints.add("redis://independent:6379/0");
        assertThrows(IllegalArgumentException.class, task::validate);
        target.messaging.endpoints.clear();
        target.url = "redis://redis:6379/not-a-database";
        assertThrows(IllegalArgumentException.class, task::validate);
    }
}
