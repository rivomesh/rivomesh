package io.github.rivomesh.api;

/**
 * Protocol boundaries advance independently from task YAML and from each other.
 * Legacy capture transactions and target checkpoints are implicit V1 on disk.
 */
public enum ConnectorProtocol {
    SPI(1, "CONNECTOR_SPI_VERSION_UNSUPPORTED"),
    SOURCE_POSITION(1, "SOURCE_POSITION_VERSION_UNSUPPORTED"),
    CAPTURE_TRANSACTION(1, "CAPTURE_TRANSACTION_VERSION_UNSUPPORTED"),
    MESSAGE_EVENT(1, "MESSAGE_EVENT_VERSION_UNSUPPORTED"),
    TARGET_RECEIPT(1, "TARGET_RECEIPT_VERSION_UNSUPPORTED"),
    CONVERSION_PLAN(1, "CONVERSION_PLAN_VERSION_UNSUPPORTED");

    private final int version;
    private final String unsupportedCode;

    ConnectorProtocol(int version, String unsupportedCode) {
        this.version = version;
        this.unsupportedCode = unsupportedCode;
    }

    public int version() {
        return version;
    }

    public boolean supports(int supplied) {
        return version == supplied;
    }

    public void requireSupported(int supplied) {
        if (!supports(supplied)) throw new IllegalArgumentException(unsupportedCode);
    }
}
