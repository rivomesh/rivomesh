package io.github.rivomesh.cdc;

/** Native receipt table access used by the offline migration coordinator. */
public interface AnalyticalReceiptTable extends AutoCloseable {
    boolean hasReceiptRoot() throws Exception;
    String verifyReceiptRoot(String progress, String expectedIdentity) throws Exception;
    void renameReceiptRoot(boolean destinationLegacy) throws Exception;

    static String legacyDataName(String name) {
        return "rm3_" + name.substring("rm_".length());
    }
}
