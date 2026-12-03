package io.github.rivomesh.cdc;

/** Preserve the complete native array literal, including dimensions and SQL null elements. */
public final class GaussDbTextArray {
    public static final String SOURCE_TYPE = "GAUSSDB_TEXT_ARRAY";

    private GaussDbTextArray() {}

    static boolean nativeTarget(TargetProduct product, TableSchema.Column column) {
        return SOURCE_TYPE.equals(column.sourceType)
                && (product == TargetProduct.POSTGRESQL || product == TargetProduct.OPENGAUSS
                    || product == TargetProduct.GAUSS);
    }
}
