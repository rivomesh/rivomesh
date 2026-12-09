package io.github.rivomesh.cdc;

/** Destination family is independent of its JDBC, confirmed-event, or batch transport. */
public enum TargetProduct {
    LEGACY_CATALOG_PRIMARY,LEGACY_CATALOG_VARIANT,LEGACY_SESSION_WRITER,PROVIDED_JDBC,LEGACY_NATIVE_CATALOG,LEGACY_COMPATIBLE_PG_CATALOG,LEGACY_PROFILED_NATIVE_CATALOG,LEGACY_JDBC,LEGACY_EMBEDDED,PROVIDED_LEGACY_MESSAGE,PG_MPP,PROVIDED_STATEFUL,PROVIDED_MESSAGE,PROVIDED_FILE,PROVIDED_NATIVE,PROVIDED_CATALOG,PROVIDED_ANALYTICAL;
    @com.fasterxml.jackson.annotation.JsonCreator
    public static TargetProduct fromName(String name) {
        String product = canonicalName(name);
        var compatibility = JdbcTargetV1.product(product);
        if (compatibility != null) return compatibility.type();
        if (product != null && JdbcTargetV1.runtimeType(product) != null)
            throw new IllegalArgumentException("TARGET_PRODUCT_INVALID");
        if (AnalyticalConnectionV1.uses(product, AnalyticalConnectionV1.Transport.PG_MPP)) return PG_MPP;
        if (JdbcVendorProfiles.legacy(product)) return LEGACY_JDBC;
        var family = LegacyJdbcFamilies.engine(product);
        if (family != null) return family;
        if (legacyFamilyEngineName(product)) throw new IllegalArgumentException("TARGET_PRODUCT_INVALID");
        if (PG_MPP.name().equals(product) || LEGACY_JDBC.name().equals(product)) throw new IllegalArgumentException("TARGET_PRODUCT_INVALID");
        return valueOf(product);
    }

    @com.fasterxml.jackson.annotation.JsonValue
    public String wireId() {
        var compatibility = JdbcTargetV1.runtimeType(name());
        return compatibility == null ? LegacyJdbcFamilies.wireName(this) : compatibility.product();
    }

    @Override public String toString() { return wireId(); }

    public static String canonicalName(String name) { return JdbcTargetV1.canonicalName(name); }

    public boolean nativeCompatibilityCatalog() {
        var profile = JdbcTargetV1.runtimeType(name());
        return profile != null && profile.catalogCompatibilityFamily();
    }
    public boolean requiresEndpointProfile(){
        var profile = JdbcTargetV1.runtimeType(name());
        return profile != null && profile.legacyEndpoint();
    }
    public String fingerprintProduct(){
        var profile = JdbcTargetV1.runtimeType(name());
        return profile != null && profile.fingerprintProduct() != null ? profile.fingerprintProduct() : wireId();
    }
    public String legacyDriver() {
        var profile = JdbcTargetV1.runtimeType(name());
        return profile == null ? null : profile.legacyDriver();
    }
    public boolean requiresLegacyIncrementalReceipt() {
        var profile = JdbcTargetV1.runtimeType(name());
        return profile != null && profile.requiresLegacyIncrementalReceipt();
    }
    public boolean probesLegacyPairing() {
        var profile = JdbcTargetV1.runtimeType(name());
        return profile != null && profile.probesLegacyPairing();
    }
    public boolean legacyIncrementalBaseline(){
        var profile = JdbcTargetV1.runtimeType(name());
        return profile != null && profile.incrementalBaseline();
    }
    public static boolean legacyJdbcAlias(String product) {
        var engine = LegacyJdbcFamilies.engine(product);
        return engine != null && !engine.wireId().equals(product);
    }

    public static boolean hasCatalogWriter(String product) {
        return LegacyJdbcFamilies.writer(LegacyJdbcFamilies.engine(product)) != null;
    }

    public boolean catalogWriter() { return LegacyJdbcFamilies.writer(this) != null; }
    public static boolean legacyFamilyEngineName(String name) {
        return LEGACY_CATALOG_PRIMARY.name().equals(name) || LEGACY_CATALOG_VARIANT.name().equals(name)
                || LEGACY_SESSION_WRITER.name().equals(name) || LegacyJdbcFamilies.internalWireName(name);
    }
    public boolean legacyCatalogVariant() { return this == LEGACY_CATALOG_VARIANT; }
    public boolean usesProductSessionWriter() { return this == LEGACY_SESSION_WRITER; }
    public boolean storesLegacyProductId() { return legacyJdbc() || legacyCatalogVariant() || usesProductSessionWriter(); }
    public boolean genericJdbcProduct() { return storesLegacyProductId() || mppCatalog(); }
    public boolean legacyJdbc(){return this == LEGACY_JDBC;}
    public boolean mppCatalog(){return this == PG_MPP;}
    public boolean materialized(){return this==PROVIDED_ANALYTICAL||this==PROVIDED_CATALOG;}
    public boolean messaging(){return this==PROVIDED_LEGACY_MESSAGE||this==PROVIDED_MESSAGE;}
    public boolean nativeSnapshot(){return this==PROVIDED_NATIVE;}
    public boolean jdbcSink(){return !messaging()&&!materialized()&&this!=PROVIDED_STATEFUL&&!nativeSnapshot()&&this!=PROVIDED_FILE;}
}
