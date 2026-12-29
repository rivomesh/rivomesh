package io.github.rivomesh.cdc;

public final class MysqlNativeTargetPairing extends MysqlScalarPairing {
    @Override public String sourceProduct() { return "MYSQL"; }
}
