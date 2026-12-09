package io.github.rivomesh.cdc;

import io.github.rivomesh.api.JdbcTargetMaintenance;

import java.sql.*;

/** Reject side effects outside a reviewed table delta. No automatic dependency rewriting. */
final class RepairDependencies {
    private RepairDependencies(){}
    static void verify(Connection c,TargetProduct product,JdbcTargets.Policy policy,String schema,String name)throws Exception{
        var writer = JdbcTargets.legacyWriter(product);
        boolean catalogNamespace = writer != null && writer.requiresRepairVisibility(product.wireId());
        if (catalogNamespace) writer.requireRepairVisibility(c);
        var maintenance = JdbcTargets.maintenance(product, policy);
        if (maintenance != null) {
            maintenance.lockAndVerifyPlainRelation(c, new JdbcTargetMaintenance.Relation(schema, name));
            return;
        }
        DatabaseMetaData metadata=c.getMetaData();
        try(ResultSet keys=metadata.getImportedKeys(catalogNamespace?schema:c.getCatalog(),catalogNamespace?null:schema,name)){if(keys.next())throw new IllegalStateException("REPAIR_DEPENDENCY_PLAN_REQUIRED");}
        try(ResultSet keys=metadata.getExportedKeys(catalogNamespace?schema:c.getCatalog(),catalogNamespace?null:schema,name)){if(keys.next())throw new IllegalStateException("REPAIR_DEPENDENCY_PLAN_REQUIRED");}
        try(PreparedStatement p=c.prepareStatement("SELECT 1 FROM INFORMATION_SCHEMA.TRIGGERS WHERE EVENT_OBJECT_SCHEMA=? AND EVENT_OBJECT_TABLE=?")){p.setString(1,schema);p.setString(2,name);try(ResultSet rows=p.executeQuery()){if(rows.next())throw new IllegalStateException("REPAIR_DEPENDENCY_PLAN_REQUIRED");}}
    }
}
