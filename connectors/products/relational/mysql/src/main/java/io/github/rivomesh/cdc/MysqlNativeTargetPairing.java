package io.github.rivomesh.cdc;

import io.github.rivomesh.MysqlFidelity;
import io.github.rivomesh.api.ConversionPlan;
import io.github.rivomesh.api.FidelityProvider.Binding;
import io.github.rivomesh.api.JdbcTargetPairing;
import io.github.rivomesh.api.TargetPreflightAdvisor;

import io.github.rivomesh.api.FidelityProvider.Description;
import java.util.List;
import java.util.Optional;

public final class MysqlNativeTargetPairing extends MysqlScalarPairing implements JdbcTargetPairing.NativePlan {
    @Override public String sourceProduct() { return "MYSQL"; }
    @Override public String fidelityProfile() { return "mysql-scalar-v2"; }

    @Override public Optional<Binding> bind(TargetPreflightAdvisor.Task task, TargetPreflightAdvisor.Target target,
                                            List<ConversionPlan> plans) {
        return MysqlFidelity.bind(this,task,target,plans);
    }

    @Override public void prepareSession(java.sql.Connection db, Description verified) throws java.sql.SQLException {
        MysqlFidelity.prepareSession(db,verified);
    }

    @Override public JdbcTargetPairing.PhysicalTable physicalTable(Description verified, ConversionPlan conversion) {
        return MysqlFidelity.physicalTable(verified,conversion);
    }
}
