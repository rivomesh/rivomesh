package io.github.rivomesh.platform;

import io.github.rivomesh.Model;

import java.nio.file.Path;
import java.sql.Connection;
import java.util.NoSuchElementException;
import java.util.function.Supplier;

/** Bound only by a global JDBC controller. All operations run under the IAM and task authority locks. */
record JdbcTenantDrain(PlatformConfig config, GlobalTaskStore tasks, AgentDirectory agents,
                       DurableCommands commands, Supplier<ControlStore.Lease> lease, String directory) {
    private record Receipt(TenantDrain.Proof proof, String taskRevision, String configuration, String directory) {}

    private static TaskService.Conflict blocked() {
        return new TaskService.Conflict("TENANT_REMOTE_DRAIN_REQUIRED");
    }

    private GlobalTaskStore.Record task(Connection c, String tenant, String id) throws Exception {
        GlobalTaskStore.Record record;
        try {
            record = tasks.record(c,id);
        } catch (NoSuchElementException missing) {
            throw blocked();
        }
        var allowed = config.cluster.tenantNodes.get(record.owner);
        if (allowed == null || !allowed.contains("*") && !allowed.contains(tenant)
                || !record.configurationVersion.equals(record.activeConfigurationVersion)) throw blocked();
        // A transferred writer needs a separate cut proof, including after projection.
        tasks.preparations().requireUnreserved(c,id);
        commands.retainExisting(c,record);
        return record;
    }

    private String fingerprint(Connection c, AccountDirectory.State state, String tenant, GlobalTaskStore.Record record) throws Exception {
        var definition = TaskDefinition.parse(tasks.activeYaml(c,record),Path.of(config.tasksDirectory),
                Path.of(config.dataDirectory),record.owner);
        if (!record.id.equals(definition.jobId)) throw blocked();
        var bindings = definition.pipeline.connectionBindings;
        if (bindings != null) {
            var owners = new TenantOwnership(state.tenantOwners);
            for (String id : bindings.findValuesAsText("id"))
                if (!owners.owns(tenant,TenantOwnership.Kind.CONNECTION,id)) throw blocked();
        }
        return definition.fingerprint();
    }

    private static boolean stopped(String status) {
        return "STOPPED".equals(status) || "PAUSED".equals(status);
    }

    private String scope(String tenant, String id) {
        return "tenant-stop/"+tasks.identity+"/"+tenant+"/"+id;
    }

    private Receipt receipt(Connection c, String tenant, String id) throws Exception {
        var db = tasks.database();
        try (var q = db.prepare(c,"SELECT envelope FROM "+db.table("tenant_stop")
                +" WHERE cluster_id=? AND tenant_id=? AND task_id=?",config.cluster.id,tenant,id);
             var rows = q.executeQuery()) {
            if (!rows.next()) return null;
            return Model.JSON.readValue(tasks.commandCipher().open(scope(tenant,id),rows.getString(1)),Receipt.class);
        }
    }

    private Receipt verify(Connection c, AccountDirectory.State state, String tenant, String id,
                           TenantDrain.Proof proof) throws Exception {
        var policy = state.tenants.get(tenant);
        if (policy == null || policy.status() != TenantDirectory.Status.SUSPENDED || proof == null
                || !tenant.equals(proof.tenant()) || !id.equals(proof.task()) || policy.version() != proof.version()
                || proof.checkpoint() == null || !proof.checkpoint().matches("[0-9a-f]{64}")
                || proof.revision() == null || !proof.revision().matches("[0-9a-f]{8}-(?:[0-9a-f]{4}-){3}[0-9a-f]{12}")) throw blocked();
        var task = task(c,tenant,id);
        if (!task.owner.equals(proof.node()) || commands.hasUnresolved(c,id)
                || !fingerprint(c,state,tenant,task).equals(proof.fingerprint())) throw blocked();
        var owner = agents.owner(c,task.owner,task.directory);
        if (!"HEALTHY".equals(owner.state) || proof.epoch() != owner.epoch
                || !owner.incarnation.equals(proof.incarnation())) throw blocked();
        // The owner row remains locked while comparing the heartbeat from the same generation.
        var db = tasks.database();
        try (var q = db.prepare(c,"SELECT observation FROM "+db.table("node_task")
                +" WHERE cluster_id=? AND node_id=? AND node_epoch=? AND task_id=?",
                config.cluster.id,owner.node,owner.epoch,id); var rows = q.executeQuery()) {
            if (!rows.next()) throw blocked();
            var observed = Model.JSON.readValue(rows.getString(1),ControlStore.Task.class);
            if (!id.equals(observed.id) || !proof.revision().equals(observed.revision)
                    || !stopped(observed.desired) || !stopped(observed.workerState)) throw blocked();
        }
        return new Receipt(proof,task.revision,task.configurationVersion,owner.directory);
    }

    void check(Connection c, AccountDirectory.State state, String tenant, boolean suspending) throws Exception {
        tasks.service(c,(tx,current)-> {
            if (!state.revision.equals(current.revision)) throw blocked();
            for (String id : TenantDrain.tasks(current,tenant)) {
                if (suspending) {
                    fingerprint(tx,current,tenant,task(tx,tenant,id));
                } else {
                    var saved = receipt(tx,tenant,id);
                    if (saved == null || !saved.equals(verify(tx,current,tenant,id,saved.proof()))) throw blocked();
                }
            }
            return null;
        });
    }

    void acknowledge(TenantDrain.Proof proof) throws Exception {
        if (!config.cluster.nodeId.equals(proof.node())) throw blocked();
        var currentLease = lease.get();
        tasks.service((c,state)-> {
            String tenant = proof.tenant(), id = proof.task();
            if (!tenant.equals(TenantExecution.owner(state,id))) throw blocked();
            var next = verify(c,state,tenant,id,proof);
            agents.require(c,currentLease,directory);
            if (!directory.equals(next.directory())) throw blocked();
            var prior = receipt(c,tenant,id);
            if (next.equals(prior)) return null;
            var db = tasks.database();
            String envelope = tasks.commandCipher().seal(scope(tenant,id),Model.JSON.writeValueAsString(next));
            if (prior == null)
                db.update(c,"INSERT INTO "+db.table("tenant_stop")+" (cluster_id,tenant_id,task_id,envelope) VALUES (?,?,?,?)",
                        config.cluster.id,tenant,id,envelope);
            else
                db.update(c,"UPDATE "+db.table("tenant_stop")+" SET envelope=? WHERE cluster_id=? AND tenant_id=? AND task_id=?",
                        envelope,config.cluster.id,tenant,id);
            db.update(c,"DELETE FROM "+db.table("tenant_run")+" WHERE cluster_id=? AND tenant_id=? AND task_id=?",
                    config.cluster.id,tenant,id);
            return null;
        });
    }
}
