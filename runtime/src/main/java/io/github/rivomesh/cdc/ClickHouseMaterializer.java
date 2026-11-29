package io.github.rivomesh.cdc;

import com.fasterxml.jackson.databind.JsonNode;
import java.math.BigInteger;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.util.*;

/** Native versioned rows with confirmed batch receipts, sharing the publication checkpoint protocol. */
public final class ClickHouseMaterializer implements ConfirmedPublisher, AnalyticalReceiptMigration.ReceiptTable {
    public record BackupBaseline(String database, String table) {
        public BackupBaseline { ClickHouseExistingBaseline.checkNames(database, table); }
    }
    public static final class Settings {
        public ClickHouseHttpClient.Settings http;
        public String metadataDatabase=JdbcSink.DEFAULT_METADATA_NAMESPACE,pipelineId,subscriptionId,generation,fingerprint;
        public Map<String,String> mappings=new TreeMap<>();
        public TableRouting routing;
        public boolean autoCreate=true;
        public BackupBaseline backupBaseline;
        public ClickHouseIndexPlan.Mode secondaryIndexes=ClickHouseIndexPlan.Mode.DATA_SKIPPING;
    }
    public static final class SchemaRecord {
        public TableSchema schema;
        public String namespace,channel,dataName,dataUuid,viewUuid,dataDefinitionHash,viewDefinitionHash;
        public ClickHouseIndexPlan indexPlan;
    }
    private static final String KEY="_rivomesh_key",VERSION="_rivomesh_version",DELETED="_rivomesh_deleted";
    private static final int DATA_LAYOUT_REVIEW_LIMIT = 24;
    private final Settings settings;
    private final ClickHouseHttpClient client;
    private final ClickHouseKeeperProfile keeper;
    private final TableRouting routing;
    private final String binding,rootName,root,comment;
    private final boolean legacyRoot;
    private final Map<String,SchemaRecord> schemas=new HashMap<>();
    private String rootUuid,receiptId,receiptHash;

    public ClickHouseMaterializer(Settings s)throws Exception{
        this(s, false);
    }
    ClickHouseMaterializer(Settings s, boolean legacyRoot)throws Exception{
        if(s==null||s.secondaryIndexes==null||s.http==null||s.fingerprint==null||!s.fingerprint.matches("[a-f0-9]{64}")||s.generation==null||s.generation.isEmpty()||s.generation.length()>128||s.mappings==null||s.mappings.isEmpty())throw new IllegalArgumentException("CLICKHOUSE_SINK_CONFIG_INVALID");
        for(String id:Arrays.asList(s.pipelineId,s.subscriptionId))if(id==null||!id.matches("[A-Za-z0-9][A-Za-z0-9._-]{0,127}"))throw new IllegalArgumentException("CLICKHOUSE_SINK_ID_INVALID");
        q(s.metadataDatabase);Set<String> destinations=new HashSet<>();for(Map.Entry<String,String> entry:s.mappings.entrySet()){q(entry.getValue());if(entry.getKey()==null||entry.getKey().isEmpty()||entry.getValue().equalsIgnoreCase(s.metadataDatabase)||!destinations.add(entry.getValue().toLowerCase(Locale.ROOT)))throw new IllegalArgumentException("CLICKHOUSE_MAPPING_COLLISION");}
        routing=s.routing==null?new TableRouting(s.mappings,List.of(),false,TargetProduct.CLICKHOUSE,s.metadataDatabase):s.routing;
        if(s.backupBaseline!=null&&(s.http.keeperReplicas!=0||!s.autoCreate||s.secondaryIndexes!=ClickHouseIndexPlan.Mode.NONE
                ||s.backupBaseline.database().equalsIgnoreCase(s.metadataDatabase)
                ||routing.namespaces().stream().anyMatch(namespace->namespace.equalsIgnoreCase(s.backupBaseline.database()))))
            throw ClickHouseExistingBaseline.fail("CONFIG_INVALID");
        settings=s;binding="rivomesh:"+Codec.sha256(s.pipelineId+":"+s.subscriptionId+":"+s.generation);
        this.legacyRoot=legacyRoot;
        rootName=rootName(s,this.legacyRoot);root=q(s.metadataDatabase)+"."+q(rootName);comment=binding+":"+s.fingerprint;client=new ClickHouseHttpClient(s.http);
        keeper=s.http.keeperReplicas==0?null:new ClickHouseKeeperProfile(client,s.http.keeperReplicas);
    }
    private static String rootName(Settings settings, boolean legacy) {
        return (legacy ? "rm3_ch_" : "rm_ch_") + Codec.sha256(settings.pipelineId + ":" + settings.subscriptionId);
    }
    public static Map<String,Object> check(ClickHouseHttpClient.Settings settings)throws Exception{
        return check(settings,null,List.of());
    }
    public static Map<String,Object> check(ClickHouseHttpClient.Settings settings,String metadata,Collection<String> mappings)throws Exception{
        try(ClickHouseHttpClient client=new ClickHouseHttpClient(settings)){
            String version=client.query("SELECT version()").path("data").get(0).get(0).asText();
            JsonNode features=client.query("SELECT name FROM system.merge_tree_settings WHERE name IN ('fsync_after_insert','fsync_part_directory','min_rows_to_fsync_after_merge')").path("data");
            if(features.size()!=3||!client.query("SELECT toTypeName(toUInt128(0)),formatQuerySingleLine('SELECT 1')").path("data").get(0).get(0).asText().equals("UInt128"))throw new IllegalStateException("CLICKHOUSE_PROFILE_UNSUPPORTED");
            if(client.query("SELECT count() FROM system.settings WHERE name IN (\'use_skip_indexes_if_final\',\'use_skip_indexes_if_final_exact_mode\')").path("data").get(0).get(0).asInt()!=2)throw new IllegalStateException("CLICKHOUSE_FINAL_INDEX_SAFETY_UNSUPPORTED");
            Map<String,Object> result=new LinkedHashMap<>();result.put("version",version);result.put("consistency",SinkAdapter.Consistency.VERSIONED_MATERIALIZATION.name());result.put("temporalAndJsonStorage","lossless String");result.put("secondaryIndexProfile","DATA_SKIPPING_V1 or explicit NONE");
            if(settings.keeperReplicas>0){
                new ClickHouseKeeperProfile(client,settings.keeperReplicas).checkDatabases(metadata,mappings);
                result.put("replicas",settings.keeperReplicas);
                result.put("writeQuorum",settings.keeperReplicas/2+1);
            }
            return result;
        }
    }
    public static String q(String identifier){if(identifier==null||identifier.isEmpty()||identifier.indexOf('\0')>=0||identifier.getBytes(StandardCharsets.UTF_8).length>512)throw new IllegalArgumentException("CLICKHOUSE_IDENTIFIER_INVALID");return "`"+identifier.replace("\\","\\\\").replace("`","\\`")+"`";}
    static String literal(String text){return "'"+text.replace("\\","\\\\").replace("'","\\'")+"'";}
    private JsonNode rows(String query)throws Exception{return client.query(query).path("data");}
    private JsonNode object(String database,String name)throws Exception{
        JsonNode values=rows("SELECT engine,toString(uuid),comment,create_table_query FROM system.tables WHERE database="+literal(database)+" AND name="+literal(name));
        if(values.size()>1)throw new IllegalStateException("CLICKHOUSE_CATALOG_AMBIGUOUS");return values.size()==0?null:values.get(0);
    }
    private void database(String name,boolean create)throws Exception{
        JsonNode before=rows("SELECT engine FROM system.databases WHERE name="+literal(name));
        if(keeper!=null){
            if(before.size()!=1||!"Replicated".equals(before.get(0).get(0).asText()))
                throw new IllegalStateException("CLICKHOUSE_REPLICATED_DATABASE_REQUIRED");
            return;
        }
        if(before.size()==0){if(!create)throw new IllegalStateException("CLICKHOUSE_DATABASE_MISSING_REBUILD_REQUIRED");client.execute("CREATE DATABASE IF NOT EXISTS "+q(name)+" ENGINE=Atomic");before=rows("SELECT engine FROM system.databases WHERE name="+literal(name));}
        if(before.size()!=1||!"Atomic".equals(before.get(0).get(0).asText()))throw new IllegalStateException("CLICKHOUSE_ATOMIC_DATABASE_REQUIRED");
    }
    private void root(boolean create)throws Exception{
        database(settings.metadataDatabase,create&&receiptId==null);JsonNode existing=object(settings.metadataDatabase,rootName);
        if(!legacyRoot&&rootUuid==null&&object(settings.metadataDatabase,rootName(settings,true))!=null)
            throw new IllegalStateException("CLICKHOUSE_RECEIPT_MIGRATION_REQUIRED");
        if(keeper!=null&&rootUuid==null)keeper.checkDatabases(settings.metadataDatabase,routing.namespaces());
        if(existing==null){if(!create||receiptId!=null)throw new IllegalStateException("MESSAGE_DESTINATION_MISSING_REBUILD_REQUIRED");
            client.execute("CREATE TABLE IF NOT EXISTS "+root+" (kind String,id String,hash FixedString(64),payload String) ENGINE="+(keeper==null?"MergeTree":ClickHouseKeeperProfile.engine("MergeTree",null))+" ORDER BY (kind,id) SETTINGS fsync_after_insert=1,fsync_part_directory=1,min_rows_to_fsync_after_merge=1 COMMENT "+literal(comment)+"");existing=object(settings.metadataDatabase,rootName);}
        if(existing==null||!(keeper==null?"MergeTree":"ReplicatedMergeTree").equals(existing.get(0).asText())||!comment.equals(existing.get(2).asText()))throw new IllegalStateException("DESTINATION_ALREADY_OWNED");
        String found=existing.get(1).asText();if(found.isEmpty()||rootUuid!=null&&!rootUuid.equals(found))throw new IllegalStateException("CLICKHOUSE_RESOURCE_ID_CHANGED");rootUuid=found;
        if(keeper!=null)keeper.verifyTable(settings.metadataDatabase,rootName,rootUuid);
        checkColumns(settings.metadataDatabase,rootName,Arrays.asList("kind","id","hash","payload"),Arrays.asList("String","String","FixedString(64)","String"));
        String definition=existing.get(3).asText();if(!definition.contains("fsync_after_insert = 1")||!definition.contains("fsync_part_directory = 1")||!definition.contains("min_rows_to_fsync_after_merge = 1")||!definition.contains("ORDER BY (kind, id)"))throw new IllegalStateException("CLICKHOUSE_RECEIPT_CONFIGURATION_REQUIRES_PLAN");
    }
    @Override public boolean hasReceiptRoot() throws Exception {
        database(settings.metadataDatabase,false);
        if (keeper!=null) {
            keeper.checkDatabases(settings.metadataDatabase,routing.namespaces());
            keeper.requireReceiptDdlConverged(settings.metadataDatabase,0);
        }
        return object(settings.metadataDatabase,rootName)!=null;
    }
    @Override public String verifyReceiptRoot(String progress, String expectedIdentity) throws Exception {
        resumeProgress(progress);
        root(false);
        if(!Codec.sha256(identity()).equals(expectedIdentity))throw new IllegalStateException("CLICKHOUSE_RESOURCE_ID_CHANGED");
        verifyReceipt();
        return rootUuid;
    }
    @Override public void renameReceiptRoot(boolean destinationLegacy) throws Exception {
        client.execute("RENAME TABLE "+root+" TO "+q(settings.metadataDatabase)+"."+q(rootName(settings,destinationLegacy)));
        if (keeper!=null) keeper.requireReceiptDdlConverged(settings.metadataDatabase,settings.http.requestTimeoutMillis);
    }

    void recheckDataReviewReceipt() throws Exception {
        root(false);
        if (object(settings.metadataDatabase, rootName(settings, true)) != null)
            throw new IllegalStateException("CLICKHOUSE_RECEIPT_MIGRATION_REQUIRED");
        verifyReceipt();
    }

    void verifyDataQuiescenceProfile(String observer, Runnable verify) throws Exception {
        ClickHouseDataQuiescence.verifyProfile(client, observer, verify);
    }

    ClickHouseDataQuiescence.Sample observeDataQuiescence(String publisher, AnalyticalReceiptMigration.DataRelation relation,
                                                         Runnable verify) throws Exception {
        return ClickHouseDataQuiescence.sample(client, publisher, relation, rootName, verify);
    }

    ClickHouseDataLayoutRecovery.Observation observeDataRecovery(ClickHouseDataLayoutRecovery.Intent intent,
            AnalyticalReceiptMigration.DataRelation relation, Runnable verifyOfflineFence) throws Exception {
        verifyOfflineFence.run();
        if (!settings.metadataDatabase.equals(relation.dataNamespace()))
            throw new IllegalArgumentException("CLICKHOUSE_DATA_RECOVERY_INTENT_INVALID");
        database(relation.namespace(), false);
        var original = recoveryObject(relation.dataNamespace(), relation.dataName());
        var renamed = recoveryObject(relation.dataNamespace(), relation.currentDataName());
        verifyOfflineFence.run();
        var published = recoveryObject(relation.namespace(), relation.viewName());
        var shadow = recoveryObject(relation.namespace(), intent.shadowViewName());
        var metadata = rows("SELECT hash,payload FROM " + root + " WHERE kind='SCHEMA' AND id="
                + literal(relation.schemaRecordId()) + " GROUP BY hash,payload ORDER BY hash LIMIT 3");
        var hashes = new ArrayList<String>();
        for (var row : metadata) {
            String hash = row.path(0).asText();
            String payload = row.path(1).asText();
            hashes.add(Codec.sha256(payload).equals(hash) && recoverySchemaMatches(intent, relation, hash, payload)
                    ? hash : "UNVERIFIED");
        }
        boolean pending = !rows("SELECT mutation_id FROM system.mutations WHERE database=" + literal(settings.metadataDatabase)
                + " AND table=" + literal(rootName) + " AND is_done=0 LIMIT 1").isEmpty();
        verifyOfflineFence.run();
        return new ClickHouseDataLayoutRecovery.Observation(original, renamed, published, shadow, List.copyOf(hashes), pending);
    }

    private ClickHouseDataLayoutRecovery.ObjectIdentity recoveryObject(String namespace, String name) throws Exception {
        var object = object(namespace, name);
        return object == null ? null : new ClickHouseDataLayoutRecovery.ObjectIdentity(object.path(0).asText(),
                object.path(1).asText(), Codec.sha256(object.path(3).asText()));
    }

    private boolean recoverySchemaMatches(ClickHouseDataLayoutRecovery.Intent intent,
            AnalyticalReceiptMigration.DataRelation relation, String hash, String payload) {
        boolean original = relation.schemaRecordSha256().equals(hash);
        if (!original && !intent.replacementSchemaSha256().equals(hash)) return false;
        try {
            var record = Codec.decode(payload, SchemaRecord.class);
            if (record == null || record.schema == null) return false;
            record.schema.validate();
            var destination = route(record.schema, record.namespace);
            if (!relation.namespace().equals(destination.namespace()) || !relation.viewName().equals(destination.table())
                    || !MessageSink.channel(record.namespace, record.schema, destination.table()).equals(record.channel)
                    || !relation.schemaRecordId().equals(Codec.sha256(record.channel))
                    || !relation.currentDataName().equals(dataName(record.schema))
                    || !relation.dataIdentity().equals(record.dataUuid))
                return false;
            if (original) {
                if (!relation.dataName().equals(record.dataName) || !relation.viewIdentity().equals(record.viewUuid)
                        || !relation.dataDefinitionSha256().equals(record.dataDefinitionHash)
                        || !relation.viewDefinitionSha256().equals(record.viewDefinitionHash)) return false;
                record.dataName = relation.currentDataName();
                record.viewUuid = intent.replacementViewUuid();
                record.dataDefinitionHash = intent.renamedDataDefinitionSha256();
                record.viewDefinitionHash = intent.publishedReplacementDefinitionSha256();
            } else {
                if (!relation.currentDataName().equals(record.dataName) || !intent.replacementViewUuid().equals(record.viewUuid)
                        || !intent.renamedDataDefinitionSha256().equals(record.dataDefinitionHash)
                        || !intent.publishedReplacementDefinitionSha256().equals(record.viewDefinitionHash)) return false;
                record.dataName = relation.dataName();
                record.viewUuid = relation.viewIdentity();
                record.dataDefinitionHash = relation.dataDefinitionSha256();
                record.viewDefinitionHash = relation.viewDefinitionSha256();
            }
            String expectedPair = original ? intent.replacementSchemaSha256() : relation.schemaRecordSha256();
            return expectedPair.equals(Codec.sha256(Codec.encode(record)));
        } catch (IllegalArgumentException invalid) {
            return false;
        }
    }

    List<AnalyticalReceiptMigration.DataRelation> reviewDataLayout(Runnable verifyOfflineFence) throws Exception {
        var identifiers = rows("SELECT id FROM " + root + " WHERE kind='SCHEMA' GROUP BY id ORDER BY id LIMIT "
                + (DATA_LAYOUT_REVIEW_LIMIT + 1));
        if (identifiers.size() > DATA_LAYOUT_REVIEW_LIMIT)
            throw new IllegalStateException("CLICKHOUSE_DATA_LAYOUT_REVIEW_LIMIT");
        if (identifiers.isEmpty()) throw new IllegalStateException("CLICKHOUSE_SCHEMA_MISSING_REBUILD_REQUIRED");

        var relations = new ArrayList<AnalyticalReceiptMigration.DataRelation>();
        for (var row : identifiers) {
            verifyOfflineFence.run();
            String id = row.path(0).asText();
            if (!id.matches("[a-f0-9]{64}")) throw new IllegalStateException("CLICKHOUSE_SCHEMA_METADATA_INVALID");
            String payload = load("SCHEMA", id, null);
            if (payload == null) throw new IllegalStateException("CLICKHOUSE_SCHEMA_MISSING_REBUILD_REQUIRED");
            SchemaRecord record = Codec.decode(payload, SchemaRecord.class);
            if (record.schema == null || record.channel == null || !Codec.sha256(record.channel).equals(id)
                    || record.dataUuid == null || record.viewUuid == null || !hash(record.dataDefinitionHash)
                    || !hash(record.viewDefinitionHash) || record.dataName == null)
                throw new IllegalStateException("CLICKHOUSE_SCHEMA_METADATA_INVALID");
            record.schema.validate();
            var destination = route(record.schema, record.namespace);
            database(destination.namespace(), false);
            verify(record);

            String current = dataName(record.schema);
            String legacy = AnalyticalReceiptMigration.legacyDataName(current);
            if (!current.equals(record.dataName) && !legacy.equals(record.dataName))
                throw new IllegalStateException("CLICKHOUSE_SCHEMA_METADATA_INVALID");
            boolean legacyActive = legacy.equals(record.dataName);
            String counterpartName = legacyActive ? current : legacy;
            var counterpart = object(settings.metadataDatabase, counterpartName);
            var collision = counterpart == null ? null : new AnalyticalReceiptMigration.DataCollision(
                    counterpartName, counterpart.path(1).asText(), Codec.sha256(counterpart.path(3).asText()));
            var status = collision != null ? AnalyticalReceiptMigration.DataLayout.NAME_COLLISION
                    : legacyActive ? AnalyticalReceiptMigration.DataLayout.VIEW_AND_METADATA_PLAN_REQUIRED
                    : AnalyticalReceiptMigration.DataLayout.CURRENT;
            String currentData = q(settings.metadataDatabase) + "." + q(current);
            String plannedViewQuery = canonical(viewQuery(record.schema, currentData));
            relations.add(new AnalyticalReceiptMigration.DataRelation(destination.namespace(), destination.table(),
                    record.viewUuid, settings.metadataDatabase, record.dataName, record.dataUuid, current, status,
                    record.dataDefinitionHash, record.viewDefinitionHash, id, Codec.sha256(payload),
                    Codec.sha256(plannedViewQuery), collision));
        }
        return List.copyOf(relations);
    }

    ClickHouseDataLayoutRecovery.Intent draftDataRecovery(AnalyticalReceiptMigration.DataReview review,
                                                         Runnable verifyOfflineFence) throws Exception {
        String unsupported = "CLICKHOUSE_DATA_RECOVERY_DRAFT_PROFILE_UNSUPPORTED";
        var profile = rows("SELECT version(),toUInt8(getSetting('show_table_uuid_in_table_create_query_if_not_nil'))");
        if (profile.size() != 1 || !"25.8.33.6".equals(profile.get(0).path(0).asText())
                || !"0".equals(profile.get(0).path(1).asText())) throw new IllegalStateException(unsupported);
        if (review.relations().size() != 1) throw new IllegalStateException(unsupported);
        var relation = review.relations().getFirst();
        if (relation.status() != AnalyticalReceiptMigration.DataLayout.VIEW_AND_METADATA_PLAN_REQUIRED)
            throw new IllegalStateException(unsupported);

        verifyOfflineFence.run();
        String payload = load("SCHEMA", relation.schemaRecordId(), null);
        if (payload == null || !relation.schemaRecordSha256().equals(Codec.sha256(payload)))
            throw new IllegalStateException("CLICKHOUSE_DATA_RECOVERY_DRAFT_CATALOG_CHANGED");
        var record = Codec.decode(payload, SchemaRecord.class);
        var originalData = object(relation.dataNamespace(), relation.dataName());
        var originalView = object(relation.namespace(), relation.viewName());
        if (originalData == null || originalView == null) throw new IllegalStateException(unsupported);
        String rawData = originalData.path(3).asText(), rawView = originalView.path(3).asText();
        String owner = originalView.path(2).asText();
        String oldSource = qualified(relation.dataNamespace(), relation.dataName());
        String newSource = qualified(relation.dataNamespace(), relation.currentDataName());
        String published = qualified(relation.namespace(), relation.viewName());
        var columns = record.schema.columns.stream().map(column -> q(column.name) + " " + ClickHouseRowBinary.type(column)).toList();
        String oldQuery = viewQuery(record.schema, oldSource), newQuery = viewQuery(record.schema, newSource);
        if (!rawData.equals(canonical(rawData)) || !rawView.equals(canonical(viewDefinition(published, columns, owner, oldQuery)))
                || !relation.plannedViewQuerySha256().equals(Codec.sha256(canonical(newQuery))))
            throw new IllegalStateException(unsupported);

        verifyOfflineFence.run();
        String shadow = "rm_shadow_" + review.planSha256().substring(0, 32);
        String uuid = java.util.UUID.nameUUIDFromBytes((ClickHouseDataLayoutRecovery.FORMAT + ":" + review.planSha256())
                .getBytes(StandardCharsets.UTF_8)).toString();
        if (object(relation.namespace(), shadow) != null || !rows("SELECT name FROM system.tables WHERE uuid=toUUID("
                + literal(uuid) + ") LIMIT 1").isEmpty())
            throw new IllegalStateException("CLICKHOUSE_DATA_RECOVERY_DRAFT_SHADOW_COLLISION");
        String shadowRelation = qualified(relation.namespace(), shadow);
        String renamedData = renamedDataDefinition(rawData, relation, unsupported);
        String staged = canonical(viewDefinition(shadowRelation, columns, owner, newQuery));
        String replacement = canonical(viewDefinition(published, columns, owner, newQuery));
        String retained = canonical(viewDefinition(shadowRelation, columns, owner, oldQuery));
        String withUuid = canonical(viewDefinition(shadowRelation + " UUID " + literal(uuid), columns, owner, newQuery));
        // An explicit UUID must be understood by the pinned parser, while the raw system.tables definition omits it.
        if (!renamedData.equals(canonical(renamedData)) || !withUuid.contains(" UUID " + literal(uuid))
                || !withUuid.replace(" UUID " + literal(uuid), "").equals(staged))
            throw new IllegalStateException(unsupported);
        verifyOfflineFence.run();

        record.dataName = relation.currentDataName();
        record.viewUuid = uuid;
        record.dataDefinitionHash = Codec.sha256(renamedData);
        record.viewDefinitionHash = Codec.sha256(replacement);
        return new ClickHouseDataLayoutRecovery.Intent(ClickHouseDataLayoutRecovery.FORMAT, review, shadow, uuid,
                record.dataDefinitionHash, Codec.sha256(staged), record.viewDefinitionHash, Codec.sha256(retained),
                Codec.sha256(Codec.encode(record)));
    }

    private static String viewDefinition(String view, List<String> columns, String owner, String query) {
        return "CREATE VIEW " + view + " (" + String.join(",", columns) + ") SQL SECURITY INVOKER COMMENT "
                + literal(owner) + " AS " + query;
    }

    private static String renamedDataDefinition(String original, AnalyticalReceiptMigration.DataRelation relation, String unsupported) {
        String database = relation.dataNamespace();
        for (String qualifiedDatabase : List.of(q(database), database)) {
            for (boolean quoted : List.of(false, true)) {
                String prefix = "CREATE TABLE " + qualifiedDatabase + ".";
                String oldName = quoted ? q(relation.dataName()) : relation.dataName();
                String name = quoted ? q(relation.currentDataName()) : relation.currentDataName();
                String oldPrefix = prefix + oldName;
                if (original.startsWith(oldPrefix + " (") || original.startsWith(oldPrefix + "("))
                    return prefix + name + original.substring(oldPrefix.length());
            }
        }
        throw new IllegalStateException(unsupported);
    }

    private static String qualified(String database, String name) {
        return q(database) + "." + q(name);
    }

    private String dataName(TableSchema table) {
        return "rm_data_" + Codec.sha256(binding + ":" + table.id);
    }

    private static boolean hash(String value) {
        return value != null && value.matches("[a-f0-9]{64}");
    }

    private String viewQuery(TableSchema table, String qualifiedData) {
        var columns = table.columns.stream().map(column -> q(column.name)).toList();
        String query = "SELECT " + String.join(",", columns) + " FROM " + qualifiedData + " FINAL WHERE " + q(DELETED) + "=0";
        if (settings.secondaryIndexes == ClickHouseIndexPlan.Mode.DATA_SKIPPING)
            query += " SETTINGS use_skip_indexes_if_final=1,use_skip_indexes_if_final_exact_mode=1";
        return query;
    }
    private String backupBaselineQuery(TableSchema table, String qualifiedData, ClickHouseExistingBaseline.Seal seal) {
        var seed = settings.backupBaseline;
        var key = q(table.primaryKey.getFirst());
        var columns = table.columns.stream().map(column -> q(column.name)).toList();
        String backup = qualified(seed.database(), seed.table());
        String policy = "(SELECT any(storage_policy) FROM system.tables WHERE database=" + literal(seed.database())
                + " AND name=" + literal(seed.table()) + ")";
        String required = "throwIf(" + policy + " != " + literal(seal.seed().policy())
                + ", 'RIVOMESH_BACKUP_BASELINE_IDENTITY_CHANGED')=0";
        return "SELECT " + String.join(",", columns) + " FROM " + qualifiedData + " FINAL WHERE " + q(DELETED)
                + "=0 AND " + required + " UNION ALL SELECT " + String.join(",", columns) + " FROM " + backup
                + " WHERE " + required + " AND " + key + " NOT IN (SELECT " + key + " FROM " + qualifiedData + " FINAL)";
    }

    private ClickHouseExistingBaseline.Seal retainedBackupBaseline(TableSchema table) throws Exception {
        String payload = load("BACKUP_BASELINE", table.id, null);
        if (payload == null) throw ClickHouseExistingBaseline.fail("RECEIPT_LOST");
        var seal = Codec.decode(payload, ClickHouseExistingBaseline.Seal.class);
        if (!table.id.equals(seal.tableId()) || !Codec.sha256(Codec.encode(table)).equals(seal.schemaSha256())
                || seal.content() == null || seal.seed() == null) throw ClickHouseExistingBaseline.fail("RECEIPT_CHANGED");
        return seal;
    }

    void verifyAndRetainBackupBaseline(JdbcJournal journal, JdbcPublicationStore store, Journal.Lease lease,
            TableSchema table, Journal.SnapshotState snapshot, SnapshotDispatcher.Health health) throws Exception {
        var backup = settings.backupBaseline;
        if (backup == null) throw ClickHouseExistingBaseline.fail("CONFIG_INVALID");
        JdbcPublicationStore.OfflineReceipt previous;
        try (var connection = journal.connect()) { previous = store.offlineReceipt(connection, settings.generation); }
        resumeProgress(previous.progress());
        boolean hasNative = object(settings.metadataDatabase, rootName) != null;
        boolean requiresSeal = previous.progress() != null || previous.sequence() != 0
                || journal.hasTargetSnapshotReceipt(settings.subscriptionId);
        if (!hasNative && (requiresSeal || previous.identityHash() != null))
            throw ClickHouseExistingBaseline.fail("RECEIPT_LOST");
        String saved = null;
        if (hasNative) {
            root(false);
            if (previous.identityHash() != null && !previous.identityHash().equals(Codec.sha256(identity())))
                throw ClickHouseExistingBaseline.fail("RECEIPT_CHANGED");
            verifyReceipt();
            saved = load("BACKUP_BASELINE", table.id, null);
            if (saved == null && (requiresSeal || rows("SELECT count() FROM " + root).get(0).path(0).asLong() != 0))
                throw ClickHouseExistingBaseline.fail("RECEIPT_LOST");
        }
        if (saved == null) {
            var destination = routing.resolve(table);
            if (destination == null || object(destination.namespace(), destination.table()) != null)
                throw ClickHouseExistingBaseline.fail("OUTPUT_ALREADY_EXISTS");
        }
        health.check();
        var seed = ClickHouseExistingBaseline.observe(client, backup.database(), backup.table(), table);
        var actual = ClickHouseExistingBaseline.seedContent(client, backup.database(), backup.table(), table);
        if (!seed.equals(ClickHouseExistingBaseline.observe(client, backup.database(), backup.table(), table)))
            throw ClickHouseExistingBaseline.fail("SEED_CHANGED");
        var seal = ClickHouseExistingBaseline.seal(table, snapshot, seed, actual);
        if (saved != null) {
            if (!seal.equals(retainedBackupBaseline(table))) throw ClickHouseExistingBaseline.fail("SEED_OR_CUT_CHANGED");
            return;
        }
        if (!actual.equals(ClickHouseExistingBaseline.sourceContent(journal, table, snapshot, health)))
            throw ClickHouseExistingBaseline.fail("CONTENT_MISMATCH");
        health.check();
        store.check(lease.epoch);
        if (!hasNative) root(settings.autoCreate);
        store.identity(lease.epoch, identity());
        health.check();
        store.check(lease.epoch);
        String encoded = Codec.encode(seal);
        save("BACKUP_BASELINE", table.id, Codec.sha256(encoded), encoded);
        if (!seal.equals(retainedBackupBaseline(table))) throw ClickHouseExistingBaseline.fail("RECEIPT_CHANGED");
    }

    private String fence(){
        return "throwIf((SELECT any(toString(uuid)) FROM system.tables WHERE database="+literal(settings.metadataDatabase)+" AND name="+literal(rootName)+") != "+literal(rootUuid)+", 'RIVOMESH_RESOURCE_CHANGED') = 0";
    }
    private void save(String kind,String id,String hash,String payload)throws Exception{
        client.execute("INSERT INTO "+root+" SELECT "+literal(kind)+","+literal(id)+","+literal(hash)+","+literal(payload)+" WHERE "+fence());
    }
    private String load(String kind,String id,String expectedHash)throws Exception{
        JsonNode values=rows("SELECT uniqExact(hash),any(hash),uniqExact(payload),any(payload) FROM "+root+" WHERE kind="+literal(kind)+" AND id="+literal(id));JsonNode record=values.get(0);
        if(record.get(0).asLong()==0)return null;
        if(record.get(0).asLong()!=1||record.get(2).asLong()!=1||expectedHash!=null&&!expectedHash.equals(record.get(1).asText()))throw new IllegalStateException("CLICKHOUSE_CONFIRMED_HISTORY_CHANGED_REBUILD_REQUIRED");
        String payload=record.get(3).asText();if(expectedHash==null&&!Codec.sha256(payload).equals(record.get(1).asText()))throw new IllegalStateException("CLICKHOUSE_METADATA_CONTENT_CHANGED");return payload;
    }
    private void verifyReceipt()throws Exception{if(receiptId!=null&&load("RECEIPT",receiptId,receiptHash)==null)throw new IllegalStateException("CLICKHOUSE_CONFIRMED_HISTORY_MISSING_REBUILD_REQUIRED");}
    @Override public boolean requiresProgress(){return true;}
    @Override public void resumeProgress(String progress){
        if(rootUuid!=null||receiptId!=null)throw new IllegalStateException("CLICKHOUSE_PROGRESS_ALREADY_ACTIVE");if(progress==null)return;
        try{String[] fields=progress.split(":",-1);if(fields.length!=3||!fields[0].equals("CLICKHOUSE_RECEIPT_V1")||!fields[2].matches("[a-f0-9]{64}"))throw new IllegalArgumentException();String id=new String(Base64.getUrlDecoder().decode(fields[1]),StandardCharsets.UTF_8);if(id.isEmpty()||id.length()>512||!Base64.getUrlEncoder().withoutPadding().encodeToString(id.getBytes(StandardCharsets.UTF_8)).equals(fields[1]))throw new IllegalArgumentException();receiptId=id;receiptHash=fields[2];}catch(Exception invalid){throw new IllegalArgumentException("CLICKHOUSE_PROGRESS_INVALID");}
    }
    @Override public String confirmedProgress(){return receiptId==null?null:"CLICKHOUSE_RECEIPT_V1:"+Base64.getUrlEncoder().withoutPadding().encodeToString(receiptId.getBytes(StandardCharsets.UTF_8))+":"+receiptHash;}
    @Override public String identity(){return rootUuid==null?null:(keeper==null?"CLICKHOUSE_TABLE_V1:":"CLICKHOUSE_KEEPER_TABLE_V1:")+rootUuid;}
    /** Evidence for the saved predecessor only. Does not activate or materialize any resource. */
    void verifyPrecedingCommit(String progress,String expectedIdentityHash,String expectedEventId)throws Exception{
        resumeProgress(progress);
        if(!expectedEventId.equals(receiptId))throw new IllegalStateException("CLICKHOUSE_RECOVERY_PUBLICATION_UNCERTAIN");
        root(false);
        if(!Codec.sha256(identity()).equals(expectedIdentityHash))throw new IllegalStateException("CLICKHOUSE_RESOURCE_ID_CHANGED");
        verifyReceipt();
        root(false);
    }
    @Override public void prepare(Set<String> destinations)throws Exception{root(settings.autoCreate);verifyReceipt();for(String channel:destinations)if(!control(channel)){SchemaRecord record=schema(channel,false);if(record!=null)verify(record);}}
    @Override public void require(Set<String> destinations)throws Exception{root(false);verifyReceipt();for(String channel:destinations)if(!control(channel))verify(schema(channel,true));}
    private static boolean control(String channel){return channel.endsWith(".__schema")||channel.endsWith(".__transactions");}
    private SchemaRecord schema(String channel,boolean required)throws Exception{
        SchemaRecord record=schemas.get(channel);if(record==null){String payload=load("SCHEMA",Codec.sha256(channel),null);if(payload!=null){record=Codec.decode(payload,SchemaRecord.class);if(!channel.equals(record.channel)||record.schema==null)throw new IllegalStateException("CLICKHOUSE_SCHEMA_METADATA_INVALID");schemas.put(channel,record);}}
        if(record==null&&required)throw new IllegalStateException("CLICKHOUSE_SCHEMA_MISSING_REBUILD_REQUIRED");return record;
    }
    private void checkColumns(String database,String table,List<String> names,List<String> types)throws Exception{
        JsonNode found=rows("SELECT name,type FROM system.columns WHERE database="+literal(database)+" AND table="+literal(table)+" ORDER BY position");
        if(found.size()!=names.size())throw new IllegalStateException("CLICKHOUSE_COLUMN_SHAPE_CHANGED");for(int i=0;i<names.size();i++)if(!names.get(i).equals(found.get(i).get(0).asText())||!types.get(i).replace(" ","").equals(found.get(i).get(1).asText().replace(" ","")))throw new IllegalStateException("CLICKHOUSE_COLUMN_SHAPE_CHANGED");
    }
    private void verify(SchemaRecord record)throws Exception{
        var destination=route(record.schema,record.namespace);
        if(!record.channel.equals(MessageSink.channel(record.namespace,record.schema,destination.table())))
            throw new IllegalStateException("CLICKHOUSE_MAPPING_MISMATCH");
        JsonNode data=object(settings.metadataDatabase,record.dataName),view=object(record.namespace,destination.table());
        if(data==null||view==null)throw new IllegalStateException("CLICKHOUSE_TABLE_MISSING_REBUILD_REQUIRED");
        if(!record.dataUuid.equals(data.get(1).asText())||!record.viewUuid.equals(view.get(1).asText()))throw new IllegalStateException("CLICKHOUSE_RESOURCE_ID_CHANGED");
        if(!record.dataDefinitionHash.equals(Codec.sha256(data.get(3).asText()))||!record.viewDefinitionHash.equals(Codec.sha256(view.get(3).asText())))throw new IllegalStateException("CLICKHOUSE_TABLE_DEFINITION_CHANGED");
        if(settings.backupBaseline!=null){
            var seed=retainedBackupBaseline(record.schema).seed();
            if(!seed.equals(ClickHouseExistingBaseline.observe(client,settings.backupBaseline.database(),settings.backupBaseline.table(),record.schema)))
                throw ClickHouseExistingBaseline.fail("SEED_CHANGED");
        }
        if(keeper!=null){
            keeper.verifyTable(settings.metadataDatabase,record.dataName,record.dataUuid);
            // The receipt table and each business table have independent native replication queues.
            rows("SELECT "+q(KEY)+" FROM "+q(settings.metadataDatabase)+"."+q(record.dataName)+" LIMIT 1");
        }
    }
    private String canonical(String sql)throws Exception{return rows("SELECT formatQuerySingleLine("+literal(sql)+")").get(0).get(0).asText();}
    private TableRouting.Destination route(TableSchema table,String namespace){
        var destination=table==null?null:routing.resolve(table);
        if(destination==null||!destination.namespace().equals(namespace))
            throw new IllegalArgumentException("CLICKHOUSE_MAPPING_MISMATCH");
        return destination;
    }
    private void create(MessageEvent event)throws Exception{
        TableSchema table=event.schema;
        String viewName=route(table,event.namespace).table();
        table.validate();
        String channel=MessageSink.channel(event.namespace,table,viewName);
        SchemaRecord known=schema(channel,false);
        if(known!=null){if(!Codec.encode(known.schema).equals(Codec.encode(table)))throw new IllegalStateException("CLICKHOUSE_SCHEMA_MIGRATION_REQUIRED");verify(known);return;}
        ClickHouseIndexPlan indexPlan=ClickHouseIndexPlan.plan(table,settings.secondaryIndexes);indexPlan.requireSupported();
        database(event.namespace,settings.autoCreate);
        String dataName=dataName(table);
        String legacyData=AnalyticalReceiptMigration.legacyDataName(dataName);
        if(object(settings.metadataDatabase,legacyData)!=null){
            if(object(settings.metadataDatabase,dataName)!=null)
                throw new IllegalStateException("CLICKHOUSE_MATERIALIZATION_NAME_COLLISION");
            dataName=legacyData;
        }
        String data=q(settings.metadataDatabase)+"."+q(dataName),view=q(event.namespace)+"."+q(viewName);
        String owner=binding+":"+table.id+":"+Codec.sha256(Codec.encode(table))+(settings.secondaryIndexes==ClickHouseIndexPlan.Mode.DATA_SKIPPING?":DATA_SKIPPING_V1":"");List<String> definitions=new ArrayList<>(Arrays.asList(q(KEY)+" FixedString(64)",q(VERSION)+" UInt128",q(DELETED)+" UInt8")),names=new ArrayList<>(Arrays.asList(KEY,VERSION,DELETED)),types=new ArrayList<>(Arrays.asList("FixedString(64)","UInt128","UInt8"));
        for(TableSchema.Column c:table.columns){if(c.name.equalsIgnoreCase(KEY)||c.name.equalsIgnoreCase(VERSION)||c.name.equalsIgnoreCase(DELETED))throw new IllegalArgumentException("CLICKHOUSE_RESERVED_COLUMN");String type=ClickHouseRowBinary.type(c);definitions.add(q(c.name)+" "+type);names.add(c.name);types.add(type);}
        JsonNode existingData=object(settings.metadataDatabase,dataName);if(existingData!=null&&!owner.equals(existingData.get(2).asText()))throw new IllegalStateException("DESTINATION_ALREADY_OWNED");
        List<String> physicalDefinitions=new ArrayList<>(definitions);for(ClickHouseIndexPlan.SkippingIndex index:indexPlan.indexes)physicalDefinitions.add(index.definition());
        String dataPrefix="CREATE TABLE "+data+" ("+String.join(",",physicalDefinitions)+") ENGINE=";
        String dataSuffix=" ORDER BY "+q(KEY)+" SETTINGS fsync_after_insert=1,fsync_part_directory=1,min_rows_to_fsync_after_merge=1,index_granularity=8192 COMMENT "+literal(owner);
        String version=q(VERSION);
        String dataSql=dataPrefix+(keeper==null?"ReplacingMergeTree("+version+")":ClickHouseKeeperProfile.engine("ReplacingMergeTree",version))+dataSuffix;
        // Replicated databases expand the implicit engine arguments in CREATE TABLE metadata.
        String catalogSql=keeper==null?dataSql:dataPrefix+ClickHouseKeeperProfile.catalogEngine("ReplacingMergeTree",version)+dataSuffix;
        if(existingData==null){if(!settings.autoCreate)throw new IllegalStateException("CLICKHOUSE_TABLE_CREATE_DISABLED");client.execute(dataSql.replaceFirst("CREATE TABLE ","CREATE TABLE IF NOT EXISTS "));}
        existingData=object(settings.metadataDatabase,dataName);if(existingData==null||!(keeper==null?"ReplacingMergeTree":"ReplicatedReplacingMergeTree").equals(existingData.get(0).asText())||!owner.equals(existingData.get(2).asText()))throw new IllegalStateException("DESTINATION_ALREADY_OWNED");checkColumns(settings.metadataDatabase,dataName,names,types);
        if(!canonical(catalogSql).equals(canonical(existingData.get(3).asText())))throw new IllegalStateException("CLICKHOUSE_DATA_DEFINITION_CHANGED");
        String visible = settings.backupBaseline == null ? viewQuery(table,data)
                : backupBaselineQuery(table,data,retainedBackupBaseline(table));
        String viewSql=viewDefinition(view,definitions.subList(3,definitions.size()),owner,visible);
        JsonNode existingView=object(event.namespace,viewName);if(existingView!=null&&!owner.equals(existingView.get(2).asText()))throw new IllegalStateException("DESTINATION_ALREADY_OWNED");
        if(existingView==null){if(!settings.autoCreate)throw new IllegalStateException("CLICKHOUSE_TABLE_CREATE_DISABLED");client.execute(viewSql.replaceFirst("CREATE VIEW ","CREATE VIEW IF NOT EXISTS "));existingView=object(event.namespace,viewName);}
        if(existingView==null||!"View".equals(existingView.get(0).asText())||!owner.equals(existingView.get(2).asText()))throw new IllegalStateException("DESTINATION_ALREADY_OWNED");
        String expected=rows("SELECT formatQuerySingleLine("+literal(viewSql)+")").get(0).get(0).asText(),actual=rows("SELECT formatQuerySingleLine("+literal(existingView.get(3).asText())+")").get(0).get(0).asText();
        if(!expected.equals(actual))throw new IllegalStateException("CLICKHOUSE_VIEW_DEFINITION_CHANGED");
        SchemaRecord record=new SchemaRecord();record.indexPlan=indexPlan;record.schema=table;record.namespace=event.namespace;record.channel=channel;record.dataName=dataName;record.dataUuid=existingData.get(1).asText();record.viewUuid=existingView.get(1).asText();record.dataDefinitionHash=Codec.sha256(existingData.get(3).asText());record.viewDefinitionHash=Codec.sha256(existingView.get(3).asText());String payload=Codec.encode(record);save("SCHEMA",Codec.sha256(channel),Codec.sha256(payload),payload);schemas.put(channel,record);verify(record);
    }
    private static String batchHash(List<Message> messages)throws Exception{
        MessageDigest digest=MessageDigest.getInstance("SHA-256");for(Message message:messages)for(byte[] part:Arrays.asList(message.id.getBytes(StandardCharsets.UTF_8),message.destination.getBytes(StandardCharsets.UTF_8),message.body)){digest.update(java.nio.ByteBuffer.allocate(4).putInt(part.length).array());digest.update(part);}StringBuilder result=new StringBuilder();for(byte b:digest.digest())result.append(String.format(Locale.ROOT,"%02x",b&255));return result.toString();
    }
    private static final class Mutation {
        SchemaRecord schema;String key;BigInteger version;boolean deleted;List<Cell> values;
        Mutation(SchemaRecord schema,String key,BigInteger version,boolean deleted,List<Cell> values){this.schema=schema;this.key=key;this.version=version;this.deleted=deleted;this.values=values;}
    }
    private ClickHouseRowBinary.Buffer body(SchemaRecord schema)throws Exception{
        ClickHouseRowBinary.Buffer body=new ClickHouseRowBinary.Buffer(settings.http.maximumRequestBytes);List<String> definitions=new ArrayList<>(Arrays.asList(q(KEY)+" FixedString(64)",q(VERSION)+" UInt128",q(DELETED)+" UInt8"));for(TableSchema.Column c:schema.schema.columns)definitions.add(q(c.name)+" "+ClickHouseRowBinary.type(c));
        String sql="INSERT INTO "+q(settings.metadataDatabase)+"."+q(schema.dataName)+" SELECT * FROM input("+literal(String.join(",",definitions))+") WHERE "+fence()+" FORMAT RowBinary\n";byte[] prefix=sql.getBytes(StandardCharsets.UTF_8);body.write(prefix,0,prefix.length);return body;
    }
    private byte[] encoded(Mutation mutation)throws Exception{
        if(mutation.key==null)throw new IllegalArgumentException("CLICKHOUSE_ROW_IDENTITY_REQUIRED");ClickHouseRowBinary.Buffer row=new ClickHouseRowBinary.Buffer(settings.http.maximumRequestBytes);byte[] key=Codec.sha256(mutation.key).getBytes(StandardCharsets.UTF_8);row.write(key,0,key.length);ClickHouseRowBinary.unsigned(row,mutation.version,16);row.write(mutation.deleted?1:0);ClickHouseRowBinary.writeRow(row,mutation.schema.schema.columns,mutation.values);return row.toByteArray();
    }
    private void write(List<Mutation> mutations)throws Exception{
        Map<String,List<Mutation>> tables=new LinkedHashMap<>();for(Mutation mutation:mutations)tables.computeIfAbsent(mutation.schema.channel,k->new ArrayList<>()).add(mutation);
        // Size/type validation precedes the first row write, including SQL/identity overhead.
        for(List<Mutation> table:tables.values()){int overhead=body(table.get(0).schema).size();for(Mutation mutation:table)if(encoded(mutation).length>settings.http.maximumRequestBytes-overhead)throw new IllegalArgumentException("CLICKHOUSE_ROW_LIMIT");}
        for(List<Mutation> table:tables.values()){
            SchemaRecord schema=table.get(0).schema;ClickHouseRowBinary.Buffer batch=body(schema);int count=0;
            for(Mutation mutation:table){byte[] row=encoded(mutation);if(row.length>batch.remaining()&&count>0){client.execute(batch.toByteArray());batch=body(schema);count=0;}batch.write(row,0,row.length);count++;}
            if(count>0)client.execute(batch.toByteArray());verify(schema);
        }
    }
    @Override public void publish(List<Message> messages)throws Exception{
        if(rootUuid==null)throw new IllegalStateException("PUBLICATION_NOT_PREPARED");if(messages==null||messages.isEmpty())throw new IllegalArgumentException("CLICKHOUSE_EMPTY_BATCH");root(false);verifyReceipt();List<MessageEvent> events=new ArrayList<>();Set<String> verifiedSchemas=new HashSet<>();
        // Validate every row in this batch before issuing its first data write.
        for(Message message:messages){MessageEvent event=Codec.decode(new String(message.body,StandardCharsets.UTF_8),MessageEvent.class);if(!event.supportedFormat()||!settings.pipelineId.equals(event.pipelineId)||!settings.subscriptionId.equals(event.subscriptionId)||!settings.generation.equals(event.generation)||!Objects.equals(message.id,event.id))throw new IllegalArgumentException("CLICKHOUSE_EVENT_IDENTITY_MISMATCH");
            if(Arrays.asList("ROW","SNAPSHOT_ROW").contains(event.kind)){SchemaRecord schema=schema(message.destination,true);if(!schema.schema.id.equals(event.tableId)||schema.schema.version!=event.schemaVersion||event.change==null)throw new IllegalStateException("CLICKHOUSE_ROW_SCHEMA_CHANGED");event.change.validate();if(event.sequence<0||event.ordinal<0)throw new IllegalArgumentException("CLICKHOUSE_ROW_VERSION_INVALID");for(List<Cell> image:Arrays.asList(event.change.before,event.change.after))if(image!=null)ClickHouseRowBinary.row(schema.schema.columns,image,settings.http.maximumRequestBytes);if(verifiedSchemas.add(schema.channel))verify(schema);}
            else if(!Arrays.asList("SCHEMA","BEGIN","COMMIT","SNAPSHOT_BEGIN","SNAPSHOT_END").contains(event.kind))throw new IllegalArgumentException("CLICKHOUSE_EVENT_KIND_UNSUPPORTED");events.add(event);
        }
        List<Mutation> mutations=new ArrayList<>();
        for(int i=0;i<events.size();i++){MessageEvent event=events.get(i);if(event.kind.equals("SCHEMA")){create(event);continue;}if(!event.kind.equals("ROW")&&!event.kind.equals("SNAPSHOT_ROW"))continue;
            SchemaRecord schema=schema(messages.get(i).destination,true);BigInteger version=event.kind.equals("SNAPSHOT_ROW")?BigInteger.ZERO:BigInteger.valueOf(event.sequence).shiftLeft(32).add(BigInteger.valueOf(event.ordinal).shiftLeft(1));Change change=event.change;
            if(change.before!=null&&(change.after==null||!Objects.equals(event.beforeKey,event.afterKey)))mutations.add(new Mutation(schema,event.beforeKey,version,true,change.before));
            if(change.after!=null)mutations.add(new Mutation(schema,event.afterKey,event.kind.equals("SNAPSHOT_ROW")?version:version.add(BigInteger.ONE),false,change.after));
        }
        write(mutations);
        String id=messages.get(messages.size()-1).id,hash=batchHash(messages);save("RECEIPT",id,hash,"");if(load("RECEIPT",id,hash)==null)throw new IllegalStateException("CLICKHOUSE_RECEIPT_NOT_OBSERVED");root(false);receiptId=id;receiptHash=hash;
    }
    @Override public void close(){client.close();}
}
