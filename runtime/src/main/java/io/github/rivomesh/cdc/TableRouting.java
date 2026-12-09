package io.github.rivomesh.cdc;

import io.github.rivomesh.api.JdbcTargetProvider.RecoveryCapability;

import com.fasterxml.jackson.annotation.JsonInclude;
import io.github.rivomesh.TargetOwnership;

import java.nio.charset.StandardCharsets;
import java.util.Collection;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.TreeSet;

/** The physical route belongs to a destination. The schema and identity in the journal belong to the source. */
public final class TableRouting implements io.github.rivomesh.api.AnalyticalRouting {
    public record Rule(String sourceDatabase,String sourceTable,String targetNamespace,String targetTable,
                       @JsonInclude(JsonInclude.Include.NON_NULL) String shardKey,
                       @JsonInclude(JsonInclude.Include.NON_NULL) Integer shardCount,
                       @JsonInclude(JsonInclude.Include.NON_NULL) List<String> shardSchemas,
                       @JsonInclude(JsonInclude.Include.NON_NULL) Integer shardBucket) {
        public Rule{
            if(shardSchemas!=null)shardSchemas=List.copyOf(shardSchemas);
        }
        public Rule(String sourceDatabase,String sourceTable,String targetNamespace,String targetTable){
            this(sourceDatabase,sourceTable,targetNamespace,targetTable,null,null,null,null);
        }
        public boolean sharded(){return shardKey!=null||shardCount!=null||shardSchemas!=null||shardBucket!=null;}
    }
    public record HashShards(String key,List<Destination> partitions) {}
    public record ShardBucket(String key,int count,int bucket) {
        public boolean includes(TableSchema table,List<Cell> row){
            if(row==null)return false;
            var value=row.get(table.column(key));
            if(value==null||!value.present||value.value==null)
                throw new IllegalArgumentException("SHARD_BUCKET_KEY_MISSING");
            return Math.floorMod(Long.parseLong(value.value),count)==bucket;
        }
    }
    public record Destination(String namespace,String table) implements io.github.rivomesh.api.AnalyticalRouting.Destination {}
    private record Source(String database,String table) {}

    private final Map<String,String> defaults;
    private final Map<Source,Destination> explicit;
    private final Map<Source,HashShards> sharded;
    private final Map<Source,ShardBucket> buckets;
    private final boolean explicitOnly;
    private final io.github.rivomesh.api.JdbcSqlTarget sqlTarget;
    private final Set<String> namespaces;

    public TableRouting(Map<String,String> defaults,List<Rule> rules,boolean explicitOnly,
                        TargetProduct product,String metadataNamespace) {
        this(defaults, rules, explicitOnly, product, metadataNamespace, product.wireId());
    }

    public TableRouting(Map<String,String> defaults,List<Rule> rules,boolean explicitOnly,
                        TargetProduct product,String metadataNamespace,String productId) {
        if(rules==null||explicitOnly&&rules.isEmpty())throw new IllegalArgumentException("TABLE_ROUTES_REQUIRED");
        boolean analytical = AnalyticalTargets.legacy(productId);
        sqlTarget=JdbcVendorProfiles.sqlTarget(productId);
        int legacyLimit=JdbcTargets.legacyRoutedIdentifierBytes(product,productId);
        int identifierBytes=legacyLimit>0?legacyLimit:63;
        if((explicitOnly||!rules.isEmpty())&&!analytical&&!product.nativeCompatibilityCatalog()&&JdbcVendorProfiles.pgTarget(productId)==null&&(sqlTarget==null||!sqlTarget.supportsTableRouting())
                &&!product.usesProductSessionWriter()&&product!=TargetProduct.PROVIDED_JDBC&&legacyLimit==0)
            throw new IllegalArgumentException("TABLE_ROUTING_TARGET_UNSUPPORTED");
        this.defaults=Map.copyOf(defaults);
        this.explicitOnly=explicitOnly;
        boolean sharedNamespace=sqlTarget!=null&&sqlTarget.usesConnectedDatabase();
        var planned=new HashMap<Source,Destination>();
        var layouts=new HashMap<Source,HashShards>();
        var assigned=new HashMap<Source,ShardBucket>();
        var occupied=new HashSet<Destination>();
        var scopes=new TreeSet<String>();
        if(!explicitOnly)scopes.addAll(defaults.values());
        for(Rule rule:rules){
            if(rule==null||!validSource(rule.sourceDatabase())||!defaults.containsKey(rule.sourceDatabase())||!validSource(rule.sourceTable()))
                throw new IllegalArgumentException("TABLE_ROUTE_SOURCE_INVALID");
            validateIdentifier(rule.targetNamespace(),identifierBytes);
            validateIdentifier(rule.targetTable(),identifierBytes);
            if (analytical)
                AnalyticalTargets.operations(productId).validateLegacyRoute(rule.targetNamespace(), rule.targetTable());
            if (sqlTarget!=null) sqlTarget.validateNamespaces(metadataNamespace,List.of(rule.targetNamespace()));
            if((!sharedNamespace&&rule.targetNamespace().equalsIgnoreCase(metadataNamespace))
                    ||TargetOwnership.reserved(rule.targetTable())
                    ||(sqlTarget!=null&&sqlTarget.reservedTableName(rule.targetTable())))
                throw new IllegalArgumentException("TABLE_ROUTE_DESTINATION_RESERVED");
            var destination=new Destination(rule.targetNamespace(),rule.targetTable());
            var source=new Source(rule.sourceDatabase(),rule.sourceTable());
            if(planned.put(source,destination)!=null)throw new IllegalArgumentException("TABLE_ROUTE_SOURCE_DUPLICATE");
            if(!occupied.add(folded(destination)))throw new IllegalArgumentException("TABLE_ROUTE_COLLISION");
            if(rule.sharded()){
                if(!JdbcTargets.supportsRecovery(productId, RecoveryCapability.HASH_PARTITIONS)||!validSource(rule.shardKey())||rule.shardCount()==null
                        ||!validShardCount(rule.shardCount())
                        ||rule.shardSchemas()!=null&&rule.shardSchemas().size()!=rule.shardCount()
                        ||rule.shardBucket()!=null&&(rule.shardSchemas()!=null||rule.shardBucket()<0||rule.shardBucket()>=rule.shardCount()))
                    throw new IllegalArgumentException("HASH_SHARD_ROUTE_INVALID");
                if(rule.shardBucket()!=null){
                    assigned.put(source,new ShardBucket(rule.shardKey(),rule.shardCount(),rule.shardBucket()));
                    scopes.add(destination.namespace());
                    continue;
                }
                var partitions=new java.util.ArrayList<Destination>();
                for(int remainder=0;remainder<rule.shardCount();remainder++){
                    String childName=destination.table()+"_p"+remainder;
                    validateIdentifier(childName,identifierBytes);
                    String schema=rule.shardSchemas()==null?destination.namespace():rule.shardSchemas().get(remainder);
                    validateIdentifier(schema,identifierBytes);
                    if(schema.equalsIgnoreCase(metadataNamespace))throw new IllegalArgumentException("TABLE_ROUTE_DESTINATION_RESERVED");
                    Destination child=new Destination(schema,childName);
                    scopes.add(schema);
                    if(!occupied.add(folded(child)))throw new IllegalArgumentException("TABLE_ROUTE_COLLISION");
                    partitions.add(child);
                }
                layouts.put(source,new HashShards(rule.shardKey(),List.copyOf(partitions)));
            }
            scopes.add(destination.namespace());
        }
        explicit=Map.copyOf(planned);
        sharded=Map.copyOf(layouts);
        buckets=Map.copyOf(assigned);
        namespaces=Set.copyOf(scopes);
    }

    static boolean validShardCount(int count){return count>=2&&count<=32;}

    public boolean configured(){return !explicit.isEmpty();}

    public Set<String> namespaces(){return namespaces;}

    public HashShards shards(TableSchema table){return sharded.get(new Source(table.database,table.name));}

    public ShardBucket bucket(TableSchema table){return buckets.get(new Source(table.database,table.name));}

    public Destination resolve(TableSchema table){
        var destination=explicit.get(new Source(table.database,table.name));
        if(destination!=null||explicitOnly)return destination;
        String namespace=defaults.get(table.database);
        if(namespace!=null&&sqlTarget!=null
                &&(sqlTarget.usesConnectedDatabase()&&TargetOwnership.reserved(table.name)||sqlTarget.reservedTableName(table.name)))
            throw new IllegalArgumentException("TABLE_ROUTE_DESTINATION_RESERVED");
        return namespace==null?null:new Destination(namespace,table.name);
    }

    public boolean includes(TableSchema table){
        return explicitOnly?explicit.containsKey(new Source(table.database,table.name)):defaults.containsKey(table.database);
    }

    /** Compare explicit routes and fallback names against the entire source catalog before opening any sink. */
    public void verify(Collection<TableSchema> tables){
        verify(tables,true);
    }

    void verifyNames(Collection<TableSchema> tables){
        verify(tables,false);
    }

    private void verify(Collection<TableSchema> tables,boolean verifyKeyTypes){
        if(!configured())return;
        var missing=new HashSet<>(explicit.keySet());
        var occupied=new HashSet<Destination>();
        for(TableSchema table:tables){
            missing.remove(new Source(table.database,table.name));
            Destination destination=resolve(table);
            if(destination!=null&&!occupied.add(folded(destination)))
                throw new IllegalArgumentException("TABLE_ROUTE_COLLISION");
            var layout=shards(table);
            ShardBucket bucket=bucket(table);
            if(verifyKeyTypes&&bucket!=null)verifyKey(table,bucket.key());
            if(layout!=null){
                if(verifyKeyTypes)verifyKey(table,layout.key());
                for(Destination child:layout.partitions())
                    if(!occupied.add(folded(child)))throw new IllegalArgumentException("TABLE_ROUTE_COLLISION");
            }
        }
        if(!missing.isEmpty())throw new IllegalArgumentException("TABLE_ROUTE_SOURCE_NOT_FOUND");
    }

    private static void verifyKey(TableSchema table,String key){
        if(!table.primaryKey.contains(key))throw new IllegalArgumentException("HASH_SHARD_PRIMARY_KEY_REQUIRED");
        var field=table.columns.get(table.column(key));
        if(field.nullable||field.type!=TableSchema.Type.INT64)
            throw new IllegalArgumentException("HASH_SHARD_INTEGER_KEY_REQUIRED");
    }

    private static Destination folded(Destination destination){
        return new Destination(destination.namespace().toLowerCase(Locale.ROOT),destination.table().toLowerCase(Locale.ROOT));
    }

    private static boolean validSource(String value){
        return value!=null&&!value.isEmpty()&&value.indexOf('\0')<0;
    }

    private static void validateIdentifier(String value,int identifierBytes){
        if(!validSource(value)||value.getBytes(StandardCharsets.UTF_8).length>identifierBytes)
            throw new IllegalArgumentException("TARGET_IDENTIFIER_INVALID");
    }
}
