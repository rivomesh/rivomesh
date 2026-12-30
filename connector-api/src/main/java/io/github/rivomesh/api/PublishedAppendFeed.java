package io.github.rivomesh.api;

import io.github.rivomesh.cdc.*;
import java.util.*;

/** Product opt-in for immutable baseline tables with a producer-published, contiguous append log. */
public interface PublishedAppendFeed {
    String ROUTE = "APPEND_FEED";

    interface Database extends DatabaseSourceProvider<DatabaseSourceProvider.NativeSettings>, CaptureProvider {
        @Override default void validateTask(TaskScope.Source scope) {
            for (var target : scope.targets()) {
                if (target == null) continue;
                if (target.messaging() || target.materialized() && !(product().equals(target.product())
                        && target.mode() == TaskScope.Mode.SNAPSHOT_AND_INCREMENTAL))
                    throw new IllegalArgumentException("CATALOG_ANALYTICAL_SOURCE_TARGET_UNSUPPORTED");
            }
        }

        @Override default Map<String,Factory> captureFactories() {
            if (PublishedAppendFeed.find(product()) == null) return Map.of();
            return Map.of(ROUTE, context -> {
                var input = context.settings();
                PublishedAppendFeed.validate(input.namespaces(), input.sourceTables());
                var login = input.login();
                var settings = new NativeSettings(input.clusterId(), login.endpoint(), login.username(),
                        login.credential(), input.expectedVersion(), true, true, input.namespaces(), input.sourceTables());
                validate(settings, context.maxRows());
                return open(settings, new DatabaseSourceProvider.Context(context.journalNamespace(), null,
                        context.maxRows(), input.namespaces(), input.sourceTables(), login.jdbc()));
            });
        }
    }

    String PROTOCOL="PUBLISHED_APPEND_V1";
    String NOTE=" Development profile: one frozen baseline plus published insert, update and delete images from rm_feed_head and rm_feed_<table>. Only published full images are captured.";
    String NOTEZH=" 另支持单表冻结全量基线加增删改增量（开发验证）。上游须发布 rm_feed_head 和 rm_feed_表名，更新需完整前后镜像，删除需完整前镜像，不捕获未发布的操作。";
    String product();

    /** Whether the product materializer accepts this feed's baseline and change images. */
    default boolean supportsSameProductApply() { return false; }

    SourceAdapter attach(SourceAdapter snapshot,String endpoint,String user,String credential,String cluster,int maxRows)throws Exception;

    static PublishedAppendFeed find(String product){
        return Registry.PROVIDERS.get(product);
    }
    final class Registry {
        private Registry(){}
        private static final Map<String,PublishedAppendFeed> PROVIDERS=ServiceLoader.load(PublishedAppendFeed.class)
                .stream().map(ServiceLoader.Provider::get).collect(java.util.stream.Collectors.toUnmodifiableMap(
                        PublishedAppendFeed::product,v->v));
    }
    static void validate(List<String> databases,Map<String,List<String>> tables){
        if(databases.size()!=1||tables.size()!=1||!tables.containsKey(databases.getFirst())
                ||tables.get(databases.getFirst()).size()!=1
                ||!RestrictedJdbcQueryProvider.catalogIdentifier(databases.getFirst())
                ||!tables.get(databases.getFirst()).getFirst().matches("[a-z_][a-z_0-9]{0,47}"))
            throw new IllegalArgumentException("CATALOG_CHANGE_TABLE_REQUIRED");
    }
}
