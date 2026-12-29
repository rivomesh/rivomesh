package io.github.rivomesh.platform;

import io.github.rivomesh.api.JdbcWorkspaceProvider.CompletionProfile;
import io.github.rivomesh.api.JdbcWorkspaceProvider.EditorDialect;

import java.io.IOException;
import java.util.List;
import java.util.Properties;
import java.util.concurrent.ConcurrentHashMap;

/** Optional connector resources for editor hints only. No SQL execution policy. */
record SqlEditorProfiles(EditorDialect dialect, CompletionProfile hints) {
    private static final SqlEditorProfiles EMPTY = new SqlEditorProfiles(null, null);
    private static final ConcurrentHashMap<String, SqlEditorProfiles> CACHE = new ConcurrentHashMap<>();

    static SqlEditorProfiles find(String product) {
        if (product == null || !product.matches("[A-Z][A-Z0-9_]{0,63}")) return EMPTY;
        return CACHE.computeIfAbsent(product, SqlEditorProfiles::read);
    }

    private static SqlEditorProfiles read(String product) {
        String resource = "/META-INF/rivomesh/sql-editor-v1/" + product + ".properties";
        try (var input = SqlEditorProfiles.class.getResourceAsStream(resource)) {
            if (input == null) return EMPTY;
            Properties values = new Properties();
            values.load(input);
            String dialect = values.getProperty("dialect");
            return new SqlEditorProfiles(dialect == null ? null : EditorDialect.valueOf(dialect),
                    new CompletionProfile(1, values.getProperty("quote"),
                            List.of(values.getProperty("keywords").split(",")),
                            List.of(values.getProperty("functions").split(","))));
        } catch (IOException | RuntimeException invalid) {
            System.getLogger(SqlEditorProfiles.class.getName()).log(System.Logger.Level.WARNING,
                    "Ignoring invalid SQL editor hints for {0}", product);
            return EMPTY;
        }
    }
}
