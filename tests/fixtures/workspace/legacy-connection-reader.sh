#!/usr/bin/env bash
# Run the previous release's real decoder against a synthetic connection, without a live cluster.
set -euo pipefail
jar=${1:-runtime/target/rivomesh-app-0.1.0-SNAPSHOT.jar}
revision=${2:-cba695b3}
work=$(mktemp -d)
trap 'rm -rf "$work"' EXIT
src=runtime/src/main/java/io/github/rivomesh/platform
for name in ConnectionRegistry SavedConnectionV1; do
  git show "$revision:$src/$name.java" > "$work/$name.java"
done
cat > "$work/LegacyRead.java" <<'JAVA'
package io.github.rivomesh.platform;
import java.util.Map;
import java.nio.file.*;
class LegacyRead {
    public static void main(String[] args) throws Exception {
        var path=Path.of(args[1]);
        if(args[0].equals("write")) {
            var entry=new ConnectionRegistry.Definition("events","rev","events","KAFKA","local","","","t","t",null,
                    Map.of(ConnectionRegistry.Role.SOURCE,new ConnectionRegistry.RoleSettings(null,null,null,null,null,Map.of())));
            Files.writeString(path,SavedConnectionV1.encode(entry));
        } else {
            SavedConnectionV1.decode("events",Files.readString(path));
        }
    }
}
JAVA
javac --release 21 -proc:none -cp "$jar" -d "$work" "$work"/*.java
main=io.github.rivomesh.platform.LegacyRead
java -cp "$work:$jar" "$main" write "$work/row"
java -cp "$jar:$work" "$main" read "$work/row"
java -cp "$work:$jar" "$main" read "$work/row"
echo 'PASS both readers accept an unmodified legacy connection'
cat > "$work/NewGrant.java" <<'JAVA'
package io.github.rivomesh.platform;
import java.nio.file.*;
import io.github.rivomesh.Model;
class NewGrant {
    public static void main(String[] args) throws Exception {
        var path=Path.of(args[0]);
        var row=SavedConnectionV1.decode("events",Files.readString(path));
        var grant=new WorkspaceReadAccess("north","rev","MESSAGE_DIRECTORY_V1","v1","admin","t",true);
        var saved=new ConnectionRegistry.Definition(row.id(),row.revision(),row.name(),row.product(),row.endpoint(),
                row.username(),row.credential(),row.createdAt(),row.updatedAt(),null,row.roles(),null,null,grant);
        Files.writeString(path,SavedConnectionV1.encode(saved));
        if(!grant.equals(SavedConnectionV1.decode("events",Files.readString(path)).workspaceAccess()))
            throw new AssertionError();
        Files.writeString(path,SavedConnectionV1.encodeCluster(saved));
    }
}
JAVA
javac --release 21 -proc:none -cp "$jar" -d "$work" "$work/NewGrant.java"
java -cp "$jar:$work" io.github.rivomesh.platform.NewGrant "$work/row"
java -cp "$work:$jar" "$main" read "$work/row"
echo 'PASS legacy decoder reads the current cluster connection after a grant'
