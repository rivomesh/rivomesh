package io.github.rivomesh.cdc;

import io.github.rivomesh.PipelineConfig;
import java.nio.file.Path;
import java.util.UUID;

public final class PostgresBucketExpansionNative {
    public static void main(String[] args) throws Exception {
        var before = PipelineConfig.load(Path.of(args[0]));
        var after = PipelineConfig.load(Path.of(args[1]));
        if (args.length == 2) {
            System.out.println(Codec.encode(PostgresBucketExpansion.review(before, after)));
            return;
        }
        var result = PostgresBucketExpansion.execute(before, after, Path.of(args[2]), UUID.fromString(args[3]),
                args[4], true, Boolean.parseBoolean(args[5]), step -> {
                    if (step.equals(args[6])) Runtime.getRuntime().halt(86);
                });
        System.out.println(Codec.encode(result));
    }
}
