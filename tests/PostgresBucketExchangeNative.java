package io.github.rivomesh.cdc;

import io.github.rivomesh.PipelineConfig;

import java.nio.file.Path;
import java.util.UUID;

/** Injects a process halt at native protocol checkpoints without altering the execution path. */
public final class PostgresBucketExchangeNative {
    public static void main(String[] args) throws Exception {
        var original = PipelineConfig.load(Path.of(args[0]));
        var candidate = PipelineConfig.load(Path.of(args[1]));
        if (args.length == 2) {
            System.out.println(Codec.encode(PostgresBucketExchange.review(original, candidate)));
            return;
        }
        var result = PostgresBucketExchange.execute(original, candidate, Path.of(args[2]), UUID.fromString(args[3]),
                args[4], true, Boolean.parseBoolean(args[5]), step -> {
                    if (step.equals(args[6])) Runtime.getRuntime().halt(86);
                });
        System.out.println(Codec.encode(result));
    }
}
