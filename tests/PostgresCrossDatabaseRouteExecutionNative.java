package io.github.rivomesh.cdc;

import io.github.rivomesh.PipelineConfig;

import java.nio.file.Path;

/** Harness injects process loss at native commit boundaries without adapting the production protocol. */
public final class PostgresCrossDatabaseRouteExecutionNative {
    public static void main(String[] args) throws Exception {
        var original = PipelineConfig.load(Path.of(args[0]));
        var candidate = PipelineConfig.load(Path.of(args[1]));
        var result = PostgresCrossDatabaseRouteExecution.execute(original, candidate, Path.of(args[2]), args[3],
                Path.of(args[4]), Boolean.parseBoolean(args[5]), Boolean.parseBoolean(args[6]), step -> {
                    if (step.name().equals(args[7])) Runtime.getRuntime().halt(86);
                });
        System.out.println(Codec.encode(result));
    }
}
