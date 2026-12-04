package io.github.rivomesh.acceptance;

import io.github.rivomesh.api.AnalyticalTargetProvider;

import java.util.Arrays;
import java.util.ServiceLoader;

/** Run with the connector API and any subset of the analytical product JARs. */
public final class AnalyticalModuleDiscovery {
    private AnalyticalModuleDiscovery() {}

    public static void main(String[] expected) {
        var names = ServiceLoader.load(AnalyticalTargetProvider.class).stream()
                .map(provider -> provider.get().profile().product()).sorted().toList();
        if (!names.equals(Arrays.stream(expected).sorted().toList()))
            throw new AssertionError("Unexpected analytical providers: " + names);
        System.out.println("Provider discovery: " + names);
    }
}
