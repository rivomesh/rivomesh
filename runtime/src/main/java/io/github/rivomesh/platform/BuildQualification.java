package io.github.rivomesh.platform;

import io.github.rivomesh.api.ReplicationProfile;
import io.github.rivomesh.cdc.Codec;
import java.nio.file.*;
import java.security.MessageDigest;
import java.util.*;

/** Operator-pinned output of recovery/release.py. Never infer certification across builds or scopes. */
final class BuildQualification {
    record Scope(String version, String topology, String report, String sha256, List<String> missing,
                 List<String> passed, boolean failoverSupported) {}
    record Route(String product,String role,String routeId,String declared,List<Scope> scopes,boolean liveComplete,
                 List<String> required, FidelityEvidence.Coverage fidelity) {}
    record Matrix(String artifactSha256,int missing,List<Route> routes) {}
    private record Key(String product,String role,String route) {}
    private static final Map<Key,Route> INDEX = load();
    private static String artifact;

    private static String digest(Path path)throws Exception{
        var hash=MessageDigest.getInstance("SHA-256");
        try(var stream=Files.newInputStream(path)){
            byte[] buffer=new byte[65536];
            for(int n;(n=stream.read(buffer))!=-1;)hash.update(buffer,0,n);
        }
        return HexFormat.of().formatHex(hash.digest());
    }

    private static Map<Key,Route> load(){
        String location=System.getProperty("rivomesh.qualification.matrix");
        String expected=System.getProperty("rivomesh.qualification.sha256");
        if(location==null && expected==null)return Map.of();
        try{
            Path jar=Path.of(BuildQualification.class.getProtectionDomain().getCodeSource().getLocation().toURI());
            byte[] bytes;
            try(var input=Files.newInputStream(Path.of(location))){
                bytes=input.readNBytes(4194305);
            }
            if(bytes.length>4194304 || !HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(bytes)).equals(expected))
                throw new IllegalArgumentException("QUALIFICATION_PIN");
            var matrix=Codec.JSON.readValue(bytes,Matrix.class);
            artifact=digest(jar);
            if(!artifact.equals(matrix.artifactSha256()) || matrix.routes().isEmpty())
                throw new IllegalArgumentException("QUALIFICATION_BUILD");
            var index=new HashMap<Key,Route>();
            for(var route:matrix.routes()){
                var key=new Key(route.product(),route.role(),route.routeId());
                if(index.put(key,route)!=null || route.required().isEmpty())throw new IllegalArgumentException("QUALIFICATION_ROUTE");
                var seen=new HashSet<List<String>>();
                for(var scope:route.scopes()){
                    var missing=new TreeSet<>(route.required());
                    if(scope.failoverSupported())missing.add("FAILOVER");
                    missing.removeAll(scope.passed());
                    if(scope.version().isBlank() || scope.topology().isBlank() || !scope.sha256().matches("[a-f0-9]{64}")
                            || !seen.add(List.of(scope.version(),scope.topology())) || !List.copyOf(missing).equals(scope.missing()))
                        throw new IllegalArgumentException("QUALIFICATION_SCOPE");
                }
                if(route.liveComplete()!=(!route.scopes().isEmpty() && route.scopes().stream().allMatch(s->s.missing().isEmpty())))
                    throw new IllegalArgumentException("QUALIFICATION_INCOMPLETE");
            }
            return Map.copyOf(index);
        }catch(Exception e){throw new IllegalStateException("INVALID_BUILD_QUALIFICATION",e);}
    }

    // A pinned matrix cannot reduce the checks defined by recovery/release.py.
    private static List<String> required(ReplicationProfile profile) {
        var checks = new TreeSet<>(Set.of("REAL_INSTANCE","TASK","READBACK","RESTART"));
        profile.operations().forEach(o -> checks.add(o.name()));
        profile.capabilities().forEach(c -> checks.add(c.name()));
        if (!Collections.disjoint(checks, Set.of("INCREMENTAL","INCREMENTAL_APPLY","STREAM_CONSUME","STREAM_PUBLISH")))
            checks.add("REPLAY");
        if (checks.contains("INCREMENTAL") || checks.contains("STREAM_CONSUME"))
            checks.addAll(List.of("GAP_REJECTED","IDENTITY_CHANGED"));
        if (checks.contains("SNAPSHOT_AND_INCREMENTAL")) checks.add("HANDOFF");
        if (profile.mechanism()!=null && Set.of("TRANSACTION_LOG","LOGICAL_REPLICATION","DATABASE_CDC",
                "TRANSACTIONAL_OUTBOX").contains(profile.mechanism().name())) checks.add("ROLLBACK");
        return List.copyOf(checks);
    }

    static Map<String,Object> fidelity(String product, String role, String routeId) {
        var route = INDEX.get(new Key(product, role, routeId));
        if (route == null || route.fidelity() == null)
            return Map.of("types", List.of(), "results", List.of(), "reports", List.of());
        var evidence = route.fidelity();
        return Map.of("types", evidence.types(), "results", evidence.evaluate(artifact, route.scopes()),
                "reports", evidence.reports());
    }

    static List<Map<String,Object>> scopes(String product,String role,ReplicationProfile profile){
        if(INDEX.isEmpty())return List.of();
        var route=INDEX.get(new Key(product,role,profile.routeId()));
        if(route==null || !required(profile).equals(route.required()) || !profile.verification().name().equals(route.declared()))
            throw new IllegalStateException("QUALIFICATION_ROUTE_MISMATCH");
        return route.scopes().stream().map(scope->Map.<String,Object>of(
                "artifactSha256",artifact,"version",scope.version(),"topology",scope.topology(),
                "status",scope.missing().isEmpty()?"VERIFIED":"PARTIALLY_VERIFIED",
                "checks",scope.passed(),"missing",scope.missing(),"reportSha256",scope.sha256(),
                "failoverSupported",scope.failoverSupported())).toList();
    }
}
