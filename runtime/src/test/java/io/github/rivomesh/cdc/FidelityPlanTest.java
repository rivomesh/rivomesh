package io.github.rivomesh.cdc;

import io.github.rivomesh.api.FidelityProvider;
import io.github.rivomesh.api.FidelityProvider.*;
import io.github.rivomesh.cdc.FidelityPlan.*;
import io.github.rivomesh.cdc.FidelityPolicy.Requirement;
import org.junit.jupiter.api.Test;
import java.util.*;
import static io.github.rivomesh.api.ReplicationProfile.ChangeOperation.*;
import static org.junit.jupiter.api.Assertions.*;

class FidelityPlanTest {
    private record Fixture(String rejected) implements FidelityProvider {
        public Optional<Description> describe(Scope scope) {
            return Optional.of(new Description(1, scope, new Descriptor("table","orders","table","relation",
                    Map.of(), List.of(),"utf8")));
        }
        public Optional<Claim> compare(Check check, Description source, Description target) {
            if (check.stage().equals(rejected)) return Optional.empty();
            if (check.dimension().equals(rejected))
                return Optional.of(new Claim(Grade.LOSSY,"KEY_COLLISION","FIX_COLLATION",List.of()));
            return Optional.of(new Claim(Grade.EXACT,"OK","",List.of()));
        }
    }

    private Input input(String id, String revision, String rejected) {
        var route = new Route(id,"log","online","combined","native","1", Policy.AUTO,
                List.of(DELETE, TRUNCATE), switch(rejected) {
                    case "DELETE" -> List.of(TRUNCATE);
                    case "TRUNCATE" -> List.of(DELETE);
                    default -> List.of(DELETE,TRUNCATE);
                }, List.of(new Requirement(new Check("log","id","snapshot","type"), null),
                        new Requirement(new Check("log","id","decode","type"), null),
                        new Requirement(new Check("log","id","apply","collation"), null)));
        var facet = new Fixture(rejected);
        return new Input(route, new Scope("stub","1","sql","single","src","1"),
                new Scope("stub","1","sql","single",id,revision), facet, facet, facet);
    }

    @Test void oneBlockedTargetPreventsActivation() {
        for (var reason : List.of("DELETE","TRUNCATE","decode","collation")) {
            var plan = FidelityPlan.inspect(Set.of("a","b"), List.of(input("a","1",""), input("b","1",reason)));
            assertEquals(Policy.STRICT_NATIVE, plan.policy("a"));
            assertTrue(plan.assessment("a").exact());
            assertFalse(plan.assessment("b").exact());
            assertThrows(IllegalStateException.class, plan::reference);
        }
        assertThrows(IllegalArgumentException.class, () ->
                FidelityPlan.inspect(Set.of("a","b"), List.of(input("a","1",""))));
    }

    @Test void orderDoesNotChangeReferenceButRebuiltObjectDoes() {
        var ids = Set.of("a","b");
        var a = input("a","1","");
        var b = input("b","1","");
        var ref = FidelityPlan.inspect(ids, List.of(a,b)).reference();
        var saved = Codec.decode(Codec.encode(ref), Reference.class);
        saved.verify(FidelityPlan.inspect(ids, List.of(b,a)));
        assertThrows(IllegalStateException.class, () -> saved.verify(
                FidelityPlan.inspect(ids, List.of(a,input("b","2","")))));
        assertThrows(IllegalArgumentException.class, () -> new Reference(2, ref.digest()));
    }
}
