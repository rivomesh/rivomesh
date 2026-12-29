package io.github.rivomesh.platform;

import io.github.rivomesh.Model;
import io.github.rivomesh.platform.WorkspaceMutationLedger.Claim;
import io.github.rivomesh.platform.WorkspaceMutationReviews.Proposal;
import java.io.IOException;
import java.util.List;
import java.util.UUID;

/** Atomically reserve both the plan and its scoped request ID before permitting dispatch. */
interface WorkspaceClaimStore {
    Object lock();
    Proposal review(String key) throws IOException;
    boolean review(String key,Proposal expected,Proposal next) throws IOException;
    Claim find(String key) throws IOException;
    boolean reserve(String key,String request,Claim claim) throws IOException;
    boolean replace(String key,Claim prior,Claim updated) throws IOException;

    record Local(WorkspaceWriteStore store) implements WorkspaceClaimStore {
        public Object lock() { return store; }
        public Proposal review(String key) throws IOException { return store.read(key,Proposal.class); }
        public boolean review(String key,Proposal expected,Proposal next) throws IOException {
            synchronized (store) {
                if (!java.util.Objects.equals(expected,review(key))) return false;
                store.put(key,next);
                return true;
            }
        }
        public Claim find(String key) throws IOException { return store.read(key,Claim.class); }

        public boolean reserve(String key,String request,Claim claim) throws IOException {
            // A crash before writing the plan cannot have dispatched the operation.
            String digest=store.read(request,String.class);
            if (digest!=null && !digest.equals(claim.digest())) return false;
            if (digest==null) store.put(request,claim.digest());
            store.put(key,claim);
            return true;
        }
        public boolean replace(String key,Claim prior,Claim updated) throws IOException {
            store.put(key,updated);
            return true;
        }
    }

    record Replicated(RatisControlStore store, ControlCipher cipher) implements WorkspaceClaimStore {
        private static final String PREFIX="workspace-write/mutations/";
        public Object lock() { return this; }

        private Proposal proposal(String key,RatisControlStore.Value value) throws IOException {
            return value.revision()==0 ? null : Model.JSON.readValue(cipher.open(PREFIX+key,value.value()),Proposal.class);
        }
        public Proposal review(String key) throws IOException { return proposal(key,store.value(PREFIX+key)); }
        public boolean review(String key,Proposal expected,Proposal next) throws IOException {
            var value=store.value(PREFIX+key);
            if (!java.util.Objects.equals(expected,proposal(key,value))) return false;
            var mutation=new RatisControlStore.Mutation(UUID.randomUUID(),List.of(change(key,value.revision(),next)));
            return store.mutate(mutation).status()==RatisControlStore.Status.APPLIED;
        }

        private Claim decode(String key,RatisControlStore.Value value) throws IOException {
            return value.revision()==0 ? null : Model.JSON.readValue(cipher.open(PREFIX+key,value.value()),Claim.class);
        }
        public Claim find(String key) throws IOException { return decode(key,store.value(PREFIX+key)); }

        private RatisControlStore.Change change(String key,long revision,Object data) throws IOException {
            return new RatisControlStore.Change(PREFIX+key,revision,
                    cipher.seal(PREFIX+key,Model.JSON.writeValueAsString(data)));
        }
        public boolean reserve(String key,String request,Claim claim) throws IOException {
            var mutation=new RatisControlStore.Mutation(UUID.randomUUID(),
                    List.of(change(key,0,claim),change(request,0,claim.digest())));
            return store.mutate(mutation).status()==RatisControlStore.Status.APPLIED;
        }
        public boolean replace(String key,Claim prior,Claim updated) throws IOException {
            var value=store.value(PREFIX+key);
            if (!prior.equals(decode(key,value))) return false;
            var mutation=new RatisControlStore.Mutation(UUID.randomUUID(),
                    List.of(change(key,value.revision(),updated)));
            return store.mutate(mutation).status()==RatisControlStore.Status.APPLIED;
        }
    }
}
