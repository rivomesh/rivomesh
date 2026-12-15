package io.github.rivomesh.cdc;

import java.util.*;

/** Implementations return after their native publication/materialization confirmation. */
public interface ConfirmedPublisher extends AutoCloseable {
    final class Message {
        public String destination,key,id;
        public byte[] body;
        public Map<String,String> headers=new TreeMap<>();
    }
    void prepare(Set<String> destinations)throws Exception;
    /** Previously acknowledged destinations must already exist; never recreate them at an old checkpoint. */
    void require(Set<String> destinations)throws Exception;
    /** Stable cluster identity when the protocol exposes one; never a transient server/node ID. */
    default String identity()throws Exception{return null;}
    /** Restore the last durable native confirmation before resource preparation or any writes. */
    default void resumeProgress(String progress)throws Exception{if(progress!=null)throw new IllegalStateException("PUBLICATION_TRANSPORT_PROGRESS_UNSUPPORTED");}
    default boolean requiresProgress(){return false;}
    /** An established offline introduction must have a durable broker receipt. */
    default boolean requiresIntroducedProgress(){return false;}
    /** Separately admitted introduction of a new destination at a retained task position. */
    default boolean supportsOfflineStart(){return false;}
    /** Consult the journal's introduction state when this publisher starts with no saved progress. */
    default boolean reviewsOfflineIntroduction(){return supportsOfflineStart();}
    default void prepareNewAtRetainedCut()throws Exception{throw new IllegalStateException("PUBLICATION_OFFLINE_START_UNSUPPORTED");}
    default String confirmedProgress()throws Exception{return null;}
    default void verifyRetained(String progress,String identityHash,String event,String kind)throws Exception{
        throw new IllegalStateException("PUBLICATION_RETAINED_RECEIPT_UNSUPPORTED");
    }
    /** Publication profile that binds its initial receipt before admitting traffic. */
    interface InitialProgress extends ConfirmedPublisher {
        default boolean requiresOfflineIntroduction() { return true; }

        default String initialProgressRequiresIntroductionCode() {
            return "PUBLICATION_INITIAL_PROGRESS_REQUIRES_INTRODUCTION";
        }

        void prepareInitialProgress() throws Exception;
    }
    /** Publication profile that proves a retained commit and installs the first durable marker. */
    interface RetainedCut extends ConfirmedPublisher {
        String introductionEventKey();
        void requireVacantIntroduction() throws Exception;
        MessageEvent requireIntroductionCut(String progress, String identityHash, String event) throws Exception;
        void prepareLocalIntroduction(boolean identityPinned, Message marker) throws Exception;
    }
    void publish(List<Message> messages)throws Exception;
    @Override void close()throws Exception;
}
