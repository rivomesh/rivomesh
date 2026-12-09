package io.github.rivomesh.cdc;

import java.util.Objects;

import static io.github.rivomesh.cdc.KafkaNoticeProtocol.*;

/** Publishes and reconciles a Kafka transaction against the persisted notice intent. */
final class KafkaNoticePublication {
    private final Ledger ledger;
    private final Broker broker;

    KafkaNoticePublication(Ledger ledger,Broker broker){
        this.ledger=Objects.requireNonNull(ledger);
        this.broker=Objects.requireNonNull(broker);
    }

    /** Returns null when recovery of a persisted commit intent has no verifiable native receipt. */
    Receipt publish(Plan plan,String approvedHash,Authority authority)throws Exception {
        if(!plan.hash().equals(approvedHash))throw new IllegalStateException("KAFKA_NOTICE_APPROVAL_CHANGED");
        authority.verify();
        LedgerEntry existing=ledger.existing(plan);
        if(existing!=null&&existing.hasCommitIntent())return recover(plan,existing,authority);

        // A restored ledger can lose the attempt but retain its exact Kafka record.
        if(existing==null){
            Receipt retained=retained(plan,authority);
            if(retained!=null)return retained;
        }
        LedgerEntry attempt=ledger.start(plan,authority);
        if(attempt.hasCommitIntent())return recover(plan,attempt,authority);

        try(Attempt nativeAttempt=broker.begin(plan)){
            // Initialization has fenced any earlier uncommitted send. Examine the settled
            // history before retrying, including when a restored ledger lost a commit intent.
            if(attempt.number()>1){
                Receipt retained=retained(plan,authority);
                if(retained!=null)return retained;
            }
            long offset=nativeAttempt.send(plan.payload());
            ledger.commitIntent(plan,attempt.number(),offset,authority);
            // The durable intent precedes the only call that can make this record visible.
            ledger.commitUnderFence(plan,attempt.number(),offset,authority,nativeAttempt);
        }
        return recover(plan,ledger.existing(plan),authority);
    }

    private Receipt retained(Plan plan,Authority authority)throws Exception{
        Receipt receipt=broker.read(plan,null);
        if(receipt==null)return null;
        requireReceipt(plan,null,receipt);
        return ledger.recordRetained(plan,receipt,authority);
    }

    private Receipt recover(Plan plan,LedgerEntry entry,Authority authority)throws Exception {
        authority.verify();
        // A JDBC row alone cannot establish a native receipt, even after a previous verified read.
        Receipt nativeReceipt=broker.read(plan,entry.offset());
        if(nativeReceipt==null){
            if(!entry.verified()&&broker.confirmedAborted(plan,entry.offset()))
                ledger.retireAborted(plan,entry,authority);
            return null;
        }
        requireReceipt(plan,entry.offset(),nativeReceipt);
        return ledger.recordVerified(plan,nativeReceipt,authority);
    }

    private static void requireReceipt(Plan plan,Long expected,Receipt observed){
        if(!plan.id().equals(observed.noticeId())||!plan.topic().equals(observed.topic())
                ||observed.offset()<0||expected!=null&&expected.longValue()!=observed.offset()
                ||!plan.payloadSha256().equals(observed.payloadSha256()))
            throw new IllegalStateException("KAFKA_NOTICE_NATIVE_RECEIPT_CONFLICT");
    }

}
