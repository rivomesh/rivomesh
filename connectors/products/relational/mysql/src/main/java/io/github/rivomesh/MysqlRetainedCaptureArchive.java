package io.github.rivomesh;

import io.github.rivomesh.api.RetainedCaptureArchive;

import java.io.IOException;
import java.nio.file.Path;
import java.util.Map;

final class MysqlRetainedCaptureArchive implements RetainedCaptureArchive {
    @Override public String unavailableCode() { return "MYSQL_BINLOG_CONTENT_REVIEW_UNAVAILABLE"; }

    @Override public Path directory(Path directory, boolean create) throws IOException {
        return MysqlContentArchive.directory(directory, create);
    }

    @Override public Map<String, Object> existing(Path directory, Cut cut) throws IOException {
        return MysqlContentArchive.existing(directory, reference(cut), cut.task(), cut.checkpointHash(),
                cut.boundaryHash(), cut.errorGeneration(), authority(cut));
    }

    @Override public Map<String, String> retain(Path directory, Map<String, Object> report, byte[] frames, Cut cut)
            throws IOException {
        return MysqlContentArchive.retain(directory, report, frames, cut == null ? null : reference(cut),
                cut == null ? null : authority(cut));
    }

    @Override public int copyAuthenticated(Path directory, Owner owner, int maximumRecords, long maximumBytes,
                                          CustodyCopy copy) throws IOException {
        return CaptureArchiveReceipt.copyAuthenticated(directory, original(owner), maximumRecords, maximumBytes, copy::write);
    }

    @Override public ArchivedFile describeArchivedFile(byte[] receipt, String task, String originalDirectory, String file)
            throws IOException {
        var proof = CaptureArchiveReceipt.describeArchivedFile(receipt, task, originalDirectory, file);
        return new ArchivedFile(proof.bytes(), proof.sha256());
    }

    private static String reference(Cut cut) {
        return CaptureArchiveReceipt.locator(cut.fingerprint(), cut.generation(), cut.checkpointHash(),
                cut.errorGeneration(), cut.boundaryHash());
    }

    private static MysqlContentArchive.ReceiptAuthority authority(Cut cut) {
        return cut.owner() == null ? null : CaptureArchiveReceipt.authority(new CaptureArchiveReceipt.Capture(
                original(cut.owner()), cut.fingerprint(), cut.generation(), cut.checkpointHash(),
                cut.errorGeneration(), cut.boundaryHash()));
    }

    private static CaptureArchiveReceipt.Owner original(Owner owner) {
        return new CaptureArchiveReceipt.Owner(owner.task(), owner.node(), owner.directory());
    }
}
