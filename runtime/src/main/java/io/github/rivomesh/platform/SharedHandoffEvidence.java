package io.github.rivomesh.platform;

import com.fasterxml.jackson.databind.JsonNode;
import io.github.rivomesh.api.RetainedCaptureArchive;
import io.github.rivomesh.cdc.DatabaseSources;
import io.github.rivomesh.Model;
import io.github.rivomesh.cdc.Codec;
import io.github.rivomesh.validation.ValidationArchive;
import io.github.rivomesh.validation.ValidationStore;
import io.github.rivomesh.recovery.FailureEvidence;
import io.github.rivomesh.recovery.FailureEvidenceStore;
import java.io.*;
import java.nio.channels.*;
import java.nio.file.*;
import java.nio.file.attribute.PosixFilePermission;
import java.security.MessageDigest;
import java.util.*;
import java.util.concurrent.TimeUnit;
import java.util.zip.*;

/** An opt-in copy of completed validation reports, authenticated receipts and verified historical failure evidence on a private shared mount. */
final class SharedHandoffEvidence {
    private static final int MAX_REPORTS=32,MAX_CHILDREN=256,MAX_SUMMARY=1024*1024;
    static final int MAX_RECEIPTS=64;
    private static final int MAX_RECEIPT_BYTES=128*1024;
    private static final long MAX_BYTES=64L*1024*1024;
    private static final int MAX_FAILURE_RECORDS=HandoffFailureHistory.MAX_RECORDS,
            MAX_FAILURE_RECORD_BYTES=HandoffFailureHistory.MAX_RECORD_BYTES,MAX_RAW_CAPTURES=64;
    private static final String FAILURES="failure-evidence/",CAPTURES="capture/",CAPTURE_RECEIPTS="capture-receipts/";
    private record ByteProof(String sha256,long bytes){}
    @FunctionalInterface private interface ArchiveWriter {Archive write(Path stage,long deadline)throws Exception;}
    record Failures(Path directory,FailureEvidence.Scope scope){}
    private record Counts(int reports,int failures){}
    record Scope(String cluster,String task,String assessment,String revision,String configuration,
                 String originalDirectory,String candidateDirectory){}
    record ClosedReceipt(String request,String signature,String actor,String role,TaskRequest.Kind kind,
                         String phase,String code){
        ClosedReceipt{
            if(request==null||!request.matches("[A-Za-z0-9_-]{8,128}")||signature==null||!signature.matches("[a-f0-9]{64}")
                    ||actor==null||actor.length()>64||!Set.of("ADMIN","OPERATOR").contains(Objects.toString(role,""))
                    ||kind==null||!Set.of(TaskRequest.Kind.CREATE,TaskRequest.Kind.CONFIG_UPDATE,TaskRequest.Kind.RESTORE,
                    TaskRequest.Kind.ACTION).contains(kind)||!Set.of("SUCCEEDED","FAILED","CANCELLED").contains(Objects.toString(phase,""))
                    ||code==null||!code.matches("[A-Z0-9_]{1,120}"))throw refusal("HANDOFF_CLOSED_RECEIPT_INVALID");
        }
    }
    record ReceiptPlan(List<ClosedReceipt> receipts,String refusal){
        ReceiptPlan{
            if(receipts==null||receipts.size()>MAX_RECEIPTS||refusal!=null&&!receipts.isEmpty())
                throw SharedHandoffEvidence.refusal("HANDOFF_CLOSED_RECEIPT_INVALID");
            receipts=List.copyOf(receipts);
        }
    }
    record Archive(String sha256,long bytes,int reports,int closedReceipts,int failureRecords,
                   @com.fasterxml.jackson.annotation.JsonInclude(com.fasterxml.jackson.annotation.JsonInclude.Include.NON_DEFAULT)
                   int rawCaptures){
        Archive(String sha256,long bytes,int reports,int closedReceipts){this(sha256,bytes,reports,closedReceipts,0,0);}
        Archive(String sha256,long bytes,int reports,int closedReceipts,int failureRecords){
            this(sha256,bytes,reports,closedReceipts,failureRecords,0);
        }
        Archive{
            if(sha256==null||!sha256.matches("[0-9a-f]{64}")||bytes<1||bytes>MAX_BYTES+1024*1024
                    ||reports<0||reports>MAX_REPORTS||closedReceipts<0||closedReceipts>MAX_RECEIPTS
                    ||failureRecords<0||failureRecords>MAX_FAILURE_RECORDS
                    ||rawCaptures<0||rawCaptures>MAX_RAW_CAPTURES||rawCaptures>0&&reports+closedReceipts+failureRecords>0
                    ||reports+closedReceipts+failureRecords+rawCaptures==0)throw refusal("HANDOFF_ARCHIVE_DESCRIPTOR_INVALID");
        }
    }
    private SharedHandoffEvidence(){}

    static Archive export(Path configured,Scope scope,Path reports,List<ClosedReceipt> receipts)throws Exception{
        return export(configured,scope,reports,receipts,null);
    }

    static Archive export(Path configured,Scope scope,Path reports,List<ClosedReceipt> receipts,Failures failures)throws Exception{
        if(failures!=null&&(!scope.task().equals(failures.scope().taskId)
                ||!scope.originalDirectory().equals(failures.scope().ownerDirectoryId)))
            throw refusal("HANDOFF_ARCHIVE_SCOPE_CHANGED");
        return publish(configured,scope,false,(stage,deadline)->{
            Counts counts=write(stage,scope,reports,receipts,failures,deadline);
            if(counts.reports()==0&&counts.failures()==0&&receipts.isEmpty())throw refusal("HANDOFF_NO_SHAREABLE_REPORTS");
            return new Archive(hash(stage,deadline),Files.size(stage),counts.reports(),receipts.size(),counts.failures());
        });
    }

    static Archive exportCapture(Path configured,Scope scope,Path source,RetainedCaptureArchive.Owner owner,
                                 RetainedCaptureArchive archive)throws Exception{
        if (archive == null) throw refusal("HANDOFF_ORIGINAL_RAW_CAPTURE_UNVERIFIED");
        if(!scope.task().equals(owner.task())||!scope.originalDirectory().equals(owner.directory()))
            throw refusal("HANDOFF_ARCHIVE_SCOPE_CHANGED");
        return publish(configured,scope,true,(stage,deadline)->{
            int count;
            try(ZipOutputStream out=new ZipOutputStream(new BufferedOutputStream(Files.newOutputStream(stage)))){
                startArchive(out,scope,deadline);
                try{
                    count=archive.copyAuthenticated(source,owner,MAX_RAW_CAPTURES,MAX_BYTES,(file,receipt,raw)->{
                        entry(out,CAPTURE_RECEIPTS+file,new ByteArrayInputStream(receipt),receipt.length,deadline);
                        entry(out,CAPTURES+file,new ByteArrayInputStream(raw),raw.length,deadline);
                    });
                }catch(TaskService.Conflict failure){throw failure;}
                catch(IOException unavailable){throw refusal("HANDOFF_ORIGINAL_RAW_CAPTURE_UNVERIFIED");}
            }
            if(count==0)throw refusal("HANDOFF_NO_AUTHENTICATED_RAW_CAPTURE");
            return new Archive(hash(stage,deadline),Files.size(stage),0,0,0,count);
        });
    }

    private static Archive publish(Path configured,Scope scope,boolean capture,ArchiveWriter writer)throws Exception{
        Path root=privateRoot(configured),destination=archive(root,scope,capture);
        long deadline=System.nanoTime()+TimeUnit.SECONDS.toNanos(8);
        Path lockPath=root.resolve(destination.getFileName()+".lock");
        try(FileChannel channel=FileChannel.open(lockPath,StandardOpenOption.CREATE,StandardOpenOption.WRITE,LinkOption.NOFOLLOW_LINKS)){
            PrivateFiles.ownerOnly(lockPath);
            try(FileLock lock=tryLock(channel)){
                if(Files.isSymbolicLink(destination))throw refusal("HANDOFF_ARCHIVE_PATH_UNSAFE");
                try(DirectoryStream<Path> temporaries=Files.newDirectoryStream(root,destination.getFileName()+".*.tmp")){
                    for(Path temporary:temporaries){
                        checkDeadline(deadline);
                        if(!Files.isRegularFile(temporary,LinkOption.NOFOLLOW_LINKS))
                            throw refusal("HANDOFF_ARCHIVE_PATH_UNSAFE");
                        Files.deleteIfExists(temporary);
                    }
                }
                Path stage=Files.createTempFile(root,destination.getFileName()+".",".tmp");
                try{
                    PrivateFiles.ownerOnly(stage);
                    Archive proof=writer.write(stage,deadline);
                    try(FileChannel file=FileChannel.open(stage,StandardOpenOption.WRITE)){file.force(true);}
                    Files.move(stage,destination,StandardCopyOption.ATOMIC_MOVE,StandardCopyOption.REPLACE_EXISTING);
                    try(FileChannel directory=FileChannel.open(root,StandardOpenOption.READ)){directory.force(true);}
                    catch(AccessDeniedException|UnsupportedOperationException ignored){/* File data is already forced. */}
                    return proof;
                }finally{Files.deleteIfExists(stage);}
            }
        }
    }

    static void verify(Path configured,Scope expected,Archive proof)throws Exception{
        verifyFile(archive(privateRoot(configured),expected,proof.rawCaptures()>0),expected,proof);
    }

    static Path verifiedRawStagingSource(Path configured,Scope scope,Archive proof)throws Exception{
        requireRawArchive(proof);
        Path file=archive(privateRoot(configured),scope,true);
        verifyFile(file,scope,proof);
        return file;
    }

    static void verifyStagedRawCapture(Path file,Scope scope,Archive proof)throws Exception{
        requireRawArchive(proof);
        rejectLinks(file);
        verifyFile(file,scope,proof);
    }

    private static void requireRawArchive(Archive proof){
        if(proof==null||proof.rawCaptures()<1)throw refusal("HANDOFF_RAW_CAPTURE_ARCHIVE_INVALID");
    }

    private static void verifyFile(Path original,Scope expected,Archive proof)throws Exception{
        long deadline=System.nanoTime()+TimeUnit.SECONDS.toNanos(8);
        if(!Files.isRegularFile(original,LinkOption.NOFOLLOW_LINKS))
            throw refusal("HANDOFF_ARCHIVE_MISSING");
        try(FileChannel file=FileChannel.open(original,StandardOpenOption.READ,LinkOption.NOFOLLOW_LINKS)){
            if(file.size()!=proof.bytes()||!proof.sha256().equals(hash(Channels.newInputStream(file),deadline)))
                throw refusal("HANDOFF_ARCHIVE_BYTES_CHANGED");
            file.position(0);
            try(ZipInputStream zip=new ZipInputStream(Channels.newInputStream(file))){
                ZipEntry scope=zip.getNextEntry();
                if(scope==null||!"scope.json".equals(scope.getName()))throw refusal("HANDOFF_ARCHIVE_SCOPE_CHANGED");
                byte[] bytes=zip.readNBytes(4097);
                if(bytes.length<1||bytes.length>4096)throw refusal("HANDOFF_ARCHIVE_SCOPE_CHANGED");
                Scope observed=Model.JSON.readValue(bytes,Scope.class);
                if(!expected.equals(observed))throw refusal("HANDOFF_ARCHIVE_SCOPE_CHANGED");
                if(proof.closedReceipts()>0){
                    ZipEntry records=zip.getNextEntry();
                    if(records==null||!"closed-receipts.json".equals(records.getName()))
                        throw refusal("HANDOFF_CLOSED_RECEIPT_INVALID");
                    byte[] payload=zip.readNBytes(MAX_RECEIPT_BYTES+1);
                    if(payload.length>MAX_RECEIPT_BYTES)throw refusal("HANDOFF_ARCHIVE_LIMIT_EXCEEDED");
                    ClosedReceipt[] receipts=Model.JSON.readValue(payload,ClosedReceipt[].class);
                    if(receipts.length!=proof.closedReceipts()
                            ||Arrays.stream(receipts).map(ClosedReceipt::request).distinct().count()!=receipts.length)
                        throw refusal("HANDOFF_CLOSED_RECEIPT_INVALID");
                }
                if(proof.failureRecords()>0)verifyFailureEntries(zip,proof.failureRecords(),deadline);
                if(proof.rawCaptures()>0)verifyCaptureEntries(zip,expected,proof.rawCaptures(),deadline);
            }
        }
    }

    private static void verifyCaptureEntries(ZipInputStream zip,Scope scope,int count,long deadline)throws Exception{
        String previous="";
        for(int i=0;i<count;i++){
            checkDeadline(deadline);
            ZipEntry witness=zip.getNextEntry();
            String name=witness==null?"":witness.getName();
            if(!name.matches(CAPTURE_RECEIPTS+"[a-f0-9]{64}\\.json")||name.compareTo(previous)<=0)
                throw refusal("HANDOFF_RAW_CAPTURE_ARCHIVE_INVALID");
            String file=name.substring(CAPTURE_RECEIPTS.length());
            RetainedCaptureArchive.ArchivedFile descriptor;
            try{
                // The existing custody format bounds a receipt to 4 KiB.
                byte[] receipt = zip.readNBytes(4097);
                if (receipt.length > 4096) throw new IOException("CAPTURE_EVIDENCE_RECEIPT_LIMIT");
                descriptor=DatabaseSources.describeRetainedFile(receipt,scope.task(),scope.originalDirectory(),file);
            }catch(IOException changed){throw refusal("HANDOFF_RAW_CAPTURE_ARCHIVE_INVALID");}
            ZipEntry raw=zip.getNextEntry();
            if(raw==null||!(CAPTURES+file).equals(raw.getName()))throw refusal("HANDOFF_RAW_CAPTURE_ARCHIVE_INVALID");
            ByteProof digest=digest(zip,descriptor.bytes(),deadline);
            if(digest.bytes()!=descriptor.bytes()||!digest.sha256().equals(descriptor.sha256()))
                throw refusal("HANDOFF_RAW_CAPTURE_ARCHIVE_INVALID");
            previous=name;
        }
        if(zip.getNextEntry()!=null)throw refusal("HANDOFF_RAW_CAPTURE_ARCHIVE_INVALID");
    }

    private static void verifyFailureEntries(ZipInputStream zip,int count,long deadline)throws IOException{
        ZipEntry authority=zip.getNextEntry();
        if(authority==null||!(FAILURES+"authority.json").equals(authority.getName()))
            throw refusal("HANDOFF_FAILURE_ARCHIVE_INVALID");
        consumeFailureEntry(zip,4096,deadline);
        String previous="";
        for(int i=0;i<count;i++){
            ZipEntry file=zip.getNextEntry();
            String name=file==null?"":file.getName();
            if(!name.matches(FAILURES+"[0-9a-f]{8}(?:-[0-9a-f]{4}){3}-[0-9a-f]{12}\\.json")||name.compareTo(previous)<=0)
                throw refusal("HANDOFF_FAILURE_ARCHIVE_INVALID");
            consumeFailureEntry(zip,MAX_FAILURE_RECORD_BYTES,deadline);
            previous=name;
        }
        ZipEntry next=zip.getNextEntry();
        if(next!=null&&next.getName().startsWith(FAILURES))throw refusal("HANDOFF_FAILURE_ARCHIVE_INVALID");
    }

    private static void consumeFailureEntry(InputStream input,int limit,long deadline)throws IOException{
        byte[] buffer=new byte[64*1024];
        int bytes=0;
        for(int n;(n=input.read(buffer))!=-1;){
            checkDeadline(deadline);
            bytes+=n;
            if(bytes>limit)throw refusal("HANDOFF_FAILURE_ARCHIVE_INVALID");
        }
        if(bytes==0)throw refusal("HANDOFF_FAILURE_ARCHIVE_INVALID");
    }

    private static Counts write(Path stage,Scope scope,Path reports,List<ClosedReceipt> receipts,Failures failures,
                                long deadline)throws Exception{
        rejectLinks(reports);
        List<Path> candidates=new ArrayList<>();
        if(Files.isDirectory(reports,LinkOption.NOFOLLOW_LINKS))try(DirectoryStream<Path> paths=Files.newDirectoryStream(reports)){
            int seen=0;
            for(Path path:paths){
                checkDeadline(deadline);
                if(++seen>MAX_CHILDREN)throw refusal("HANDOFF_ARCHIVE_LIMIT_EXCEEDED");
                if(path.getFileName().toString().matches("[0-9a-f]{8}(?:-[0-9a-f]{4}){3}-[0-9a-f]{12}"))
                    candidates.add(path);
            }
        }
        if(candidates.size()>MAX_REPORTS)throw refusal("HANDOFF_ARCHIVE_LIMIT_EXCEEDED");
        candidates.sort(Comparator.comparing(Path::getFileName));
        long remaining=MAX_BYTES;
        int archived=0,failureRecords=0;
        try(ZipOutputStream out=new ZipOutputStream(new BufferedOutputStream(Files.newOutputStream(stage)))){
            startArchive(out,scope,deadline);
            if(!receipts.isEmpty())entry(out,"closed-receipts.json",new ByteArrayInputStream(Model.JSON.writeValueAsBytes(receipts)),
                    MAX_RECEIPT_BYTES,deadline);
            if(failures!=null){
                FailureEvidenceStore.CustodyCount copied;
                try{
                    copied=FailureEvidenceStore.copyVerified(failures.directory(),failures.scope(),MAX_FAILURE_RECORDS,remaining,
                            (name,bytes)->entry(out,FAILURES+name,new ByteArrayInputStream(bytes),bytes.length,deadline));
                }catch(TaskService.Conflict refusal){
                    throw refusal;
                }catch(Exception unverified){
                    throw refusal("HANDOFF_ORIGINAL_FAILURE_EVIDENCE_UNVERIFIED");
                }
                failureRecords=copied.records();
                remaining-=copied.bytes();
            }
            for(Path directory:candidates){
                rejectLinks(directory);
                if(!Files.isDirectory(directory,LinkOption.NOFOLLOW_LINKS))throw refusal("HANDOFF_REPORT_PATH_UNSAFE");
                try(ValidationStore.ReportReservation reservation=reserveReport(directory);
                    FileChannel channel=FileChannel.open(directory.resolve("validation.lock"),StandardOpenOption.WRITE,LinkOption.NOFOLLOW_LINKS);
                    FileLock lock=tryLock(channel)){
                    String id=directory.getFileName().toString();
                    if(ValidationArchive.restoringRequired(directory,id))throw refusal("HANDOFF_REPORT_ARCHIVE_RESTORE_REQUIRED");
                    Path summary=directory.resolve("summary.json"),rows=directory.resolve("rows.mv.db");
                    byte[] bytes=summary(summary);
                    JsonNode report=Model.JSON.readTree(bytes);
                    if(!id.equals(report.path("id").textValue()))throw refusal("HANDOFF_REPORT_SCOPE_CHANGED");
                    if(!"COMPLETE".equals(report.path("state").textValue())||!report.path("sourceComplete").asBoolean())continue;
                    if(!Files.isRegularFile(rows,LinkOption.NOFOLLOW_LINKS))throw refusal("HANDOFF_REPORT_PATH_UNSAFE");
                    remaining-=entry(out,id+"/summary.json",new ByteArrayInputStream(bytes),remaining,deadline);
                    try(InputStream input=Files.newInputStream(rows,LinkOption.NOFOLLOW_LINKS)){
                        remaining-=entry(out,id+"/rows.mv.db",input,remaining,deadline);
                    }
                    archived++;
                }
            }
        }
        return new Counts(archived,failureRecords);
    }
    private static byte[] summary(Path path)throws IOException{
        if(!Files.isRegularFile(path,LinkOption.NOFOLLOW_LINKS))throw refusal("HANDOFF_REPORT_PATH_UNSAFE");
        try(InputStream input=Files.newInputStream(path,LinkOption.NOFOLLOW_LINKS)){
            byte[] bytes=input.readNBytes(MAX_SUMMARY+1);
            if(bytes.length==0||bytes.length>MAX_SUMMARY)throw refusal("HANDOFF_ARCHIVE_LIMIT_EXCEEDED");
            return bytes;
        }
    }
    private static void startArchive(ZipOutputStream out,Scope scope,long deadline)throws IOException{
        out.setLevel(0);
        entry(out,"scope.json",new ByteArrayInputStream(Model.JSON.writeValueAsBytes(scope)),4096,deadline);
    }

    private static long entry(ZipOutputStream destination,String name,InputStream input,long limit,long deadline)throws IOException{
        ZipEntry entry=new ZipEntry(name);entry.setTime(0);destination.putNextEntry(entry);
        long bytes=0;byte[] buffer=new byte[64*1024];
        for(int n;(n=input.read(buffer))!=-1;){
            checkDeadline(deadline);
            if(n>limit-bytes)throw refusal("HANDOFF_ARCHIVE_LIMIT_EXCEEDED");
            destination.write(buffer,0,n);bytes+=n;
        }
        destination.closeEntry();
        return bytes;
    }
    private static String hash(Path archive,long deadline)throws Exception{
        try(InputStream input=Files.newInputStream(archive,LinkOption.NOFOLLOW_LINKS)){
            return hash(input,deadline);
        }
    }
    private static String hash(InputStream input,long deadline)throws Exception{
        return digest(input,MAX_BYTES+1024*1024,deadline).sha256();
    }
    private static ByteProof digest(InputStream input,long limit,long deadline)throws Exception{
        MessageDigest digest=MessageDigest.getInstance("SHA-256");
        long bytes=0;byte[] buffer=new byte[64*1024];
        for(int n;(n=input.read(buffer))!=-1;){
            checkDeadline(deadline);
            bytes+=n;if(bytes>limit)throw refusal("HANDOFF_ARCHIVE_LIMIT_EXCEEDED");
            digest.update(buffer,0,n);
        }
        return new ByteProof(HexFormat.of().formatHex(digest.digest()),bytes);
    }
    private static Path archive(Path root,Scope scope,boolean capture){
        String prefix=capture?"handoff-capture-":"handoff-";
        return root.resolve(prefix+Codec.sha256(Codec.encode(List.of(scope.cluster,scope.task,scope.originalDirectory)))+".zip");
    }
    static Path stagingSource(Path configured,Scope scope,Archive proof)throws IOException{
        if(proof.rawCaptures()>0||proof.closedReceipts()==0)throw refusal("HANDOFF_STAGING_ENTRY_INVALID");
        Path file=archive(privateRoot(configured),scope,false);
        if(!Files.isRegularFile(file,LinkOption.NOFOLLOW_LINKS))throw refusal("HANDOFF_ARCHIVE_MISSING");
        return file;
    }
    private static Path privateRoot(Path root)throws IOException{
        if(root==null)throw refusal("HANDOFF_ARCHIVE_DISABLED");
        rejectLinks(root);
        if(!Files.isDirectory(root,LinkOption.NOFOLLOW_LINKS))throw refusal("HANDOFF_ARCHIVE_MOUNT_MISSING");
        Set<PosixFilePermission> mode;
        try{mode=Files.getPosixFilePermissions(root,LinkOption.NOFOLLOW_LINKS);}
        catch(UnsupportedOperationException unsupported){throw refusal("HANDOFF_ARCHIVE_MOUNT_PERMISSIONS_UNVERIFIED");}
        if(mode.stream().anyMatch(permission->!permission.name().startsWith("OWNER_")))
            throw refusal("HANDOFF_ARCHIVE_MOUNT_PERMISSIONS_UNVERIFIED");
        return root;
    }
    private static void rejectLinks(Path directory){
        for(Path path=directory;path!=null;path=path.getParent())
            if(Files.isSymbolicLink(path))throw refusal("HANDOFF_ARCHIVE_PATH_UNSAFE");
    }
    private static FileLock tryLock(FileChannel channel)throws IOException{
        try{
            FileLock lock=channel.tryLock();
            if(lock!=null)return lock;
        }catch(OverlappingFileLockException ignored){/* In-process writer holds the same lock. */}
        throw refusal("HANDOFF_ARCHIVE_BUSY");
    }
    private static ValidationStore.ReportReservation reserveReport(Path directory)throws Exception{
        try{return ValidationStore.reserveReportDirectory(directory);}
        catch(io.github.rivomesh.SyncFailure busy){throw refusal("HANDOFF_ARCHIVE_BUSY");}
    }
    private static void checkDeadline(long deadline){
        if(Thread.currentThread().isInterrupted()||System.nanoTime()-deadline>=0)
            throw refusal("HANDOFF_ARCHIVE_TIMEOUT");
    }
    private static TaskService.Conflict refusal(String code){return new TaskService.Conflict(code);}
}
