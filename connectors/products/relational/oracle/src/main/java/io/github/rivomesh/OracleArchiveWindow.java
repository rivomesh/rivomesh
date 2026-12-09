package io.github.rivomesh;

import java.math.BigDecimal;
import java.math.BigInteger;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/** Establishes continuous archived redo coverage in a single Oracle redo thread. */
final class OracleArchiveWindow {
    public String startScn,endScnExclusive;
    public boolean decodeCommitted;

    static final class Coverage {
        final BigInteger start,end;
        final Map<String,Object> summary=new LinkedHashMap<>();
        final List<String> files=new ArrayList<>();
        boolean dictionaryTracking;
        Coverage(BigInteger start,BigInteger end){this.start=start;this.end=end;}
    }

    Coverage inspect(Connection root,String incarnationScn,String currentScn)throws Exception{
        BigInteger start=scn(startScn);
        BigInteger end=scn(endScnExclusive);
        if(start.compareTo(end)>=0||end.compareTo(scn(currentScn))>0)
            throw new IllegalArgumentException("ORACLE_ARCHIVE_WINDOW_INVALID");
        Coverage result=new Coverage(start,end);
        int thread=thread(root);
        ThreadCoverage coverage=new ThreadCoverage(start,end,List.of(thread),decodeCommitted);
        try(PreparedStatement query=root.prepareStatement("SELECT first_change#,next_change#,name,sequence# "
                +"FROM v$archived_log WHERE thread#=? AND resetlogs_change#=? "
                +"AND archived='YES' AND status='A' AND deleted='NO' AND name IS NOT NULL "
                +"AND first_change#<? AND next_change#>? ORDER BY first_change#,next_change# DESC,name")){
            query.setQueryTimeout(20);
            query.setFetchSize(256);
            query.setInt(1,thread);
            query.setBigDecimal(2,new BigDecimal(scn(incarnationScn)));
            query.setBigDecimal(3,new BigDecimal(end));
            query.setBigDecimal(4,new BigDecimal(start));
            try(ResultSet rows=query.executeQuery()){
                while(!coverage.complete(thread)&&rows.next())
                    coverage.accept(thread,scn(rows.getString(4)),scn(rows.getString(1)),
                            scn(rows.getString(2)),rows.getString(3));
            }
        }
        result.files.addAll(coverage.verifiedFiles());
        result.summary.put("kind","CATALOG_CONTIGUOUS");
        result.summary.put("thread",thread);
        result.summary.put("startScn",startScn);
        result.summary.put("endScnExclusive",endScnExclusive);
        result.summary.put("segments",coverage.segments);
        return result;
    }

    /** Verifies the archive window independently for each required Oracle redo thread. */
    static final class ThreadCoverage {
        private static final class Cut {
            BigInteger covered;
            BigInteger sequence;
            Cut(BigInteger start){covered=start;}
        }

        private final BigInteger end;
        private final Map<Integer,Cut> threads=new LinkedHashMap<>();
        private final List<String> files=new ArrayList<>();
        private final boolean collectFiles;
        private long segments;

        ThreadCoverage(BigInteger start,BigInteger end,List<Integer> required,boolean collectFiles){
            if(start.compareTo(end)>=0||required.isEmpty())throw new IllegalArgumentException("ORACLE_ARCHIVE_WINDOW_INVALID");
            this.end=end;
            this.collectFiles=collectFiles;
            for(int thread:required){
                if(thread<1||threads.putIfAbsent(thread,new Cut(start))!=null)
                    throw new IllegalArgumentException("ORACLE_REDO_THREADS_INVALID");
            }
        }

        boolean complete(int thread){return cut(thread).covered.compareTo(end)>=0;}

        void accept(int thread,BigInteger sequence,BigInteger first,BigInteger next,String file){
            Cut cut=cut(thread);
            if(sequence.signum()<=0||first.compareTo(next)>=0)
                throw new IllegalStateException("ORACLE_ARCHIVE_METADATA_INVALID");
            if(complete(thread)||next.compareTo(cut.covered)<=0)return;
            if(first.compareTo(cut.covered)>0||cut.sequence!=null
                    &&(!first.equals(cut.covered)||!sequence.equals(cut.sequence.add(BigInteger.ONE))))
                throw new IllegalStateException("ORACLE_ARCHIVE_LOG_GAP");
            cut.sequence=sequence;
            cut.covered=next;
            segments++;
            if(collectFiles){
                if(segments>1024)throw new IllegalStateException("ORACLE_ARCHIVE_FILE_LIMIT");
                if(file==null||file.isBlank())throw new IllegalStateException("ORACLE_ARCHIVE_METADATA_INVALID");
                files.add(file);
            }
        }

        List<String> verifiedFiles(){
            if(threads.keySet().stream().anyMatch(thread->!complete(thread)))
                throw new IllegalStateException("ORACLE_ARCHIVE_LOG_GAP");
            return List.copyOf(files);
        }

        private Cut cut(int thread){
            Cut cut=threads.get(thread);
            if(cut==null)throw new IllegalArgumentException("ORACLE_REDO_THREADS_INVALID");
            return cut;
        }
    }

    static BigInteger latestEnd(Connection root,String incarnationScn)throws Exception{
        try(PreparedStatement query=root.prepareStatement("SELECT MAX(next_change#) FROM v$archived_log WHERE thread#=? "
                +"AND resetlogs_change#=? AND archived='YES'")){
            query.setQueryTimeout(20);
            query.setInt(1,thread(root));
            query.setBigDecimal(2,new BigDecimal(scn(incarnationScn)));
            try(ResultSet row=query.executeQuery()){
                if(!row.next()||row.getString(1)==null)return BigInteger.ZERO;
                return scn(row.getString(1));
            }
        }
    }

    private static int thread(Connection root)throws Exception{
        int thread;
        try(Statement query=root.createStatement()){
            query.setQueryTimeout(20);
            try(ResultSet rows=query.executeQuery("SELECT thread# FROM v$thread WHERE enabled<>'DISABLED'")){
                if(!rows.next())throw new IllegalStateException("ORACLE_SINGLE_REDO_THREAD_REQUIRED");
                thread=rows.getInt(1);
                if(thread<1||rows.next())throw new IllegalStateException("ORACLE_SINGLE_REDO_THREAD_REQUIRED");
            }
        }
        return thread;
    }

    static BigInteger scn(String value){
        if(value==null||!value.matches("0|[1-9][0-9]{0,19}"))
            throw new IllegalArgumentException("ORACLE_ARCHIVE_SCN_INVALID");
        return new BigInteger(value);
    }
}
