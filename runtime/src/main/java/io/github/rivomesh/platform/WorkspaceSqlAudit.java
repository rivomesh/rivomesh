package io.github.rivomesh.platform;

import com.fasterxml.jackson.annotation.JsonInclude;

import java.time.Duration;
import java.util.Locale;
import java.util.Set;
import java.util.regex.Pattern;

/** A bounded, cross-dialect description that never writes input values or bind parameters to audit. */
@JsonInclude(JsonInclude.Include.NON_NULL)
record WorkspaceSqlAudit(String statement, String connectionRevision, String executor, String role,
                         String outcome, Long elapsedMillis, Long returnedRows, Long affectedRows,
                         Boolean truncated, String sqlState, String database) {
    WorkspaceSqlAudit(String statement, String connectionRevision, String executor, String role, String outcome,
                      Long elapsedMillis, Long returnedRows, Long affectedRows, Boolean truncated, String sqlState) {
        this(statement, connectionRevision, executor, role, outcome, elapsedMillis, returnedRows, affectedRows,
                truncated, sqlState, null);
    }

    WorkspaceSqlAudit withDatabase(String name) {
        return new WorkspaceSqlAudit(statement, connectionRevision, executor, role, outcome, elapsedMillis,
                returnedRows, affectedRows, truncated, sqlState, name);
    }

    private static final int PREVIEW_LIMIT=768;
    private static final int INPUT_LIMIT=8192;
    private static final Set<String> KEYWORDS=Set.of(
            "SELECT","WITH","RECURSIVE","AS","DISTINCT","FROM","WHERE","JOIN","LEFT","RIGHT","INNER","OUTER","CROSS","ON",
            "AND","OR","IS","NULL","NOT","IN","EXISTS","LIKE","BETWEEN","CASE","WHEN","THEN","ELSE","END","GROUP","HAVING",
            "BY","ORDER","DESC","ASC","LIMIT","OFFSET","FETCH","FIRST","ROWS","ONLY","UNION","ALL","INTERSECT","EXCEPT",
            "UPDATE","INSERT","INTO","VALUES","DELETE","SET","RETURNING","MERGE","USING","CREATE","ALTER","DROP","TABLE",
            "INDEX","VIEW","COLUMN","TRUNCATE","EXPLAIN","BEGIN","COMMIT","ROLLBACK","CALL","GRANT","REVOKE");
    private static final Pattern TOKEN=Pattern.compile(
            "\\s+|--[^\\r\\n]*|[A-Za-z_][A-Za-z0-9_$]*|[(),.*;=<>+/%-]|[0-9]+|.",Pattern.DOTALL);

    static WorkspaceSqlAudit start(String sql,String revision,String executor,String role) {
        return new WorkspaceSqlAudit(preview(sql),revision,executor,role,"REQUESTED",null,null,null,null,null);
    }

    WorkspaceSqlAudit finished(String result,long millis,Long returned,Long affected,Boolean limited,String state) {
        return new WorkspaceSqlAudit(statement,connectionRevision,executor,role,result,millis,returned,affected,limited,
                state!=null&&state.matches("[A-Za-z0-9]{5}")?state:null,database);
    }

    WorkspaceSqlAudit finished(NativeSqlWorkspace.Execution execution) {
        long returned=0,affected=0;
        boolean hasUpdate=false,truncated=execution.moreResults();
        for (var result : execution.results()) {
            truncated|=result.truncated();
            if (result.affectedRows()==null) returned+=result.rows().size();
            else { affected+=result.affectedRows(); hasUpdate=true; }
        }
        return finished("EXECUTED",execution.elapsedMillis(),returned,hasUpdate?affected:null,truncated,null);
    }

    static long elapsed(long began) {
        return Duration.ofNanos(System.nanoTime()-began).toMillis();
    }

    static String preview(String input) {
        if (input==null || input.isBlank()) return null;
        String sql=input.substring(0,Math.min(input.length(),INPUT_LIMIT));
        var tokens=TOKEN.matcher(sql);
        var preview=new StringBuilder();
        int offset=0;
        while (offset<sql.length()&&preview.length()<PREVIEW_LIMIT) {
            if (sql.startsWith("/*",offset)) {
                offset=skipComment(sql,offset);
                continue;
            }
            char first=sql.charAt(offset);
            String token;
            if (first=='\''||first=='"'||first=='`'||first=='[') {
                offset=skipQuoted(sql,offset,first=='['?']':first);
                token="?";
            } else if (first=='$') {
                int closer=sql.indexOf('$',offset+1);
                if (closer<0||!sql.substring(offset+1,closer).matches("[A-Za-z_][A-Za-z0-9_]*|")) break;
                String tag=sql.substring(offset,closer+1);
                int end=sql.indexOf(tag,closer+1);
                offset=end<0?sql.length():end+tag.length();
                token="?";
            } else {
                if (!tokens.region(offset,sql.length()).lookingAt()) break;
                String matched=tokens.group();
                offset=tokens.end();
                if (matched.isBlank()||matched.startsWith("--")) continue;
                String uppercase=matched.toUpperCase(Locale.ROOT);
                token=KEYWORDS.contains(uppercase)||matched.matches("[(),.*;=<>+/%-]")?uppercase:"?";
            }
            if (!preview.isEmpty()) preview.append(' ');
            preview.append(token);
        }
        if (offset<input.length()) preview.append(" …");
        return preview.isEmpty()?null:preview.toString();
    }

    private static int skipComment(String sql,int start) {
        int depth=1;
        for (int offset=start+2;offset<sql.length();offset++) {
            if (sql.startsWith("/*",offset)) { depth++; offset++; }
            else if (sql.startsWith("*/",offset)) {
                if (--depth==0) return offset+2;
                offset++;
            }
        }
        return sql.length();
    }

    private static int skipQuoted(String sql,int start,char end) {
        for (int offset=start+1;offset<sql.length();offset++) {
            char current=sql.charAt(offset);
            if (current=='\\'&&end!=']') { offset++; continue; }
            if (current!=end) continue;
            if (offset+1>=sql.length()||sql.charAt(offset+1)!=end) return offset+1;
            offset++;
        }
        return sql.length();
    }
}
