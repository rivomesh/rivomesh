import io.github.rivomesh.OscarSnapshotProvider;
import java.sql.SQLException;

class OscarCancel {
    public static void main(String[] args) {
        var provider = new OscarSnapshotProvider();
        String message = "ERROR, 当前事务被强行终止, ";
        if (!provider.statementCancelled(new SQLException(message, "40000", 0))) {
            throw new AssertionError("Oscar JDBC16 cancellation");
        }
        for (var error : new SQLException[] {
                new SQLException("rollback", "40000", 0),
                new SQLException(message, "40001", 0),
                new SQLException(message, "40000", 1),
                new SQLException(null, "40000", 0),
                new SQLException(message + "unexpected", "40000", 0)}) {
            if (provider.statementCancelled(error)) throw new AssertionError(error);
        }
    }
}
