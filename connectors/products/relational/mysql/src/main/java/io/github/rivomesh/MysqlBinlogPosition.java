package io.github.rivomesh;

/** Node-local binlog coordinate before its conversion into a durable SourcePosition. */
final class MysqlBinlogPosition {
    final String file;
    final long offset;
    String gtidSet = "";
    String sourceUuid = "";

    MysqlBinlogPosition(String file, long offset) {
        this.file = file;
        this.offset = offset;
    }
}
