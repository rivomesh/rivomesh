/* Diagnostic output plugin for the disposable Greenplum 6 HEAP int4 fixture only. */
#include "postgres.h"
#include "fmgr.h"
#include "access/htup_details.h"
#include "catalog/pg_type.h"
#include "replication/logical.h"
#include "utils/rel.h"

PG_MODULE_MAGIC;
void _PG_output_plugin_init(OutputPluginCallbacks *cb);

static void startup(LogicalDecodingContext *ctx, OutputPluginOptions *opts, bool init) {
    opts->output_type = OUTPUT_PLUGIN_TEXTUAL_OUTPUT;
}
static void boundary(LogicalDecodingContext *ctx, const char *label) {
    OutputPluginPrepareWrite(ctx, true);
    appendStringInfoString(ctx->out, label);
    OutputPluginWrite(ctx, true);
}
static void start_tx(LogicalDecodingContext *ctx, ReorderBufferTXN *txn) {
    boundary(ctx, "BEGIN");
}
static void end_tx(LogicalDecodingContext *ctx, ReorderBufferTXN *txn, XLogRecPtr lsn) {
    boundary(ctx, "COMMIT");
}
static void image(StringInfo out, Relation rel, ReorderBufferTupleBuf *buf) {
    int i;
    if (buf == NULL) {
        appendStringInfoString(out, " -");
        return;
    }
    for (i = 0; i < 2; i++) {
        bool missing;
        Datum value;
        if (RelationGetDescr(rel)->attrs[i]->atttypid != INT4OID)
            elog(ERROR, "expected int4 columns");
        value = heap_getattr(&buf->tuple, i+1, RelationGetDescr(rel), &missing);
        if (missing) appendStringInfoString(out, " null");
        else appendStringInfo(out, " %d", DatumGetInt32(value));
    }
}
static void change(LogicalDecodingContext *ctx, ReorderBufferTXN *txn, Relation rel, ReorderBufferChange *row) {
    const char *op;
    if (strcmp(RelationGetRelationName(rel), "rm_wal_orders") != 0) return;
    if (RelationGetDescr(rel)->natts != 2) elog(ERROR, "unexpected probe table");
    switch (row->action) {
        case REORDER_BUFFER_CHANGE_INSERT: op = "INSERT"; break;
        case REORDER_BUFFER_CHANGE_UPDATE: op = "UPDATE"; break;
        case REORDER_BUFFER_CHANGE_DELETE: op = "DELETE"; break;
        default: elog(ERROR, "unexpected probe operation"); return;
    }
    OutputPluginPrepareWrite(ctx, true);
    appendStringInfoString(ctx->out, op);
    image(ctx->out, rel, row->data.tp.oldtuple);
    image(ctx->out, rel, row->data.tp.newtuple);
    OutputPluginWrite(ctx, true);
}
void _PG_output_plugin_init(OutputPluginCallbacks *cb) {
    cb->startup_cb = startup;
    cb->begin_cb = start_tx;
    cb->change_cb = change;
    cb->commit_cb = end_tx;
}
