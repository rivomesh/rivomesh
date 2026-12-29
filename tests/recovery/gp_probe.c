/* Disposable Greenplum 6 fixture. Emit relation and action only, never row contents. */
#include "postgres.h"
#include "replication/logical.h"
#include "utils/rel.h"

PG_MODULE_MAGIC;
void _PG_output_plugin_init(OutputPluginCallbacks *cb);

static void startup(LogicalDecodingContext *c, OutputPluginOptions *o, bool init) {
    o->output_type = OUTPUT_PLUGIN_TEXTUAL_OUTPUT;
}
static void begin_tx(LogicalDecodingContext *c, ReorderBufferTXN *t) {}
static void commit_tx(LogicalDecodingContext *c, ReorderBufferTXN *t, XLogRecPtr end) {}
static void row(LogicalDecodingContext *c, ReorderBufferTXN *t, Relation rel, ReorderBufferChange *change) {
    OutputPluginPrepareWrite(c,true);
    appendStringInfo(c->out,"%s:%d",RelationGetRelationName(rel),(int)change->action);
    OutputPluginWrite(c,true);
}
void _PG_output_plugin_init(OutputPluginCallbacks *cb) {
    cb->startup_cb = startup;
    cb->begin_cb = begin_tx;
    cb->change_cb = row;
    cb->commit_cb = commit_tx;
}
