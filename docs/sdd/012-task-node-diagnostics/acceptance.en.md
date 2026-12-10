# RM-SDD-012 v0.1 · Task and node diagnostic logs · Acceptance

| ID | Acceptance criteria | State | Evidence |
|---|---|---|---|
| AC-DG-01 | Tasks and nodes offer structured event search and export with execution node, phase, error code and original timestamp. | DONE | Standalone HTTP and three-node Ratis regressions cover remote executor task events, task filters and timeline pagination. Console export follows the same filters. |
| AC-DG-02 | Diagnostic history has size and age limits. Cleanup only removes rotated diagnostic segments and preserves active files, sync journals and audit chains. | DONE | Each diagnostic stream keeps at most eight 64 KiB segments. Standalone and remote cleanup retain one to fourteen days of rotated segments. Tests verify authorization, cleanup audit and preservation of active files. |
| AC-DG-03 | Record snapshot start and completion, capture recovery and retry outcomes. Retain and display available sanitized failure context. | DONE | A three-node Ratis test used a real remote child process to emit a lease retry, snapshot markers and a connection failure before exiting. The supervisor restarted it. Another node read task, node and destination diagnostics and checked the task export for event order, IDs, row counts, SQLSTATE and redaction. A PostgreSQL 17.12 fixture verified snapshot markers, target consistency and resumption after the Worker was killed. |

The node page reads retained structured events from the selected executor. Node export includes each matching page. Node cleanup affects that executor’s event index. Task cleanup affects the selected task’s capture, destination and failure diagnostics. Older events display the information that was retained.
