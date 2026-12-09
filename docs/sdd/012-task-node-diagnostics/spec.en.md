# RM-SDD-012 v0.1 · Task and node diagnostic logs · Specification

- **DG-01 · P0** Tasks and nodes offer structured event search and export with execution node, phase, error code and original timestamp.
- **DG-02 · P0** Diagnostic history has size and age limits. Cleanup only removes rotated diagnostic segments and preserves active files, sync journals and audit chains.
- **DG-03 · P1** Record snapshot start and completion, capture recovery and retry outcomes. Retain and display available sanitized failure context.
