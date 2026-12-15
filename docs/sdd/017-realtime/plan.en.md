# RM-SDD-017 · plan

Start with same-port standalone SSE. REST retains authorization and mutations. Derive notifications from the approval ledger. Sample shared node state once per controller every four seconds.

RT-03 Merge concurrent reads across devices for the same account. Only acknowledge visible, current states. A new state is unread. RT-04 Show active faults only within task scope and clear them after recovery.

Resolve pinned owners via RatisWorkspaceWriteRoutes and reuse RatisOwnerQueries authorization, lease and directory validation. Shared audit can signal refresh only. Treat owner failure as unknown without clearing pending items or executing changes.
