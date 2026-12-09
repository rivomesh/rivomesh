# RM-SDD-013 v0.1 · Data workspace, connection grants and audit · Specification

- **DW-01 · P0** The data workspace exposes native SQL and native data querying. Non-admins use only their granted restricted query profiles, with out-of-scope or side-effecting statements rejected by the server.
- **DW-02 · P0** SQL audits record sanitized statements and execution summaries. The server supports combined audit filters and retains contiguous audit-chain export.
- **DW-03 · P1** The editor supports dialect and object completion, formatting, current statement execution, cancellation, result export and query history within current connection grants.
- **DW-04 · P1** Fix connection creation layout in both locales, group connection card actions, open first-party connector details and show effective session and OIDC eligibility in the console.
