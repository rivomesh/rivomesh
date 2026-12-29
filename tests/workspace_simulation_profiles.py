"""Explicit simulation scopes. No entry in this table is eligible for live credit."""
from typing import NamedTuple


class Profile(NamedTuple):
    script: str
    topology: str
    actions: tuple[str, ...]
    markers: tuple[str, ...]


PROFILES = {
    "SQLSERVER": Profile("relational_compat.py", "H2 MSSQLServer compatibility, bound grid plan",
        ("query","direct","readback"),
        ("PASS SQLSERVER simulated bound grid, stale NULL refusal, rollback and readback",)),
    "GAUSSDB": Profile("gauss_local_fault.py", "single-node GaussDB, simulated CN loss",
        ("direct","readback","recovery"),
        ("PASS simulated CN b'never' COMMITTED", "PASS simulated CN b'never' ROLLED_BACK",
         "PASS simulated CN b'INSERT ' ROLLED_BACK", "PASS simulated CN b'COMMIT' OUTCOME_UNKNOWN")),
    "IBM_MQ": Profile("ibm_directory_check.py", "offline SDK, no queue manager",
        ("query",), ("PASS IBM directory HTTP, SDK present False", "PASS IBM directory HTTP, SDK present True")),
    "POLARDB": Profile("polardb_sim.py", "MySQL compatibility, temporary product marker substitution",
        ("query","preview","submit","approve","direct","readback"),
        ("PASS POLARDB bounded SELECT, denied write and connection ACL revocation",
         "PASS POLARDB separate reviewer, approval and proposer execution",
         "PASS POLARDB stale plan rejected, mixed grid changes and atomic rollback")),
}
for product in ("CLOUDBERRY","IBM_DB2","ORACLE","SAP_HANA"):
    PROFILES[product] = Profile("analytical_compat.py" if product=="CLOUDBERRY" else "relational_compat.py",
        "H2 compatibility simulation", ("query","direct","readback"),
        (f"PASS {product} simulation bounded query, lineage, CRUD, stale batch and revocation rollback",))
for product in ("DORIS","GBASE_8A","HIVE","STARROCKS"):
    PROFILES[product] = Profile("analytical_compat.py", "H2 compatibility simulation", ("query",),
        (f"PASS {product} endpoint and simulated shared read/append contract",))
