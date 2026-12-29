"""Local provisioning options. These do not expand the runtime route allowlist."""
from dataclasses import asdict, dataclass
from enum import StrEnum
import json


class CaptureManagement(StrEnum):
    DATABASE_MANAGED = "DATABASE_MANAGED"
    CONNECTOR_MANAGED = "CONNECTOR_MANAGED"
    BUSINESS_MANAGED = "BUSINESS_MANAGED"
    EXTERNAL_SERVICE = "EXTERNAL_SERVICE"


@dataclass(frozen=True)
class CapturePlan:
    product: str
    mechanism: str
    management: CaptureManagement
    reader: str | None
    component: str
    requires: tuple[str, ...]

    def __post_init__(self):
        if self.mechanism == "DISTRIBUTED_WAL" and self.reader is not None:
            raise ValueError("Local segment positions cannot establish distributed commit order")
        if self.mechanism == "TRIGGER" and self.reader != "TRANSACTIONAL_OUTBOX":
            raise ValueError("Incompatible trigger reader")


def plans(product):
    managed = CaptureManagement.CONNECTOR_MANAGED
    if product not in {"OSCAR","SAP_HANA","H2_DATABASE","GREENPLUM","CLOUDBERRY"}:
        raise ValueError(product)
    yield CapturePlan(product, "TRANSACTIONAL_OUTBOX", CaptureManagement.BUSINESS_MANAGED,
                      "TRANSACTIONAL_OUTBOX", "application", ("BUSINESS_COOPERATION","PRIMARY_KEY","SINGLE_TABLE"))
    if product == "OSCAR":
        yield CapturePlan(product, "DATABASE_CDC", CaptureManagement.DATABASE_MANAGED, None,
                          "OscarCdcWindow.java",
                          ("PRIMARY_KEY", "SINGLE_TABLE", "QUIESCED_INSTALL", "RETAINED_FEED", "SHARE_LOCK"))
    if product in {"GREENPLUM","CLOUDBERRY"}:
        yield CapturePlan(product, "DISTRIBUTED_WAL", CaptureManagement.DATABASE_MANAGED, None,
                          "rm_gp_probe" if product == "GREENPLUM" else "test_decoding",
                          ("REPLICATION_PRIVILEGE","DEDICATED_SLOT","DISTRIBUTED_COMMIT_ORDER"))
    else:
        yield CapturePlan(product, "TRIGGER", managed, "TRANSACTIONAL_OUTBOX",
                          "H2Capture" if product == "H2_DATABASE" else "managed_trigger.py",
                          ("PRIMARY_KEY","SINGLE_TABLE","QUIESCED_INSTALL","TRIGGER_DDL"))


if __name__ == "__main__":
    import sys
    print(json.dumps([asdict(p) for p in plans(sys.argv[1])], indent=2))
