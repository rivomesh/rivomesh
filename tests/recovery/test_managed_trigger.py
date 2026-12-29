import sys
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "tools" / "capture"))
from managed_trigger import statements
from profiles import plans,CaptureManagement


class TriggerSqlTest(unittest.TestCase):
    def test_profiles_keep_legacy_reader_and_reject_unordered_wal(self):
        for product in ("GREENPLUM","CLOUDBERRY","H2_DATABASE","SAP_HANA","OSCAR"):
            legacy, *options = plans(product)
            if product == "OSCAR":
                native = options.pop(0)
                self.assertEqual(native.mechanism, "DATABASE_CDC")
                self.assertEqual(native.management, CaptureManagement.DATABASE_MANAGED)
                self.assertIsNone(native.reader)
                self.assertIn("SHARE_LOCK", native.requires)
            addon, = options
            self.assertEqual(legacy.management, CaptureManagement.BUSINESS_MANAGED)
            if product in ("CLOUDBERRY","GREENPLUM"):
                self.assertIsNone(addon.reader)
            else:
                self.assertEqual(addon.reader,legacy.reader)
                self.assertEqual(addon.management, CaptureManagement.CONNECTOR_MANAGED)

    def test_reject_unsafe_or_ambiguous_names(self):
        for names in [[], ["X","X"], ["X", "X;DROP"], ["_RM_SIDE"], ["lower"]]:
            with self.assertRaises(ValueError):
                list(statements("GRID","ORDERS",names))
        for product in ("MYSQL", "OTHER"):
            with self.assertRaises(ValueError):
                list(statements("GRID","ORDERS",["ID"],product=product))

    def test_new_identity_and_full_images(self):
        for product in ("OSCAR", "SAP_HANA"):
            def plan():
                return list(statements("GRID","ORDERS",["ID","NOTE"],product=product))
            ddl = plan()
            self.assertNotEqual(ddl[-1], plan()[-1])
            self.assertTrue(ddl[-1].startswith("INSERT INTO"))
            update = next(item for item in ddl if "AFTER UPDATE" in item)
            self.assertLess(update.index("'U0'"),update.index("'U1'"))
            self.assertIn("_RM_COUNT",update)
            self.assertNotIn("COMMIT",update)
            self.assertNotIn("DROP ", " ".join(ddl))
            self.assertIn("UPDATE_TRANSACTION_ID" if product=="SAP_HANA" else "ON COMMIT DELETE ROWS"," ".join(ddl))
