import json
from pathlib import Path
import unittest


class OscarSubscriptionTest(unittest.TestCase):
    def test_isolated_postgres_replay(self):
        report = Path(__file__).resolve().parents[2]/'docs/sdd/021-interactive-workspace/capture-5473d858/oscar-subscription.json'
        result = json.loads(report.read_text())
        self.assertEqual(result["mechanism"], "CREATE CDC BY PRIMARY KEY")
        self.assertTrue(result["image"].startswith("sha256:"))
        self.assertTrue(result["postgres"].startswith("sha256:"))
        checks = result["checks"]
        self.assertIn("snapshot {1=10}", checks["install"])
        self.assertIn("after D before paired I", checks["crash"])
        self.assertTrue(checks["resume"].startswith("applied=5 target={3=21}"))
        self.assertEqual(checks["repeat"], checks["resume"].replace("applied=5", "applied=0"))
        self.assertIn("sequence=4, operation=D", checks["resume"])
        self.assertIn("sequence=4, operation=I", checks["resume"])
        self.assertNotIn("key=99", checks["resume"])
        self.assertIn("Fenced reverse commits", checks["reject"])
        self.assertIn("Rejected invisible PK-only mutation", checks["reject"])
