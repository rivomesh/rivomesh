import hashlib
import tempfile
import unittest
from pathlib import Path
from native_coverage import validated, complete


class CoverageTest(unittest.TestCase):
    def setUp(self):
        directory=tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.jar=Path(directory.name)/"artifact"
        self.jar.write_bytes(b"fixture")
        self.report=dict(artifactSha256=hashlib.sha256(b"fixture").hexdigest(),
                         releaseQualified=False,cases=[
            dict(script="vendor_logical.py",variant=["kingbase"],scope="source to PostgreSQL",result="PASS"),
            dict(script="vendor_logical.py",variant=["gbase8c"],scope="source to PostgreSQL",result="SKIPPED"),
            dict(script="clickhouse_mutation.py",variant=[],scope="negative control",result="PASS")])

    def test_evidence_does_not_cross_product_or_scope(self):
        rows=validated(self.report,self.jar)
        self.assertEqual(16,len(rows))
        self.assertEqual("PASS",rows["KINGBASE"]["probe"])
        self.assertEqual("SKIPPED",rows["GBASE_8C"]["probe"])
        self.assertEqual("MISSING",rows["APACHE_AGE"]["probe"])
        self.assertEqual("negative control",rows["CLICKHOUSE"]["scope"])
        self.report["cases"][0]["scope"]="catalog"
        self.assertEqual("MISSING",validated(self.report,self.jar)["KINGBASE"]["probe"])

    def test_simulation_and_registration_cannot_qualify_log_reads(self):
        cases=self.report["cases"]
        cases.extend([dict(script="log_boundaries.py",variant=[],scope="simulation",result="PASS"),
                      dict(script="gbase8s_cdc.py",variant=[],scope="registration",result="PASS")])
        rows=validated(self.report,self.jar)
        self.assertEqual("MISSING",rows["OCEANBASE"]["probe"])
        self.assertEqual("MISSING",rows["GBASE_8S"]["probe"])

    def test_gate_requires_all_auxiliary_checks_and_rejects_duplicates(self):
        rows={"fixture":dict(scope="protocol",probe="PASS")}
        cases=[dict(script=s,scope=c,variant=[],result="PASS") for s,c in
               (("oceanbase_cdc.py","vendor log replay"),("psync_recovery.py","protocol"),("capture_selection.py","admission"),
                ("log_boundaries.py","simulation"))]
        self.assertTrue(complete(dict(cases=cases),rows))
        self.assertFalse(complete(dict(cases=cases[:-1]),rows))
        self.assertFalse(complete(dict(cases=cases+cases),rows))
        cases[0]["variant"]=["unexpected"]
        self.assertFalse(complete(dict(cases=cases),rows))

    def test_vendor_tool_does_not_qualify_sdk(self):
        case=dict(script="oceanbase_cdc.py",variant=[],scope="vendor log replay",result="PASS")
        self.report["cases"].append(case)
        self.assertEqual("MISSING",validated(self.report,self.jar)["OCEANBASE"]["probe"])
        case["scope"]="SDK tenant and row replay"
        self.assertEqual("PASS",validated(self.report,self.jar)["OCEANBASE"]["probe"])

    def test_new_sdk_report_requires_scn_and_replay(self):
        case=dict(script="oceanbase_cdc.py",variant=[],scope="SDK tenant and row replay",
                  result="PASS",outputSha256="0"*64,assertions=["PASS OceanBase SDK tenant and row replay"])
        self.report.update(formatVersion=2,cases=[case])
        with self.assertRaisesRegex(ValueError,"scope assertions"):
            validated(self.report,self.jar)
        case["assertions"].append("PASS OceanBase commit SCN before and after images")
        self.assertEqual("PASS",validated(self.report,self.jar)["OCEANBASE"]["probe"])
        self.assertFalse(complete(self.report,validated(self.report,self.jar)))
        case.pop("outputSha256")
        with self.assertRaisesRegex(ValueError,"run evidence"):
            validated(self.report,self.jar)

    def test_v3_requires_delivery_not_just_sdk_or_headers(self):
        for script,scope,markers in [
            ("db2_native_log.py","SDK synthetic frame",["PASS Db2 SDK layout","PASS Db2 SDK synthetic LRI ranges"]),
            ("dm_log_probe.py","archive SQL evidence",["PASS DM8 archived log row operations"]),
            ("test_db2_native_log.py","synthetic LRI validation",["OK"]),
            ("oceanbase_cdc.py","SDK tenant and row replay",["PASS OceanBase SDK tenant and row replay",
                "PASS OceanBase commit SCN before and after images"])
        ]:
            case=dict(script=script,variant=[],scope=scope,result="PASS",outputSha256="0"*64,assertions=markers)
            self.report.update(formatVersion=3,cases=[case])
            with self.subTest(script=script),self.assertRaises(ValueError):
                validated(self.report,self.jar)

    def test_rejects_wrong_artifact(self):
        self.jar.write_bytes(b"new")
        with self.assertRaises(ValueError):
            validated(self.report,self.jar)

    def test_rejects_inconsistent_summary(self):
        self.report["coverage"]=validated(self.report,self.jar)
        self.report["cases"][0]["result"]="FAIL"
        with self.assertRaises(ValueError):
            validated(self.report,self.jar)

    def test_rejects_duplicate_or_promoted_evidence(self):
        self.report["cases"].append(self.report["cases"][0])
        with self.assertRaises(ValueError):
            validated(self.report,self.jar)
        self.report["cases"].pop()
        self.report["releaseQualified"]=True
        with self.assertRaises(ValueError):
            validated(self.report,self.jar)


if __name__=="__main__":
    unittest.main()
