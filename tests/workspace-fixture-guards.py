"""Offline negative cases for the optional workspace acceptance fixtures."""
from pathlib import Path
import runpy
import subprocess
import sys
import tempfile
import unittest
from unittest.mock import patch

sys.path.insert(0,str(Path(__file__).resolve().parent/"fixtures"/"workspace"))
import dedicated_evidence
import gauss_cn_fault
import acceptance_gate as gate
import polardb_matrix
import workspace_batch as batch


class FixtureGuards(unittest.TestCase):
    def test_browser_evidence_binds_product_fixture_and_download(self):
        verify = runpy.run_path(str(Path(__file__).with_name("workspace-release-audit.py")))["verify"]
        digest = "a"*64
        common = dict(product="MYSQL", version="8", topology="isolated, Chrome",
                      artifact=digest, reference="MYSQL-browser.json")
        row = dict(common, action="export", state="READ_ONLY")
        report = dict(common, fixture="mysql.py", actions=["export", "metrics"],
                      hashes=dict.fromkeys(("artifact","sources","browser","chromium","executable"), digest),
                      log_sha256=digest, assertions=["PASS downloaded CSV and single-row statistics SELECT",
                                                    "PASS tenant completion, insertion and live result SELECT"])
        verify(row, report, digest)
        for invalid in (dict(fixture="other.py"), dict(log_sha256=""), dict(assertions=[]), dict(hashes={})):
            with self.assertRaises(ValueError):
                verify(row, report | invalid, digest)

    def test_browser_needs_same_native_query_version_and_cancellation_needs_its_marker(self):
        tools = runpy.run_path(str(Path(__file__).with_name("workspace-release-audit.py")))
        row = dict(product="MYSQL", version="8", topology="single", reference="MYSQL.json",
                   action="query", state="READ_ONLY", artifact="abc")
        browser = row | dict(action="export", reference="MYSQL-browser.json")
        tools["check_browser_versions"]([row, browser])
        for rows in ([browser], [row, browser | dict(version="9")]):
            with self.assertRaises(ValueError):
                tools["check_browser_versions"](rows)
        with self.assertRaises(ValueError):
            tools["verify"](row | dict(action="cancel", state="WRITTEN"),
                            row | dict(actions=["cancel"], assertions=[]), "abc")

    def test_release_audit_refuses_added_actions_and_simulation_promotion(self):
        verify = runpy.run_path(str(Path(__file__).with_name("workspace-release-audit.py")))["verify"]
        data = dict(product="CLICKHOUSE", version="25", topology="fixture", artifact="abc")
        report = dict(data, actions=["cancel","recovery"])
        row = dict(data, reference="CLICKHOUSE.json", action="cancel", state="SIMULATED")
        verify(row,report,"abc")
        # Editing both CSV and JSON cannot add a new action to a fixture.
        with self.assertRaises(ValueError):
            verify(row | dict(action="direct"), report | dict(actions=["direct"]), "abc")
        for change in (dict(action="direct"),dict(state="WRITTEN"),dict(version="26"),
                       dict(artifact="def"),dict(topology="cluster"),dict(reference="OTHER.json")):
            with self.assertRaises(ValueError):
                verify(row | change, report, "abc")

    def test_simulation_cannot_replace_live_qualification(self):
        tools = runpy.run_path(str(Path(__file__).with_name("workspace-release-audit.py")))
        for product, profile in tools["PROFILES"].items():
            data = dict(product=product, version="fixture", topology=profile.topology, artifact="abc",
                        reference=product+"-simulation.json")
            report = dict(data, fixture=profile.script, assertions=list(profile.markers), actions=list(profile.actions))
            row = dict(data, action=profile.actions[0], state="SIMULATED")
            tools["verify"](row, report, "abc")
            for change in (dict(state="WRITTEN"),dict(state="READ_ONLY"),dict(action="export")):
                with self.assertRaises(ValueError):
                    tools["verify"](row | change, report, "abc")
            with self.assertRaises(ValueError):
                tools["verify"](row, report | dict(assertions=[]), "abc")

    def test_approval_requires_every_grid_assertion(self):
        markers = [batch.CRUD,"PASS H2_DATABASE scoped saved reader,",
                   "PASS independent approval, initiator execution and SELECT-only source and sink",
                   "PASS source and sink, default and explicit database, empty grid insert and delete",
                   "PASS NULL, Unicode, stale row and changed index refusal"]
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            jar = root/"fixture.jar"
            jar.write_bytes(b"jar")
            for missing in markers:
                output = "\n".join(m for m in markers if m != missing).encode()
                result = subprocess.CompletedProcess([],0,stdout=output)
                with patch.object(batch,"version",return_value="test"), patch.object(
                        subprocess,"run",return_value=result), self.assertRaises(ValueError):
                    list(batch.run("H2_DATABASE",jar,batch.digest(jar),root))
                self.assertFalse((root/"H2_DATABASE.json").exists())

    def test_disjoint_batches_reject_duplicate_actions_and_mixed_artifacts(self):
        import re
        products = re.findall(r"^\| [^|]+ \| ([A-Z][A-Z0-9_]+) \|",
                              (gate.SPEC/"product-baseline.md").read_text(), re.M)
        inventory = [product+" | SQL | fixture" for product in products]
        row = dict(product="MARIADB", action="query", state="READ_ONLY", artifact="a",
                   version="test", topology="test", reference="sample.json")
        other = dict(row, product="PERCONA_SERVER")
        results = list(gate.matrix(inventory, [row,other], "a"))
        self.assertEqual(sum(r["state"]=="READ_ONLY" for r in results), 2)
        for invalid in (row, dict(other,artifact="b")):
            with self.assertRaises(ValueError):
                list(gate.matrix(inventory, [row,invalid], "a"))

    def test_rejects_other_engine_replica_and_wrong_catalog_before_ddl(self):
        for version, context in (([],["probe","0"]), ([["polardb_version","8"]],["probe","1"]),
                                 ([["polardb_version","8"]],["other","0"])):
            def request(path, payload):
                sql = payload["sql"]
                self.assertTrue(sql.startswith(("SHOW ", "SELECT ")))
                return {"results":[{"rows":version if sql.startswith("SHOW") else [context]}]}
            with self.assertRaises(RuntimeError):
                polardb_matrix.verify(request,1,"probe")

    def test_disagreeing_polar_roles_stop_before_ddl(self):
        def request(path, payload):
            if payload["sql"].startswith("SHOW"):
                return {"results":[{"rows":[["polardb_version","8.0" if payload["role"]=="SOURCE" else "8.4"]]}]}
            self.assertTrue(payload["sql"].startswith("SELECT "))
            return {"results":[{"rows":[["probe","0"]]}]}
        with self.assertRaisesRegex(RuntimeError,"versions differ"):
            polardb_matrix.verify(request,1,"probe")

    def test_dedicated_evidence_only_after_cleanup_and_stable_build(self):
        import csv
        with tempfile.TemporaryDirectory() as directory:
            root=Path(directory)
            jar=root/"fixture.jar"
            jar.write_bytes(b"jar")
            def failed():
                raise RuntimeError("cleanup failed")
            def changed():
                jar.write_bytes(b"modified")
                return "fixture","isolated"
            for run in (failed,changed):
                target=root/run.__name__
                with self.assertRaises((ValueError,RuntimeError)):
                    dedicated_evidence.verify_dedicated("GAUSSDB",jar,target,run)
                self.assertFalse((target/"evidence.csv").exists())
            target=root/"positive"
            dedicated_evidence.verify_dedicated("POLARDB",jar,target,lambda:("fixture","isolated"))
            with (target/"evidence.csv").open() as data:
                rows=list(csv.DictReader(data))
            self.assertEqual([r["action"] for r in rows],["query","direct","readback"])
            self.assertTrue(all(r["artifact"]==batch.digest(jar) and (target/r["reference"]).exists() for r in rows))

    def test_wrong_database_or_single_dn_never_reaches_gauss_writes(self):
        from contextlib import contextmanager
        for name,count in (("other",2),("fixture",1),("fixture",0)):
            def request(path,payload,status=200):
                if path=="/api/connections":
                    return {"revision":"fixture"}
                statement=payload["sql"]
                self.assertTrue(statement.startswith("SELECT "))
                return {"results":[{"rows":[[name if "current_database()" in statement else str(count)]]}]}
            @contextmanager
            def isolated(_):
                yield request,None
            with patch.object(gauss_cn_fault,"controller",isolated),patch.object(
                    gauss_cn_fault.gauss_grid_http,"verify",side_effect=AssertionError("unsafe target")):
                with self.assertRaisesRegex(RuntimeError,"Wrong database|Distributed database required"):
                    gauss_cn_fault.run("unused",5432,"fixture","sample","tester","fixture")

    def test_pulsar_metadata_alone_never_proves_publication(self):
        with tempfile.TemporaryDirectory() as directory:
            root=Path(directory)
            jar=root/"fixture.jar"
            jar.write_bytes(b"jar")
            for partial in ("","PASS Pulsar independent approval","PASS Pulsar independent retained payload readback"):
                output=(batch.CASES["PULSAR"][2]+"\n"+partial).encode()
                result=subprocess.CompletedProcess([],0,stdout=output)
                with patch.object(batch,"version",return_value="fixture"),patch.object(
                        subprocess,"run",return_value=result),self.assertRaisesRegex(ValueError,"publication"):
                    list(batch.run("PULSAR",jar,batch.digest(jar),root))
                self.assertFalse((root/"PULSAR.json").exists())

    def test_kafka_metadata_alone_never_proves_publication(self):
        with tempfile.TemporaryDirectory() as directory:
            root=Path(directory)
            jar=root/"fixture.jar"
            jar.write_bytes(b"jar")
            for partial in ("","PASS Kafka independent approval","PASS Kafka independent partition readback",
                            "PASS Kafka independent approval\nPASS Kafka independent partition readback",
                            "PASS Kafka independent approval\nPASS Kafka independent partition readback\nPASS Kafka inactive group rewind"):
                output=(batch.CASES["KAFKA"][2]+"\n"+partial).encode()
                result=subprocess.CompletedProcess([],0,stdout=output)
                with patch.object(batch,"version",return_value="fixture"),patch.object(
                        subprocess,"run",return_value=result),self.assertRaisesRegex(ValueError,"publication"):
                    list(batch.run("KAFKA",jar,batch.digest(jar),root))
                self.assertFalse((root/"KAFKA.json").exists())

    def test_does_not_credit_failed_missing_or_changed_build(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            jar = root/"fixture.jar"
            jar.write_bytes(b"jar")
            for status, output, artifact in ((1,batch.CRUD,batch.digest(jar)),(0,"",batch.digest(jar)),
                                             (0,batch.CRUD,"different")):
                result = subprocess.CompletedProcess([],status,stdout=output.encode())
                with patch.object(batch,"version",return_value="test"), patch.object(
                        subprocess,"run",return_value=result), self.assertRaises(ValueError):
                    list(batch.run("H2_DATABASE",jar,artifact,root))
                self.assertFalse((root/"H2_DATABASE.json").exists())


if __name__ == "__main__":
    unittest.main()
