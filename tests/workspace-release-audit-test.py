"""A query-only report cannot attest to additional workspace actions."""
from pathlib import Path
import runpy
import unittest

verify = runpy.run_path(str(Path(__file__).with_name("workspace-release-audit.py")))["verify"]


class ReleaseAuditTest(unittest.TestCase):
    def test_message_export_cannot_prove_metrics(self):
        row=dict(product='KAFKA',artifact='a'*64,topology='isolated single node, Chrome',
                 version='fixture',reference='KAFKA-browser.json',action='export',state='READ_ONLY')
        report=dict(row,fixture='kafka.py',actions=['export'],log_sha256='b'*64,
                    hashes={k:'a'*64 for k in ('artifact','sources','browser','chromium','executable')},
                    assertions=['PASS exact native CSV download KAFKA'])
        verify(row,report,row['artifact'])
        with self.assertRaisesRegex(ValueError,'Invalid Chrome evidence'):
            verify(dict(row,action='metrics'),report,row['artifact'])
        with self.assertRaisesRegex(ValueError,'Invalid Chrome evidence'):
            verify(row,dict(report,assertions=['PASS exact native CSV download PULSAR']),row['artifact'])

    def test_redis_receipt_alone_does_not_verify_a_query(self):
        common = dict(product="REDIS", artifact="a"*64, topology="three voters", version="fixture")
        report = dict(common, actions=["query"], assertions=[])
        row = dict(common, reference="REDIS.json", action="query", state="READ_ONLY")
        with self.assertRaisesRegex(ValueError, "Missing Redis query"):
            verify(row, report, common["artifact"])

    def test_grid_readback_alone_cannot_certify_crash_recovery(self):
        for product in ('GREENPLUM','OSCAR','H2_DATABASE','POSTGRESQL'):
            common = dict(product=product, artifact="a"*64, topology="single node", version="fixture")
            report = dict(common, actions=["query","readback","recovery"], assertions=[])
            row = dict(common, reference=product+".json", action="recovery", state="WRITTEN")
            with self.subTest(product=product), self.assertRaisesRegex(ValueError,"Missing crash recovery"):
                verify(row, report, common["artifact"])

    def test_missing_action_assertions(self):
        for product, actions in (("OSCAR", "preview submit approve"),
                                 ("ELASTICSEARCH", "metrics preview submit approve direct readback")):
            common = dict(product=product, artifact="a"*64, topology="isolated single node", version="fixture")
            report = dict(common, actions=["query", *actions.split()], assertions=[])
            row = dict(common, reference=product+".json", action="query", state="READ_ONLY")
            verify(row, report, common["artifact"])
            for action in actions.split():
                state = "READ_ONLY" if action in ("preview", "metrics") else "WRITTEN"
                with self.subTest(product=product, action=action), self.assertRaisesRegex(ValueError, "Missing"):
                    verify(dict(row, action=action, state=state), report, common["artifact"])


    def test_cancel_does_not_certify_other_actions(self):
        from cancel_live import MARKER
        common=dict(product='MARIADB',version='fixture',topology='isolated single node',
                    artifact='a'*64,reference='MARIADB-cancel.json')
        report=dict(common,actions=['cancel'],assertions=[MARKER+' MARIADB'],
                    fixture='mariadb.py',sources_sha256='b'*64)
        row=dict(common,state='WRITTEN',action='cancel')
        verify(row,report,common['artifact'])
        with self.assertRaises(ValueError):
            verify(dict(row,action='recovery'),report,common['artifact'])
        with self.assertRaises(ValueError):
            verify(row,dict(report,assertions=[]),common['artifact'])


if __name__ == "__main__":
    unittest.main()
