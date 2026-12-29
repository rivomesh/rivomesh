import json
from pathlib import Path
import sys
import unittest

here = Path(__file__).resolve()
sys.path.insert(0, str(here.parents[1]/"fixtures/workspace"))
from mpp_wal_check import validate

EVIDENCE = here.parents[2] / "docs/sdd/021-interactive-workspace/capture-5473d858"


class SegmentTraceTest(unittest.TestCase):
    def test_trace_and_failure_boundaries(self):
        for name in ("greenplum", "cloudberry"):
            def trace():
                return json.loads((EVIDENCE / (name + ".json")).read_text())
            result = trace()
            self.assertEqual(result["localCommitPositions"],validate(result))
            self.assertIn("RM_XACT_ID",result["nodes"]["coordinator"]["events"]["error"])
            broken = trace()
            del broken["nodes"]["1"]
            with self.assertRaises(ValueError):
                validate(broken)
            for index in (0,1,-1):
                broken = trace()
                broken["nodes"]["0"]["events"].pop(index)
                with self.assertRaises(ValueError):
                    validate(broken)

    def test_distributed_commit_recovery(self):
        from mpp_replay import recover, ordered, replay
        from tempfile import TemporaryDirectory
        from copy import deepcopy
        for name in ("greenplum", "cloudberry"):
            result = json.loads((EVIDENCE / (name + ".json")).read_text())
            self.assertTrue(result["overlap"] and result["splitAckChecked"])
            first, second = result["recovery"]
            self.assertGreater(int(first["gid"].split("-")[-1]), int(second["gid"].split("-")[-1]))
            acknowledgements = []
            self.assertEqual(result["recovery"], recover(result, acknowledgements.append))
            self.assertEqual(["0", "1"], acknowledgements)
            with TemporaryDirectory() as tmp:
                path = str(Path(tmp)/"test.db")
                replay(path, result)
                changed = deepcopy(result)
                changed["topology"][1] += "|replacement"
                with self.assertRaisesRegex(ValueError, "Changed recovery window"):
                    replay(path, changed)
            for node in ("coordinator", "0", "1"):
                for token in (("distributed commit", "distributed forget")
                              if node == "coordinator" else ("prepare", "commit prepared")):
                    broken = deepcopy(result)
                    records = broken["nodes"][node]["physical"]["records"]
                    records.remove(next(r for r in records if token in r.lower().replace("_", " ")))
                    with self.assertRaises(ValueError):
                        ordered(broken)
                broken = deepcopy(result)
                physical = broken["nodes"][node]["physical"]
                physical["end"] = physical["start"]
                with self.assertRaises(ValueError):
                    ordered(broken)
            broken = deepcopy(result)
            records = broken["nodes"]["0"]["physical"]["records"]
            records[-1] += "9"
            with self.assertRaises(ValueError):
                ordered(broken)
