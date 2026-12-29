from pathlib import Path
from contextlib import nullcontext
import json
import subprocess
import sys
import tempfile
import unittest
from unittest.mock import patch

sys.path.insert(0,str(Path(__file__).resolve().parents[1]/"fixtures/workspace"))
import hana_subscription as probe


class SubscriptionQualification(unittest.TestCase):
    def test_creation_and_readback_are_insufficient(self):
        def fake(*args):
            return "sha256:fixture" if args[0]=="inspect" else "127.0.0.1:39041"
        for phase in ("virtualRead", "registration", "queue", "distribute", "delivery"):
            with self.subTest(phase=phase), tempfile.TemporaryDirectory() as work:
                output = Path(work)/"evidence.json"
                result = subprocess.CompletedProcess([],0,phase+"=PASS")
                with patch.object(probe,"setup"), patch.object(probe,"docker",fake), patch.object(probe.subprocess,"run",return_value=result):
                    with self.assertRaises(RuntimeError):
                        probe.check("driver","test","sensitive",output)
                self.assertNotIn("sensitive",output.read_text())
                self.assertEqual(json.loads(output.read_text())["steps"]["subscription"][phase],"PASS")

    def test_no_public_port(self):
        with patch.object(probe,"setup"), patch.object(probe,"docker",return_value="0.0.0.0:39013"):
            with self.assertRaises(ValueError):
                probe.check("driver","test","sensitive",None)

    def test_agent_needs_registration_and_ordered_handoff(self):
        def fake(*args):
            return "sha256:fixture" if args[0]=="inspect" else "127.0.0.1:39041"
        phases = ["agentRegistration","virtualRead","registration","queue","baseline","distribute","handoff","delivery"]
        for missing in [None,*phases,"wrongAdapter","noAgents","wrongOrder","sqlError","duplicate"]:
            with self.subTest(missing=missing), tempfile.TemporaryDirectory() as work:
                lines = ["version=2.00.089.06.1792503220","dpserver=1","adapter=HanaAdapter","secret=never-log"]
                lines.append("agents=0" if missing=="noAgents" else "agents=1")
                lines += [f"{phase}=PASS" for phase in phases if phase!=missing]
                if missing=="wrongAdapter":
                    lines[2]="adapter=hanaodbc"
                if missing=="wrongOrder":
                    lines[-2],lines[-3]=lines[-3],lines[-2]
                if missing=="sqlError":
                    lines.append("sqlCode=256")
                if missing=="duplicate":
                    lines.append("delivery=PASS")
                output=Path(work)/"proof.json"
                result=subprocess.CompletedProcess([],0,"\n".join(lines))
                with patch.object(probe,"setup"), patch.object(probe,"docker",fake), \
                     patch.object(probe,"registered_agent",return_value=nullcontext("RM_AGENT_TEST")), \
                     patch.object(probe.subprocess,"run",return_value=result) as run:
                    def check():
                        probe.check("driver","cid","never-log",output,bootstrap=Path("local"))
                    if missing:
                        with self.assertRaises(RuntimeError):
                            check()
                    else:
                        check()
                    self.assertEqual(run.call_args.args[0][-1],"RM_AGENT_TEST")
                if output.exists():
                    self.assertNotIn("never-log",output.read_text())
                    self.assertEqual(json.loads(output.read_text())["result"],"BLOCKED" if missing else "PASS")

    def test_agent_uses_ephemeral_account_and_cleans_up_after_failure(self):
        with patch.object(probe.subprocess,"run") as run:
            with self.assertRaisesRegex(ValueError,"probe"):
                with probe.registered_agent(Path("local"),"fixture","12345","master-secret"):
                    raise ValueError("probe")
            setup,register,cleanup=run.call_args_list
            self.assertEqual(register.args[0][1],"register")
            self.assertEqual(cleanup.args[0][1],"unregister")
            self.assertEqual(register.args[0][2:],cleanup.args[0][2:])
            self.assertEqual(register.kwargs["input"],cleanup.kwargs["input"])
            self.assertNotIn("master-secret",str([register,cleanup]))
            self.assertNotIn("master-secret",str(setup.args))
