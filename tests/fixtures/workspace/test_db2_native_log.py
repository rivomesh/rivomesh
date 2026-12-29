"""Synthetic Db2 log headers. No server, vendor software or license required."""
import unittest
from unittest.mock import patch
from subprocess import TimeoutExpired
from db2_native_log import check, startup_failure, setup_diagnostic


class LogTest(unittest.TestCase):
    rows="""7/9223372036854775807 00000000000a 004e 165
7/9223372036854775821 00000000000a 0084 0
8/0 00000000000b 004e 163
8/17 00000000000b 0041 0
8/19 00000000000c 004e 163
8/23 00000000000c 004e 161
8/29 00000000000c 0084 0
"""

    @patch("db2_native_log.docker")
    def test_timeout_diagnostic_does_not_export_log_or_hide_setup_error(self, docker):
        docker.return_value = "private SQL text db2sysc exited prematurely."
        self.assertEqual(setup_diagnostic("fixture"), "DB2_SYSTEM_CONTROLLER_EXITED")
        docker.side_effect = TimeoutExpired("private command", 40)
        self.assertEqual(setup_diagnostic("fixture"), "DB2_DIAGNOSTIC_UNAVAILABLE")

    def test_startup_failure_is_specific_and_redacted(self):
        timeout = "sqloWaitIPCWaitPost msgrcv ENOMSG"
        self.assertEqual(startup_failure("private SQL text"),"DB2_MANAGER_START_FAILED")
        self.assertEqual(startup_failure(timeout),"DB2_IPC_TIMEOUT")
        self.assertEqual(startup_failure(timeout+" db2sysc exited prematurely."),"DB2_SYSTEM_CONTROLLER_EXITED")

    def test_restart(self):
        check(("RANGE\n"+self.rows)*2)

    def test_malformed_even_when_replay_matches(self):
        for wrong in ("8/+23", "08/23", "8/2_3", "8/23/0", "8/23 0", "8/23 00000000000z"):
            with self.subTest(wrong=wrong),self.assertRaises(AssertionError):
                check(("RANGE\n"+self.rows.replace("8/23",wrong))*2)
        for extra in ("004e 169", "0084 1", "004e 0161"):
            with self.subTest(extra=extra),self.assertRaises(AssertionError):
                check(("RANGE\n"+self.rows+"9/0 00000000000f "+extra+"\n")*2)

    def test_normal_and_empty_page_variants(self):
        for op, variant in (("165","162"), ("161","164")):
            with self.subTest(variant=variant):
                check(("RANGE\n"+self.rows.replace("004e "+op,"004e "+variant))*2)

    def test_unknown_or_orphan_frame_even_when_both_ranges_match(self):
        for suffix in ("004e 0", "ffff 0", "0084 0", "0041 0"):
            with self.subTest(suffix=suffix), self.assertRaises(AssertionError):
                check(("RANGE\n"+self.rows+"9/0 00000000000a "+suffix+"\n")*2)

    def test_compensation_requires_pending_transaction_and_abort(self):
        rows=self.rows.replace('8/17', '8/16 00000000000b 0043 0\n8/17')
        check(('RANGE\n'+rows)*2)
        for invalid in (rows.replace('0041','0084'),rows.replace('00b 0043','00e 0043')):
            with self.assertRaises(AssertionError):
                check(('RANGE\n'+invalid)*2)

    def test_invalid(self):
        for wrong in (self.rows.replace("8/23","8/19"),self.rows.replace("8/23","7/99"),
                      self.rows.replace("8/23","8/18446744073709551616"),
                      self.rows.replace("0041","0084"),self.rows.replace("00000000000c 0084","00000000000a 0084")):
            with self.subTest(wrong=wrong),self.assertRaises(AssertionError):
                check(("RANGE\n"+wrong)*2)
        with self.assertRaises(AssertionError):
            check("RANGE\n"+self.rows+"RANGE\n"+self.rows.replace("8/23","8/24"))


if __name__=="__main__":
    unittest.main()
