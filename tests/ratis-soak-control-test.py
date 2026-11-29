"""Deterministic deadline tests for the soak runner, without starting Docker."""
import ast
import json
from pathlib import Path
import re
import unittest


class Clock:
    def __init__(self):
        self.now = 0.0

    def monotonic(self):
        return self.now

    def sleep(self, seconds):
        self.now = round(self.now + seconds, 9)


def load_fixture_functions(clock):
    path = Path(__file__).with_name("ratis-worker-recovery.py")
    tree = ast.parse(path.read_text(encoding="utf-8"), filename=str(path))
    names = {"DockerCommandTimeout", "api", "soak_control"}
    functions = [node for node in tree.body if getattr(node, "name", None) in names]
    # Execute only the helpers. The rest of the executable fixture would start containers.
    helpers = ast.Module(body=functions, type_ignores=[])
    namespace = {"time": clock, "json": json, "re": re}
    exec(compile(helpers, str(path), "exec"), namespace)
    return namespace


class ControlSoakTest(unittest.TestCase):
    def setUp(self):
        self.clock = Clock()
        self.namespace = load_fixture_functions(self.clock)
        self.control = self.namespace["soak_control"]
        self.records = []

    def test_final_curl_timeout_keeps_owner_error_and_pre_cycle_failure(self):
        attempts = []

        def api(node, path, authorized, body, request, **limits):
            attempts.append((self.clock.now, node, path, limits))
            if len(attempts) < 4:
                self.clock.sleep(9.5)
                return '{"code":"OWNER_QUERY_UNAVAILABLE"}'
            self.clock.sleep(limits["transport_timeout"])
            raise RuntimeError("curl: (28) Operation timed out after 300 milliseconds with 0 bytes received")

        self.namespace["api"] = api
        with self.assertRaisesRegex(RuntimeError, "^Cycle 186 PRE_CYCLE_TASK_REVISION on b failed: "
                                                   "CONTROL_REQUEST_DEADLINE_EXCEEDED$"):
            self.control("b", "api/tasks/orders", "revision", self.records.append, 186, "PRE_CYCLE_TASK_REVISION")

        self.assertEqual([0, 9.9, 19.8, 29.7], [attempt[0] for attempt in attempts])
        self.assertEqual(30, self.clock.now)
        self.assertTrue(all(node == "b" and path == "api/tasks/orders" for _, node, path, _ in attempts))
        for started, _, _, limits in attempts:
            self.assertLessEqual(limits["timeout"], 10)
            self.assertAlmostEqual(30 - started, limits["transport_timeout"])
        self.assertEqual(["OWNER_QUERY_UNAVAILABLE"] * 3 + ["HTTP_RESPONSE_TIMEOUT"],
                         [record["code"] for record in self.records[:-1]])
        self.assertEqual({
            "kind": "failure", "cycle": 186, "phase": "PRE_CYCLE_TASK_REVISION", "node": "b",
            "endpoint": "api/tasks/orders", "requestId": None, "code": "CONTROL_REQUEST_DEADLINE_EXCEEDED",
            "lastTransientCode": "HTTP_RESPONSE_TIMEOUT", "lastApplicationCode": "OWNER_QUERY_UNAVAILABLE",
            "lastTransportCode": "HTTP_RESPONSE_TIMEOUT", "attempts": 4, "budgetMillis": 30000, "elapsedMillis": 30000.0,
        }, self.records[-1])

    def test_ambiguous_check_mutation_retries_same_id_body_and_route(self):
        requests = []
        body = {"action": "CHECK", "expectedRevision": "existing-task-revision"}

        def api(node, path, authorized, sent, request, **limits):
            requests.append((node, path, authorized, dict(sent), request))
            if len(requests) == 1:
                raise RuntimeError("curl: (28) response lost after commit")
            return '{"phase":"QUEUED"}'

        self.namespace["api"] = api
        accepted = self.control("b", "api/tasks/orders/actions", "phase", self.records.append, 12,
                                "PRE_CYCLE_CHECK_SUBMIT", body, "soak_check_00000012")
        self.assertEqual({"phase": "QUEUED"}, accepted)
        self.assertEqual([("b", "api/tasks/orders/actions", True, body, "soak_check_00000012")] * 2, requests)
        self.assertEqual(0.4, self.clock.now)
        self.assertEqual("HTTP_RESPONSE_TIMEOUT", self.records[0]["code"])
        self.assertEqual("soak_check_00000012", self.records[0]["requestId"])
        self.assertEqual(1, len(self.records))

    def test_docker_transport_cannot_use_the_rest_of_default_timeout(self):
        calls = []
        docker_timeout = self.namespace["DockerCommandTimeout"]

        def api(*args, **limits):
            calls.append(limits)
            self.clock.sleep(limits["transport_timeout"])
            raise docker_timeout("Docker did not return before the fixture deadline")

        self.namespace["api"] = api
        with self.assertRaisesRegex(RuntimeError, "CONTROL_REQUEST_DEADLINE_EXCEEDED"):
            self.control("b", "api/tasks/orders", "revision", self.records.append, 3, "PRE_CYCLE_TASK_REVISION")
        self.assertEqual([{"timeout": 10, "transport_timeout": 30, "accept_error": True}], calls)
        self.assertEqual("DOCKER_COMMAND_TIMEOUT", self.records[-1]["lastTransportCode"])
        self.assertEqual(1, self.records[-1]["attempts"])

    def test_a_response_returned_at_the_deadline_is_not_success(self):
        def api(*args, **limits):
            self.clock.sleep(limits["transport_timeout"])
            return '{"revision":"too-late"}'

        self.namespace["api"] = api
        with self.assertRaisesRegex(RuntimeError, "CONTROL_REQUEST_DEADLINE_EXCEEDED"):
            self.control("b", "api/tasks/orders", "revision", self.records.append, 3, "PRE_CYCLE_TASK_REVISION")
        self.assertEqual("failure", self.records[-1]["kind"])

    def test_rejects_nontransient_reply_and_invalid_body_without_retry(self):
        examples = [('{"code":"REVISION_CHANGED"}', "REVISION_CHANGED"),
                    ('{"code":"password=raw-credential"}', "CONTROL_RESPONSE_INVALID"),
                    ("not JSON", "CONTROL_RESPONSE_INVALID")]
        for body, expected in examples:
            with self.subTest(expected=expected, body=body):
                self.records.clear()
                self.namespace["api"] = lambda *args, **limits: body
                with self.assertRaisesRegex(RuntimeError, expected):
                    self.control("b", "api/tasks/orders", "revision", self.records.append, 3, "PRE_CYCLE_TASK_REVISION")
                self.assertEqual(1, len(self.records))
                self.assertEqual(1, self.records[0]["attempts"])
                self.assertNotIn("raw-credential", repr(self.records))

    def test_api_only_changes_docker_timeout_when_a_caller_supplies_it(self):
        calls = []
        self.namespace.update(token="synthetic", ports={"b": 19302}, names={"runtime": "synthetic"},
                              docker=lambda *command, **options: calls.append((command, options)))
        self.namespace["api"]("b", "readyz")
        self.namespace["api"]("b", "readyz", timeout=0.17, transport_timeout=0.17)
        self.assertEqual({}, calls[0][1])
        self.assertEqual({"timeout": 0.17}, calls[1][1])
        self.assertEqual(("25", "http://127.0.0.1:19302/readyz"), calls[0][0][-2:])
        self.assertEqual(("0.17", "http://127.0.0.1:19302/readyz"), calls[1][0][-2:])


if __name__ == "__main__":
    unittest.main()
