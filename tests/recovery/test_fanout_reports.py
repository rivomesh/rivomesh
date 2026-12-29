import json
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

import native_reports
import sqlserver_live
import stream_live
from release import sha


class FanoutReports(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name)
        self.jar = self.root / "artifact"
        self.jar.write_bytes(b"test")
        self.manifest = dict(
            status="PASS",
            release=2025,
            postgresFanout=True,
            fixtureRemoved=True,
            artifactSha256=sha(self.jar),
            driverSha256="b" * 64,
            image="mcr.microsoft.com/mssql/server:2025-latest",
            imageId="sha256:" + "1" * 64,
            executionMode="AMD64_EMULATION",
            scopedLogins=False,
            postgresVersion="17.12",
            version="17.0.5065.9",
            edition="Enterprise Developer Edition (64-bit)",
            checks=sqlserver_live.BOUNDARIES,
        )

    def export(self, **changes):
        report = self.root / "manifest.json"
        report.write_text(json.dumps(dict(self.manifest, **changes)))
        out = self.root / "live"
        with patch.object(sqlserver_live, "sha", return_value="b" * 64):
            native_reports.export(self.jar, out, report)
        return {row["routeId"] for row in json.loads((out / "index.json").read_text())}

    def test_both_roles(self):
        self.assertEqual(self.export(), {"DATABASE_CDC", "TARGET_APPLY"})

    def test_missing_source_boundaries_only_certifies_sink(self):
        self.assertEqual(self.export(checks=sqlserver_live.CHECKS), {"TARGET_APPLY"})

    def test_wrong_or_incomplete(self):
        for change in (
            dict(status="FAIL"),
            dict(artifactSha256="0" * 64),
            dict(driverSha256="c" * 64),
            dict(fixtureRemoved=False),
            dict(checks=sqlserver_live.BOUNDARIES[:-1]),
        ):
            with self.subTest(change=change), self.assertRaises(ValueError):
                self.export(**change)

    def test_mq_requires_both_replay_and_queue_replacement(self):
        image = "sha256:" + "1" * 64
        for name in stream_live.MQ_PROFILES:
            for omitted in range(len(stream_live.MQ_MARKERS)):
                markers = list(stream_live.MQ_MARKERS)
                del markers[omitted]
                with self.assertRaises(ValueError):
                    stream_live.evidence(name, image, "\n".join(markers))
            case = stream_live.evidence(name, image, "\n".join(stream_live.MQ_MARKERS))
            self.assertEqual(case["variant"], [name])

    def test_clickhouse_rejects_missing_replay_or_dirty_teardown(self):
        import analytical_sink
        import pg_live

        checks = [pg_live.CHECKS[0][0], *analytical_sink.PROFILES["CLICKHOUSE"][1]]
        run = dict(
            status="PASS",
            artifactSha256=sha(self.jar),
            redisClickHouse=True,
            sourceImage="postgres:17.12",
            sourceImageId="sha256:" + "a" * 64,
            sourceVersion="17.12",
            harnessSha256=sha(pg_live.HARNESS),
            failover=False,
            clickHouseVersion="25.8.33.6",
            cleanupExitCode=0,
            remaining=dict(containers=0, networks=0, volumes=0),
            checks=checks,
        )
        case = analytical_sink.evidence(sha(self.jar), run)
        self.assertEqual(case["variant"], ["CLICKHOUSE"])
        for change in (
            dict(checks=checks[:-1]),
            dict(remaining={"containers": 1}),
            dict(clickHouseVersion="25.3.14.14"),
            dict(harnessSha256="0" * 64),
        ):
            with self.subTest(change=change), self.assertRaises(ValueError):
                analytical_sink.evidence(sha(self.jar), dict(run, **change))

    def test_doris_rejects_missing_gap_and_wrong_role(self):
        import doris_live

        images = {key: "sha256:" + value * 64 for key, value in [("fe", "a"), ("be", "b")]}
        args = (images, doris_live.VERSION)
        for role in ("SOURCE", "SINK"):
            markers = doris_live.MARKERS[role]
            self.assertEqual(doris_live.evidence(role, *args, markers)["variant"], [role])
            with self.assertRaises(ValueError):
                doris_live.evidence(role, *args, markers[:-1])
            with self.assertRaises(ValueError):
                doris_live.evidence("SINK" if role == "SOURCE" else "SOURCE", *args, markers)

    def test_gbase8a_requires_role_specific_recovery_and_exact_engine(self):
        import gbase8a_live as gb

        image = "sha256:" + "1" * 64
        for role, checks in gb.MARKERS.items():
            case = gb.evidence(role, image, gb.VERSION, "d" * 64, checks)
            self.assertEqual(case["variant"], [role])
            for version, driver, evidence in (
                ("9.5", "d" * 64, checks),
                (gb.VERSION, "bundled", checks),
                (gb.VERSION, "d" * 64, checks[:-1]),
                (gb.VERSION, "d" * 64, gb.MARKERS["SINK" if role == "SOURCE" else "SOURCE"]),
            ):
                with self.assertRaises(ValueError):
                    gb.evidence(role, image, version, driver, evidence)

    def test_oracle_requires_archive_recovery_and_independent_target_receipts(self):
        import oracle_live as oracle

        digest = sha(self.jar)
        for role, checks in oracle.REQUIRED.items():
            run = dict(
                status="PASS",
                artifactSha256=digest,
                driverSha256="c" * 64,
                image=oracle.IMAGE,
                checks=checks,
                sourceVersion="23.26.4.0.0",
                pdb="FREEPDB1",
                cleanupExitCode=0,
                remainingContainers=0,
                archiveFileLoss=True,
            )
            if role == "SINK":
                run.update(
                    sourceVersion="8.4.13",
                    targetVersion="23.26.4.0.0",
                    fixtureRemoved=True,
                    snapshotIds=["1", "2"],
                )
            self.assertEqual(oracle.evidence(digest, role, run)["variant"], [role])
            for missing in checks:
                with self.assertRaises(ValueError):
                    oracle.evidence(digest, role, dict(run, checks=[c for c in checks if c != missing]))
            for invalid in (
                {"fixtureRemoved": False, "remainingContainers": 1},
                {"artifactSha256": "0" * 64},
                {"classOverlaySha256": {"file": "d" * 64}},
            ):
                with self.assertRaises(ValueError):
                    oracle.evidence(digest, role, run | invalid)

    def test_hive_and_starrocks_check_both_engine_and_recovery_direction(self):
        import analytical_live as analytical

        for product, version, driver in (
            ("HIVE", "4.0.1 r3af4517", "bundled"),
            ("STARROCKS", "3.5.8-abc", "a" * 64),
        ):
            image = "sha256:" + "2" * 64
            for role, checks in analytical.MARKERS.items():
                case = analytical.evidence(product, role, image, version, driver, checks)
                self.assertEqual(case["variant"], [product, role])
                for wrong in (checks[:-1], analytical.MARKERS["SINK" if role == "SOURCE" else "SOURCE"]):
                    with self.assertRaises(ValueError):
                        analytical.evidence(product, role, image, version, driver, wrong)
                with self.assertRaises(ValueError):
                    analytical.evidence(product, role, image, "3.5.80", driver, checks)
