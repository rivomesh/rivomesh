#!/usr/bin/env python3
"""Test Object Lock with a fresh loopback MinIO server and AWS CLI v2."""
import argparse
import base64
from datetime import datetime, timedelta, timezone
import importlib.util
import json
import os
from pathlib import Path
import socket
import ssl
import subprocess
import sys
import tempfile
import time
from urllib.error import URLError
from urllib.request import HTTPSHandler, ProxyHandler, build_opener


spec = importlib.util.spec_from_file_location("audit_retention_test", Path(__file__).with_name("audit-retain-s3-test.py"))
fixtures = importlib.util.module_from_spec(spec)
spec.loader.exec_module(fixtures)


def free_port():
    with socket.socket() as listener:
        listener.bind(("127.0.0.1", 0))
        return listener.getsockname()[1]


def fixture(workspace, minio, cli):
    port = free_port()
    console_port = free_port()
    while console_port == port:
        console_port = free_port()
    endpoint = f"https://127.0.0.1:{port}"
    certs = workspace / "tls"
    certs.mkdir(mode=0o700)
    certificate = certs / "public.crt"
    subprocess.run(["openssl", "req", "-new", "-x509", "-nodes", "-newkey", "rsa:2048", "-days", "1",
                    "-subj", "/CN=127.0.0.1", "-addext", "subjectAltName=IP:127.0.0.1",
                    "-keyout", str(certs / "private.key"), "-out", str(certificate)],
                   check=True, capture_output=True, timeout=15)
    access, secret = "rivomesh-fixture", "rivomesh-fixture-secret"
    minio_env = {"PATH": os.environ["PATH"], "MINIO_ROOT_USER": access, "MINIO_ROOT_PASSWORD": secret,
                 "MINIO_BROWSER": "off", "MINIO_UPDATE": "off"}
    aws_config = workspace / "aws-config"
    aws_config.write_text("[default]\nregion = us-east-1\ns3 =\n    addressing_style = path\n", encoding="utf-8")
    aws_env = {"PATH": str(workspace) + os.pathsep + os.environ["PATH"], "AWS_ACCESS_KEY_ID": access,
               "AWS_SECRET_ACCESS_KEY": secret, "AWS_REGION": "us-east-1", "AWS_MAX_ATTEMPTS": "1",
               "AWS_EC2_METADATA_DISABLED": "true", "AWS_CONFIG_FILE": str(aws_config),
               "AWS_SHARED_CREDENTIALS_FILE": str(workspace / "empty-credentials"),
               "AWS_CA_BUNDLE": str(certificate),
               "AWS_ENDPOINT_URL": f"http://127.0.0.1:{console_port}",
               "AWS_IGNORE_CONFIGURED_ENDPOINT_URLS": "true"}
    (workspace / "aws").symlink_to(cli)

    def aws(action, *options, expected_error=None):
        response = subprocess.run([str(cli), "s3api", action, "--endpoint-url", endpoint, "--no-cli-pager",
                                   "--output", "json", *options],
                                  env=aws_env, capture_output=True, text=True, timeout=15)
        if expected_error:
            assert response.returncode and expected_error in response.stderr, (action, response.stderr)
            return None
        assert response.returncode == 0, (action, response.stderr)
        return json.loads(response.stdout) if response.stdout else {}

    with (workspace / "server.log").open("w", encoding="utf-8") as log:
        server = subprocess.Popen([str(minio), "server", "--certs-dir", str(certs), "--address", f"127.0.0.1:{port}",
                                   "--console-address", f"127.0.0.1:{console_port}", str(workspace / "data")],
                                  cwd=workspace, env=minio_env, stdin=subprocess.DEVNULL, stdout=log, stderr=log)
        try:
            web = build_opener(ProxyHandler({}), HTTPSHandler(context=ssl.create_default_context(cafile=str(certificate))))
            timeout = time.monotonic() + 20
            while True:
                try:
                    with web.open(endpoint + "/minio/health/ready", timeout=1):
                        break
                except URLError:
                    assert server.poll() is None and time.monotonic() < timeout, (workspace / "server.log").read_text()
                    time.sleep(0.2)

            bucket = "rivomesh-object-lock-fixture"
            aws("create-bucket", "--bucket", bucket, "--object-lock-enabled-for-bucket")
            export, checkpoint, signature, private, public = (workspace / name for name in
                ("audit.jsonl", "head.json", "head.sig", "signer.pem", "trusted.pem"))
            fixtures.export_window(export, 2)
            fixtures.retention.audit.verify_export(export, anchor_out=checkpoint)
            for command in (("genpkey", "-algorithm", "EC", "-pkeyopt", "ec_paramgen_curve:P-256", "-out", str(private)),
                            ("pkey", "-in", str(private), "-pubout", "-out", str(public)),
                            ("dgst", "-sha256", "-sign", str(private), "-out", str(signature), str(checkpoint))):
                subprocess.run(["openssl", *command], check=True, capture_output=True, timeout=10)
            deadline = (datetime.now(timezone.utc) + timedelta(days=2)).strftime("%Y-%m-%dT%H:%M:%SZ")
            command = [sys.executable, "-B", str(fixtures.RETENTION), "--export", str(export), "--checkpoint", str(checkpoint),
                       "--signature", str(signature), "--public-key", str(public), "--store-id", "scope-1",
                       "--endpoint-url", endpoint, "--bucket", bucket, "--region", "us-east-1",
                       "--prefix", "rivomesh/audit", "--retain-until", deadline]
            untrusted_env = dict(aws_env)
            del untrusted_env["AWS_CA_BUNDLE"]
            untrusted = subprocess.run(command, env=untrusted_env, capture_output=True, text=True, timeout=30)
            assert untrusted.returncode and not untrusted.stdout and "AUDIT_RETENTION_VERSION_UNCONFIRMED" in untrusted.stderr
            print("UNTRUSTED_STORAGE_CERTIFICATE_REFUSED_WITHOUT_RECEIPT", flush=True)
            published = subprocess.run(command, env=aws_env, capture_output=True, text=True, timeout=30)
            assert published.returncode == 0, published.stderr
            receipt = json.loads(published.stdout)
            assert receipt["status"] == "AUDIT_CHECKPOINT_RETAINED"
            print("EXACT_VERSION_COMPLIANCE_AND_SHA256_VERIFIED", flush=True)

            retry = subprocess.run(command, env=aws_env, capture_output=True, text=True, timeout=30)
            assert retry.returncode == 0 and retry.stdout == published.stdout, retry.stderr
            print("IDENTICAL_RETRY_RETURNS_SAME_VERSION", flush=True)
            target = ("--bucket", bucket, "--key", receipt["key"])
            versioned = (*target, "--version-id", receipt["versionId"])
            alternative = workspace / "alternative.json"
            alternative.write_text("{}", encoding="utf-8")
            aws("put-object", *target, "--body", str(alternative), "--if-none-match", "*", expected_error="PreconditionFailed")
            print("CONDITIONAL_REPLACEMENT_REFUSED", flush=True)
            aws("delete-object", *versioned, expected_error="WORM protected")
            print("COMPLIANCE_VERSION_DELETE_REFUSED_FOR_STORAGE_ADMIN", flush=True)
            shorter = (datetime.now(timezone.utc) + timedelta(days=1)).strftime("%Y-%m-%dT%H:%M:%SZ")
            aws("put-object-retention", *versioned, "--retention", f"Mode=COMPLIANCE,RetainUntilDate={shorter}",
                expected_error="WORM protected")
            print("COMPLIANCE_DEADLINE_SHORTENING_REFUSED", flush=True)

            control = ("--bucket", bucket, "--key", "unlocked-control")
            unlocked = aws("put-object", *control, "--body", str(alternative))
            aws("delete-object", *control, "--version-id", unlocked["VersionId"])
            aws("head-object", *control, "--version-id", unlocked["VersionId"], expected_error="404")
            print("UNLOCKED_CONTROL_VERSION_DELETE_SUCCEEDED", flush=True)

            downloaded = workspace / "retained.json"
            aws("get-object", *versioned, str(downloaded))
            envelope = json.loads(downloaded.read_bytes())
            assert base64.b64decode(envelope["checkpoint"], validate=True) == checkpoint.read_bytes()
            assert base64.b64decode(envelope["signature"], validate=True) == signature.read_bytes()
            print("VERSION_READBACK_HAS_EXACT_SIGNED_ARTIFACTS", flush=True)

            event_command = [*command, "--retain-events"]
            first = subprocess.run(event_command, env=aws_env, capture_output=True, text=True, timeout=30)
            assert first.returncode == 0, first.stderr
            event = json.loads(first.stdout)
            assert event["status"] == "AUDIT_EVENT_ARCHIVE_RETAINED" and event["eventCount"] == 2
            retry = subprocess.run(event_command, env=aws_env, capture_output=True, text=True, timeout=30)
            assert retry.returncode == 0 and retry.stdout == first.stdout, retry.stderr
            print("FULL_EVENT_ARCHIVE_RETRY_PRESERVES_VERSION", flush=True)

            event_version = ("--bucket", bucket, "--key", event["key"], "--version-id", event["versionId"])
            aws("delete-object", *event_version, expected_error="WORM protected")
            event_path = workspace / "retained-events.jsonl"
            aws("get-object", *event_version, "--checksum-mode", "ENABLED", str(event_path))
            assert event_path.read_bytes().split(b"\n", 1)[1] == export.read_bytes()
            verify = [sys.executable, "-B", str(fixtures.RETENTION), "--verify-event-archive", str(event_path),
                      "--public-key", str(public), "--store-id", "scope-1"]
            verified = subprocess.run(verify, env=aws_env, capture_output=True, text=True, timeout=30)
            assert verified.returncode == 0, verified.stderr
            assert json.loads(verified.stdout)["checksumSHA256"] == event["checksumSHA256"]
            print("COMPLIANCE_EVENT_VERSION_RETURNS_EXACT_EVENTS_AND_VERIFIES_OFFLINE", flush=True)

            previous, previous_signature = workspace / "previous.json", workspace / "previous.sig"
            checkpoint.rename(previous)
            signature.rename(previous_signature)
            fixtures.export_window(export, 5, after=2)
            fixtures.retention.audit.verify_export(export, anchor_out=checkpoint)
            subprocess.run(["openssl", "dgst", "-sha256", "-sign", str(private), "-out", str(signature),
                            str(checkpoint)], check=True, capture_output=True, timeout=10)
            continuity = ["--previous-checkpoint", str(previous), "--previous-signature", str(previous_signature)]
            later = subprocess.run([*event_command, *continuity], env=aws_env, capture_output=True, text=True, timeout=30)
            assert later.returncode == 0, later.stderr
            later_receipt = json.loads(later.stdout)
            assert later_receipt["fromExclusive"] == 2 and later_receipt["eventCount"] == 3 and later_receipt["sequence"] == 5
            next_path = workspace / "next-events.jsonl"
            aws("get-object", "--bucket", bucket, "--key", later_receipt["key"],
                "--version-id", later_receipt["versionId"], "--checksum-mode", "ENABLED", str(next_path))
            assert next_path.read_bytes().split(b"\n", 1)[1] == export.read_bytes()
            verify[verify.index(str(event_path))] = str(next_path)
            no_previous = subprocess.run(verify, env=aws_env, capture_output=True, text=True, timeout=30)
            assert no_previous.returncode and "AUDIT_RETENTION_PREVIOUS_CHECKPOINT_REQUIRED" in no_previous.stderr
            checked = subprocess.run([*verify, *continuity], env=aws_env, capture_output=True, text=True, timeout=30)
            assert checked.returncode == 0 and json.loads(checked.stdout)["checksumSHA256"] == later_receipt["checksumSHA256"]
            print("LATER_LOCKED_WINDOW_REQUIRES_THE_PREVIOUS_SIGNED_CUT", flush=True)

            next_path.write_bytes(next_path.read_bytes().replace(b"event-data-only", b"event-altered"))
            altered = subprocess.run([*verify, *continuity], env=aws_env, capture_output=True, text=True, timeout=30)
            assert altered.returncode and "AUDIT_RETENTION_INPUT_UNREADABLE_OR_INVALID" in altered.stderr
            print("ALTERED_VERSION_COPY_FAILS_EVENT_CHAIN_VERIFICATION", flush=True)
        finally:
            server.terminate()
            try:
                server.wait(timeout=5)
            except subprocess.TimeoutExpired:
                server.kill()
                server.wait(timeout=5)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--minio", type=Path, required=True)
    parser.add_argument("--aws", type=Path, required=True)
    arguments = parser.parse_args()
    with tempfile.TemporaryDirectory(prefix="rivomesh-s3-object-lock-") as directory:
        fixture(Path(directory), arguments.minio.resolve(strict=True), arguments.aws.resolve(strict=True))
