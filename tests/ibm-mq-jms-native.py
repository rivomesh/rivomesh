#!/usr/bin/env python3
"""Verify the IBM MQ native JMS queue contract against the official development image."""

import argparse
import os
from pathlib import Path
import secrets
import subprocess
import tempfile

from broker_source_fixture import await_value


from ibm_mq_fixture import TLS_SETUP


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--sdk-classpath", required=True, help="IBM MQ allclient, JMS 2.0 and required SDK dependencies")
    parser.add_argument("--jdk", type=Path, required=True)
    parser.add_argument("--workspace-jar", type=Path, help="Also verify workspace MQINQ before and after consumption")
    parser.add_argument("--image", default="icr.io/ibm-messaging/mq:9.4.5.1-r1")
    parser.add_argument("--platform", default="linux/amd64")
    parser.add_argument("--accept-ibm-developer-license", action="store_true", required=True)
    args = parser.parse_args()
    root = Path(__file__).resolve().parent / "jms"
    broker = "rivomesh-mq-jms-" + secrets.token_hex(5)
    volume = broker + "-data"
    password = secrets.token_hex(24)
    environment = os.environ | {"MQ_APP_PASSWORD": password, "MQ_ADMIN_PASSWORD": secrets.token_hex(24)}

    def docker(*command, **kwargs):
        return subprocess.run(["docker", *command], env=environment, capture_output=True, text=True,
                              timeout=75, **kwargs)

    def ready():
        return "STATUS(RUNNING)" in docker("exec", "-i", broker, "runmqsc", "RIVOMESH",
            input="DISPLAY LSSTATUS(*) STATUS\n", check=True).stdout

    with tempfile.TemporaryDirectory(prefix="rvm-ibm-jms-") as directory:
        home = Path(directory)
        subprocess.run([args.jdk / "bin/javac", "-cp", args.sdk_classpath, "-d", home,
                        root / "VendorQueueAcceptance.java", root / "IbmMqVendorConnectionFactory.java"],
                       check=True, timeout=30)
        client = environment | {
            "RIVOMESH_JMS_FACTORY": "IbmMqVendorConnectionFactory",
            "RIVOMESH_JMS_IBM_CHANNEL": "DEV.APP.SVRCONN",
            "RIVOMESH_JMS_IBM_QUEUE_MANAGER": "RIVOMESH",
            "RIVOMESH_JMS_TEST_QUEUE": "DEV.QUEUE.1",
            "RIVOMESH_JMS_TEST_EVENT": secrets.token_hex(20),
            "RIVOMESH_JMS_SOURCE_USER": "app",
            "RIVOMESH_JMS_SOURCE_PASSWORD": password,
            "RIVOMESH_JMS_SINK_USER": "app",
            "RIVOMESH_JMS_SINK_PASSWORD": password,
            "RIVOMESH_JMS_TEST_BAD_PASSWORD": secrets.token_hex(18),
        }

        def check_depth(expected):
            if args.workspace_jar:
                import sys
                sys.path.insert(0, str(root.parent / "fixtures" / "workspace"))
                from ibm_depth import verify
                port = docker("port", broker, "1414/tcp", check=True).stdout.strip().rsplit(":", 1)[-1]
                verify(args.workspace_jar, args.sdk_classpath, port, password, expected)

        def probe(*command, tls=False, peer="CN=rivomesh-mq-fixture"):
            port = docker("port", broker, "1414/tcp", check=True).stdout.strip().rsplit(":", 1)[-1]
            trust = home / "ca.p12"
            scheme = "tcps" if tls else "tcp"
            settings = client | {"RIVOMESH_JMS_ENDPOINT": f"{scheme}://127.0.0.1:{port}"}
            jvm_options = []
            if tls:
                settings |= {"RIVOMESH_JMS_IBM_PEER_NAME": peer,
                             "RIVOMESH_JMS_IBM_CIPHER_SUITE": "TLS_AES_128_GCM_SHA256"}
                jvm_options = [f"-Djavax.net.ssl.trustStore={trust}", "-Djavax.net.ssl.trustStorePassword=changeit"]
            return subprocess.run([args.jdk / "bin/java", *jvm_options, "-cp",
                                   f"{home}{os.pathsep}{args.sdk_classpath}", "VendorQueueAcceptance", *command],
                                  env=settings, capture_output=True, text=True, timeout=30)

        def successful(*command, **options):
            result = probe(*command, **options)
            assert result.returncode == 0, (result.stdout, result.stderr)
            return result.stdout

        try:
            docker("volume", "create", volume, check=True)
            docker("run", "-d", "--pull", "never", "--name", broker, "--hostname", "rivomesh-ibm-mq",
                   "--platform", args.platform, "--memory", "1g", "-p", "127.0.0.1::1414",
                   "-e", "LICENSE=accept", "-e", "MQ_QMGR_NAME=RIVOMESH", "-e", "MQ_APP_PASSWORD",
                   "-e", "MQ_ADMIN_PASSWORD", "-v", f"{volume}:/mnt/mqm", args.image, check=True)
            await_value(ready, bool, "IBM MQ listener", 300)
            committed = successful("publish").splitlines()
            native_id = next(line.split(maxsplit=1)[1] for line in committed if line.startswith("VENDOR_JMS_COMMITTED_ID "))
            check_depth(1)
            docker("restart", broker, check=True)
            await_value(ready, bool, "restarted IBM MQ listener", 300)
            check_depth(1)
            print(successful("consume", native_id), end="", flush=True)
            check_depth(0)
            print("IBM_MQ_SAME_MANAGER_VOLUME_RESTART_OK", flush=True)

            configured = docker("exec", "-i", broker, "sh", input=TLS_SETUP, check=True)
            assert "All valid MQSC commands were processed." in configured.stdout
            pem = home / "broker.pem"
            docker("cp", f"{broker}:/mnt/mqm/rivomesh-tls/broker.pem", str(pem), check=True)
            subprocess.run([args.jdk / "bin/keytool", "-importcert", "-noprompt", "-storetype", "PKCS12",
                            "-storepass", "changeit", "-keystore", home / "ca.p12", "-alias", "broker", "-file", pem],
                           check=True, timeout=20)
            print(successful(tls=True), end="", flush=True)
            wrong_peer = probe(tls=True, peer="CN=wrong-ibm-mq")
            assert wrong_peer.returncode != 0 and "JMSWMQ0018" in wrong_peer.stderr
            print("IBM_MQ_TLS_WRONG_PEER_REJECTED", flush=True)
        finally:
            docker("rm", "-f", broker)
            docker("volume", "rm", volume)


if __name__ == "__main__":
    main()
