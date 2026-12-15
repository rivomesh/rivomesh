#!/usr/bin/env python3
"""Exercise a precreated ActiveMQ Classic Virtual Topic and native transaction rollback."""
import argparse
import base64
import hashlib
import os
from pathlib import Path
import secrets
import subprocess
import tempfile
from urllib.request import ProxyHandler, Request, build_opener

from broker_source_fixture import await_value, reserve_port
from classic_fixture import IMAGE, MEMORY, configuration


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--artifact", type=Path, required=True)
    parser.add_argument("--java", default="java")
    args = parser.parse_args()
    fixture = "rivomesh-virtual-topic-" + secrets.token_hex(6)
    publisher, reader, denied = (secrets.token_urlsafe(24) for _ in range(3))
    env = os.environ | {"RIVO_CLASSIC_TEST_PUBLISHER": publisher, "RIVO_CLASSIC_TEST_READER": reader,
                        "RIVO_CLASSIC_TEST_DENIED": denied}
    artifact = args.artifact.resolve(strict=True)
    with artifact.open("rb") as candidate:
        print("Artifact SHA-256:", hashlib.file_digest(candidate, "sha256").hexdigest(), flush=True)
    print("Broker image:", IMAGE, flush=True)

    def docker(*argv):
        return subprocess.run(["docker", *argv], check=True, text=True, capture_output=True,
                              timeout=45).stdout.strip()

    with tempfile.TemporaryDirectory(prefix=fixture) as directory:
        home = Path(directory)
        management_port = reserve_port()
        admin = f"http://127.0.0.1:{management_port}"
        mounts = configuration(home, admin, publisher, reader)
        broker = home / "activemq.xml"
        original = broker.read_text()
        config = original.replace("<plugins>", """<destinations>
      <topic physicalName="VirtualTopic.sales"/>
      <queue physicalName="Consumer.A.VirtualTopic.sales"/>
      <queue physicalName="Consumer.B.VirtualTopic.sales"/>
    </destinations>
    <destinationInterceptors><virtualDestinationInterceptor><virtualDestinations>
      <virtualTopic name="VirtualTopic.>" prefix="Consumer.*." transactedSend="true"/>
    </virtualDestinations></virtualDestinationInterceptor></destinationInterceptors>
    <plugins>""")
        config = config.replace("</users>", f'<authenticationUser username="no_receipt" password="{denied}" groups="limited"/></users>')
        config = config.replace('        <authorizationEntry topic="ActiveMQ.Advisory.>"', '''        <authorizationEntry topic="VirtualTopic.>" read="readers" write="publishers,limited" admin="administrators"/>
        <authorizationEntry queue="Consumer.*.VirtualTopic.>" read="readers" write="publishers,limited" admin="administrators"/>
        <authorizationEntry queue="rivomesh.*.virtual.receipts" read="publishers,limited" write="publishers" admin="administrators"/>
        <authorizationEntry topic="ActiveMQ.Advisory.>"''')
        broker.write_text(config)
        realm = home / "jetty-realm.properties"
        realm.write_text(realm.read_text() + f"\nno_receipt: {denied}, admin\n")
        try:
            docker("run", "--detach", "--pull=never", "--name", fixture, "-e", "ACTIVEMQ_OPTS_MEMORY=" + MEMORY,
                   "-p", "127.0.0.1::61616", "-p", f"127.0.0.1:{management_port}:8161",
                   *(value for mount in mounts for value in ("-v", mount)), IMAGE)
            endpoint = docker("port", fixture, "61616")
            opener = build_opener(ProxyHandler({}))
            authorization = base64.b64encode(f"admin:{publisher}".encode()).decode()

            def management_ready():
                request = Request(admin + "/api/jolokia/version",
                                  headers={"Authorization": "Basic " + authorization, "Referer": admin + "/"})
                with opener.open(request, timeout=2) as response:
                    return response.status == 200

            await_value(management_ready, bool, "Classic Jolokia available", timeout=55)
            source = Path(__file__).with_name("classic") / "ClassicVirtualTopicAcceptance.java"
            subprocess.run([args.java, "-cp", str(artifact), str(source), endpoint, admin],
                           env=env, check=True, timeout=120)
        finally:
            subprocess.run(["docker", "rm", "-f", "-v", fixture], text=True, stdout=subprocess.DEVNULL,
                           stderr=subprocess.DEVNULL, timeout=45)


if __name__ == "__main__":
    main()
