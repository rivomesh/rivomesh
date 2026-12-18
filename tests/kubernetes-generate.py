"""Offline installation checks. Pass --nginx to run a disposable local reverse proxy."""
import argparse
import base64
import hashlib
import json
from pathlib import Path
import re
import subprocess
import sys
import tempfile

ROOT = Path(__file__).resolve().parents[1]
SCRIPT = ROOT / "deploy/kubernetes/generate.py"


def generate(out, *flags, reject=False):
    proc = subprocess.run([sys.executable, SCRIPT, "--ns", "demo-ns", "--image",
                           "ghcr.io/rivomesh/rivomesh:fixture", "--out", out, *flags], capture_output=True)
    assert (proc.returncode != 0) == reject, proc.stderr.decode()
    if not reject:
        yaml = out/"rivomesh.yaml"
        assert not yaml.stat().st_mode & 0o077
        text = yaml.read_text()
        assert text.count('namespace: "demo-ns"') == len(text.split("\n---\n"))
        return text


def proxy(folder):
    # Use the generated location unmodified, with a local echo server for the Kubernetes Service.
    conf = folder/"test.conf"
    conf.write_text("""server {
    listen 8181;
    location / { return 200 "$request_uri"; }
}
server {
    listen 8888;
""" + (folder/"nginx-location.conf").read_text() + "}\n")
    subprocess.run(["docker","run","--rm","--network","none","--pull=never",
                    "--add-host","rivomesh-raft.demo-ns.svc.cluster.local:127.0.0.1",
                    "-v",str(conf)+":/etc/nginx/conf.d/default.conf:ro",
                    "nginx:1.28-alpine","sh","-ec", """
        nginx -t
        nginx
        for suffix in / /app.js '/api/session?probe=true' '/auth/oidc/callback?code=mock&state=abc' /api/tenants/default/tasks; do
            test "$(wget -qO- "http://127.0.0.1:8888/tools/mesh$suffix")" = "$suffix"
        done
    """],check=True)


def main(root, nginx):
    single = root/"one"
    direct = ["--nodes","1","--public-url","http://10.0.0.5:30196",
              "--node-port","30196","--service-port","80"]
    generate(single,*direct,reject=True)
    document = generate(single,*direct,"--allow-http")
    assert "kind: Deployment" in document and "StatefulSet" not in document
    assert "nodePort: 30196" in document and "port: 80\n" in document and "containerPort: 8080" in document
    assert "secureCookie: false" in document and "allowInsecureHttp: true" in document
    assert (single/"admin-token.txt").read_text().strip() not in document
    assert not (single/"pki").exists()
    for bad in ["https://host/test/../admin","https://user@host/path","https://host/a?b","https://host:70000",
                "https://[::1]extra", "https://[fe80::1%25eth0]"]:
        generate(root/"bad","--public-url",bad,reject=True)
    for count in [3,5]:
        out = root/str(count)
        url = "https://mesh.example.org:9443/tools/mesh"
        domain = "cluster.local" if count==3 else "corp.local"
        flags = ["--nodes",str(count),"--public-url",url+"/","--cluster-domain",domain,
                 "--listen-port","9090","--service-port","8181"]
        if count==5:
            flags.append("--no-pdb")
        doc=generate(out,*flags)
        assert f"replicas: {count}" in doc and 'kind: StatefulSet' in doc
        assert ("kind: PodDisruptionBudget" in doc)==(count==3)
        assert "port: 9090" in doc and "containerPort: 9090" in doc and "targetPort: http" in doc
        assert f'publicOrigin: "{url}"' in doc and "bootstrapTenant: true" in doc
        assert url+"/auth/oidc/callback" in (out/"urls.txt").read_text()
        assert "ca.key" not in doc and "PRIVATE KEY" not in doc
        code=(out/"setup-code.txt").read_text().strip()
        assert len(code)==43 and code not in doc and hashlib.sha256(code.encode()).hexdigest() in doc
        key=json.loads(re.search(r'^  command-key: (.+)$',doc,re.M)[1])
        assert len(base64.b64decode(base64.b64decode(key)))==32
        for i in range(count):
            pod=f"rivomesh-raft-{i}"
            host=f"{pod}.rivomesh-raft-peers.demo-ns.svc.{domain}"
            cert=out/"pki"/(pod+".pem")
            assert host+":19111" in doc
            subprocess.run(["openssl","verify","-verify_hostname",host,"-CAfile",out/"pki/ca.pem",cert],
                           check=True,stdout=subprocess.DEVNULL)
            digest=hashlib.sha256(subprocess.check_output(["openssl","x509","-in",cert,"-outform","DER"])).hexdigest()
            assert digest in doc
            assert base64.b64encode((out/"pki"/(pod+".key")).read_bytes()).decode() in doc
        generate(out,*flags,reject=True)
        assert (out/"rivomesh.yaml").read_text()==doc
    if nginx:
        proxy(root/"3")


if __name__ == "__main__":
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--nginx",action="store_true")
    with tempfile.TemporaryDirectory() as tmp:
        main(Path(tmp).resolve(),parser.parse_args().nginx)
    print("PASS standalone, 3/5-peer manifests, TLS and external URL")
