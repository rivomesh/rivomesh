#!/usr/bin/env python3
"""Render a new RivoMesh installation offline. Never contacts Kubernetes."""
import argparse
import base64
import hashlib
import ipaddress
import json
import os
from pathlib import Path
import re
import secrets
import subprocess
import tempfile
from urllib.parse import urlsplit

CHART = Path(__file__).resolve().parents[1] / "helm/rivomesh"
LABEL = re.compile(r"[a-z0-9](?:[a-z0-9-]{0,61}[a-z0-9])?")


def dns(value):
    return len(value) <= 253 and all(LABEL.fullmatch(item) for item in value.split("."))


def address(value, allow_http):
    if not value.isascii() or len(value) > 1024 or re.search(r"[\s\x00-\x1f?#@]", value):
        raise ValueError("invalid public URL")
    u = urlsplit(value)
    if u.scheme not in ("http", "https") or not u.hostname or u.port == 0 or u.netloc.endswith(":"):
        raise ValueError("expected https://host[:port][/prefix] or an explicitly enabled HTTP URL")
    if u.scheme == "http" and not allow_http:
        raise ValueError("HTTP requires --allow-http and exposes browser credentials on the network")
    host = u.hostname
    if "%" in host or ("[" in u.netloc and not re.fullmatch(r"\[[0-9a-fA-F:.]+\](?::[0-9]+)?", u.netloc)):
        raise ValueError("invalid IPv6 authority")
    if ":" in host:
        host = "[" + str(ipaddress.IPv6Address(host)) + "]"
    elif re.fullmatch(r"[0-9.]+",host):
        host = str(ipaddress.IPv4Address(host))
    elif not dns(host):
        raise ValueError("invalid hostname")
    path = u.path.removesuffix("/")
    if not re.fullmatch(r"(?:/[A-Za-z0-9._~-]+)*", path) or any(x in (".", "..") for x in path.split("/")):
        raise ValueError("invalid path prefix")
    port = "" if u.port in (None, 443 if u.scheme == "https" else 80) else f":{u.port}"
    return f"{u.scheme}://{host}{port}{path}", path


def run(*args):
    result = subprocess.run(args, stdout=subprocess.PIPE, stderr=subprocess.PIPE)
    if result.returncode:
        raise ValueError(f"{args[0]} failed: {result.stderr.decode(errors='replace')[-700:]}")
    return result.stdout


def issue(directory, name, ns, domain, count):
    directory.mkdir()
    ca, key = directory / "ca.pem", directory / "ca.key"
    run("openssl", "req", "-x509", "-newkey", "rsa:3072", "-nodes", "-sha256", "-days", "3650",
        "-subj", f"/CN={name}-ca", "-addext", "basicConstraints=critical,CA:TRUE",
        "-addext", "keyUsage=critical,keyCertSign,cRLSign", "-keyout", key, "-out", ca)
    files, pins = {"ca.pem": ca.read_bytes()}, {}
    for index in range(count):
        pod = f"{name}-{index}"
        fqdn = f"{pod}.{name}-peers.{ns}.svc.{domain}"
        if not dns(fqdn):
            raise ValueError("peer DNS name too long")
        private, cert = directory / (pod+".key"), directory / (pod+".pem")
        csr, ext = directory / "peer.csr", directory / "peer.ext"
        ext.write_text("basicConstraints=critical,CA:FALSE\nkeyUsage=critical,digitalSignature,keyEncipherment\n"
                       f"extendedKeyUsage=serverAuth,clientAuth\nsubjectAltName=DNS:{fqdn}\n")
        run("openssl","req","-new","-newkey","rsa:2048","-nodes","-subj",f"/CN={pod}",
            "-keyout",private,"-out",csr)
        run("openssl","x509","-req","-in",csr,"-CA",ca,"-CAkey",key,"-set_serial",str(secrets.randbits(150)+1),
            "-days","825","-sha256","-extfile",ext,"-out",cert)
        run("openssl","verify","-purpose","sslserver","-verify_hostname",fqdn,"-CAfile",ca,cert)
        run("openssl","verify","-purpose","sslclient","-CAfile",ca,cert)
        pins[pod] = hashlib.sha256(run("openssl","x509","-in",cert,"-outform","DER")).hexdigest()
        files[private.name], files[cert.name] = private.read_bytes(), cert.read_bytes()
    csr.unlink()
    ext.unlink()
    return files, pins


def secret(ns, name, data):
    rows = "".join(f"  {key}: {json.dumps(base64.b64encode(value).decode())}\n" for key,value in data.items())
    return f"apiVersion: v1\nkind: Secret\nmetadata:\n  name: {name}\n  namespace: {json.dumps(ns)}\ntype: Opaque\ndata:\n{rows}"


def render(a, out):
    ns, count = a.namespace, a.nodes
    name = a.name or ("rivomesh" if count == 1 else "rivomesh-raft")
    if not LABEL.fullmatch(ns) or not LABEL.fullmatch(name) or not name[0].isalpha() or len(name)>53:
        raise ValueError("invalid namespace or release name")
    if not dns(a.cluster_domain) or (a.pull_secret and not dns(a.pull_secret)):
        raise ValueError("invalid cluster domain or image pull secret name")
    if not 1 <= count <= 200:
        raise ValueError("use 1 for standalone or 2–200 for Ratis (one shared TLS Secret)")
    if any(not 1 <= n <= 65535 for n in (a.listen_port,a.service_port,a.node_port) if n is not None):
        raise ValueError("port must be between 1 and 65535")
    if not re.fullmatch(r"[a-z0-9][a-z0-9._/-]*(?::[0-9]+/[a-z0-9._/-]+)?:[A-Za-z0-9_][A-Za-z0-9._-]{0,127}",a.image):
        raise ValueError("provide an image repository and explicit tag")
    if a.storage_class and not dns(a.storage_class):
        raise ValueError("invalid storage class")
    url, path = address(a.public_url,a.allow_http)
    secure = url.startswith("https:")
    repo,tag = a.image.rsplit(":",1)
    values = dict(image=dict(repository=repo,tag=tag),
                  service=dict(type="NodePort" if a.node_port else "ClusterIP",port=a.service_port,
                               targetPort=a.listen_port,nodePort=a.node_port),
                  sessions=dict(publicOrigin=url,secureCookie=secure,allowInsecureHttp=not secure),
                  persistence=dict(storageClass=a.storage_class))
    if a.pull_secret:
        values["imagePullSecrets"] = [dict(name=a.pull_secret)]
    if count == 1:
        token = secrets.token_urlsafe(32)
        values["auth"] = dict(existingSecret=name+"-auth")
        (out/"admin-token.txt").write_text(token+"\n")
        credentials = secret(ns,name+"-auth",dict(token=token.encode()))
    else:
        if a.listen_port == 19111:
            raise ValueError("listener collides with Raft port")
        code = secrets.token_urlsafe(32)
        tls,pins = issue(out/"pki",name,ns,a.cluster_domain,count)
        (out/"setup-code.txt").write_text(code+"\n")
        values["auth"] = dict(mode="MANAGED",legacyTokenEnabled=False)
        values["ratis"] = dict(enabled=True,replicas=count,clusterDomain=a.cluster_domain,managedAccess=True,
                               bootstrapTenant=True,bootstrapCodeSha256=hashlib.sha256(code.encode()).hexdigest(),
                               peerCertificateSha256=pins,existingTlsSecret=name+"-tls",existingCommandSecret=name+"-control")
        credentials = secret(ns,name+"-tls",tls)+"---\n"+secret(ns,name+"-control",
                        {"command-key":base64.b64encode(secrets.token_bytes(32))})
    config = out/"values.json"
    config.write_text(json.dumps(values,indent=2)+"\n")
    text = run("helm","template",name,CHART,"--namespace",ns,"-f",config).decode()
    docs = []
    for doc in re.split(r"(?m)^---\s*$",text):
        if not doc.strip() or (a.no_pdb and "\nkind: PodDisruptionBudget\n" in doc):
            continue
        doc,n = re.subn(r"(?m)^metadata:$",f"metadata:\n  namespace: {json.dumps(ns)}",doc,count=1)
        if n != 1:
            raise ValueError("unexpected Helm document")
        docs.append(doc.strip()+"\n")
    (out/"rivomesh.yaml").write_text(credentials+"---\n"+"---\n".join(docs))
    redirect = f"location = {path} {{ absolute_redirect off; return 308 {path}/$is_args$args; }}\n" if path else ""
    (out/"nginx-location.conf").write_text(redirect+f"""location ^~ {path}/ {{
    proxy_pass http://{name}.{ns}.svc.{a.cluster_domain}:{a.service_port}/;
    proxy_http_version 1.1;
    proxy_set_header Host $http_host;
    proxy_set_header X-Forwarded-Proto $scheme;
    proxy_set_header Connection "";
    proxy_buffering off;
    proxy_read_timeout 3600s;
    client_max_body_size 32m;
}}
""")
    (out/"urls.txt").write_text(f"{url}/\n{url}/api/session\n{url}/auth/oidc/callback\n{url}/auth/oidc/backchannel-logout\n")


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--namespace","--ns",required=True)
    p.add_argument("--nodes",type=int,default=3,help="1 standalone, 2+ Ratis")
    p.add_argument("--image",required=True)
    p.add_argument("--public-url",required=True)
    p.add_argument("--out",required=True,type=Path)
    p.add_argument("--name")
    p.add_argument("--cluster-domain",default="cluster.local")
    p.add_argument("--listen-port",type=int,default=8080)
    p.add_argument("--service-port",type=int,default=8080)
    p.add_argument("--node-port",type=int)
    p.add_argument("--pull-secret")
    p.add_argument("--storage-class",default="")
    p.add_argument("--no-pdb",action="store_true")
    p.add_argument("--allow-http",action="store_true")
    a=p.parse_args()
    os.umask(0o077)
    try:
        a.out.parent.mkdir(parents=True,exist_ok=True)
        if a.out.exists() or a.out.is_symlink():
            p.error("output exists, refusing to replace keys")
        with tempfile.TemporaryDirectory(dir=a.out.parent) as temp:
            bundle=Path(temp)/"bundle"
            bundle.mkdir()
            render(a,bundle)
            bundle.rename(a.out)
    except (ValueError,OSError) as exc:
        p.error(str(exc))
    print(a.out/"rivomesh.yaml")


if __name__ == "__main__":
    main()
