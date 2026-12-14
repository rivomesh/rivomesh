"""Generate a private CA and separate peer identities for isolated Ratis tests."""
import subprocess


def certificates(root, nodes, hosts=None):
    def openssl(*options):
        subprocess.run(("openssl", *options), check=True, capture_output=True, timeout=30)

    ca = root / "ca.pem"
    signer = root / "ca.key"
    openssl("req", "-x509", "-newkey", "rsa:2048", "-nodes", "-sha256", "-days", "2",
        "-subj", "/CN=RivoMesh local network fixture", "-keyout", str(signer), "-out", str(ca))
    for node in nodes:
        home = root / node
        home.mkdir(mode=0o755)
        (home / "ca.pem").write_bytes(ca.read_bytes())
        key = home / "peer.key"
        csr = root / (node + ".csr")
        ext = root / (node + ".ext")
        ext.write_text(f"subjectAltName=DNS:{node if hosts is None else hosts[node]}\nextendedKeyUsage=serverAuth,clientAuth\n")
        openssl("req", "-new", "-newkey", "rsa:2048", "-nodes", "-sha256", "-subj", "/CN=" + node,
            "-keyout", str(key), "-out", str(csr))
        openssl("x509", "-req", "-CA", str(ca), "-CAkey", str(signer), "-CAcreateserial",
            "-days", "2", "-sha256", "-in", str(csr), "-extfile", str(ext), "-out", str(home / "peer.pem"))
        # The real image runs under a nonroot UID. The test key stays private on the host.
        key.chmod(0o644)
