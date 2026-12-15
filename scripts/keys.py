"""Create one identity per process. Only public certificates are shared."""

import argparse
from pathlib import Path
import subprocess


def replica_ids(config):
    ids = []
    for line in config.read_text().splitlines():
        fields = line.partition("#")[0].split()
        if fields and fields[0] == "replica":
            ids.append(int(fields[1]))
    if len(ids) < 4 or len(ids) > 256 or ids != list(range(1, len(ids) + 1)):
        raise ValueError("Expected 4..256 consecutive replica IDs starting at 1")
    return ids


def extra_clients(config):
    return sum(line.partition("#")[0].split()[:1] == ["extra_client"]
               for line in config.read_text().splitlines())


def generate(ids, root, pbft=True, extra=0):
    roles = [0, *ids, *range(len(ids) + 1, len(ids) + extra + 1)]
    if root.exists():
        raise FileExistsError(f"{root} already exists. Use a new directory or reuse your keys.")
    root.mkdir(mode=0o700, parents=True)
    bundle = bytearray()
    signers = bytearray()
    for node in roles:
        folder = root / str(node)
        folder.mkdir(mode=0o700)
        name = f"node-{node}"
        subprocess.run([
            "openssl", "req", "-new", "-newkey", "ec", "-pkeyopt",
            "ec_paramgen_curve:prime256v1", "-x509", "-sha256", "-nodes",
            "-days", "365", "-subj", f"/CN={name}",
            "-addext", f"subjectAltName=DNS:{name}",
            "-addext", "basicConstraints=critical,CA:FALSE",
            "-keyout", folder / "key.pem", "-out", folder / "cert.pem",
        ], check=True, capture_output=True)
        (folder / "key.pem").chmod(0o600)
        bundle.extend((folder / "cert.pem").read_bytes())
        if pbft and node in ids:
            # Separate PBFT voting keys from the certificates used for TLS.
            key = folder / "pbft-key.pem"
            subprocess.run(["openssl", "genpkey", "-algorithm", "ED25519", "-out", key],
                           check=True, capture_output=True)
            key.chmod(0o600)
            signers.extend(subprocess.check_output(["openssl", "pkey", "-in", key, "-pubout"]))
    for node in roles:
        folder = root / str(node)
        (folder / "trust.pem").write_bytes(bundle)
        if pbft and node in ids:
            (folder / "pbft-public.pem").write_bytes(signers)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("config", type=Path)
    parser.add_argument("root", nargs="?", type=Path, default=Path("keys"))
    args = parser.parse_args()
    generate(replica_ids(args.config), args.root, extra=extra_clients(args.config))
    print(f"Generated identities in {args.root}. Copy only each machine's own directory.")
