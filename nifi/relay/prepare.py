"""Provision a private G01 relay bundle and check it without contacting Jetstream."""

import argparse
import os
from pathlib import Path
from secrets import token_hex
import subprocess
import sys
import tempfile

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / "scripts"))
from demo_cache import CERT, command, keytool, private


HOST = "jetstream2.us-east.bsky.network"
CA = Path("/etc/ssl/certs/ca-certificates.crt")
PORT = 18444


def issue(folder):
    folder.mkdir(mode=0o700)
    password = token_hex(24)
    (folder / "store-password").write_text(password + "\n")
    for role, usage in (("relay", "serverAuth"), ("nifi", "clientAuth")):
        names = ("-addext", "subjectAltName=IP:127.0.0.1") if role == "relay" else ()
        command("openssl", "req", "-new", "-x509", "-newkey", "rsa:2048", "-nodes", "-days", "30",
                "-subj", f"/CN=BLR G01 {role}", "-addext", "basicConstraints=critical,CA:FALSE",
                "-addext", f"extendedKeyUsage={usage}", *names, "-out", folder / f"{role}.pem",
                "-keyout", folder / f"{role}.key")
    command("openssl", "pkcs12", "-export", "-name", "g01-nifi", "-in", folder / "nifi.pem",
            "-inkey", folder / "nifi.key", "-out", folder / "nifi.p12", "-passout", f"file:{folder / 'store-password'}")
    keytool("-importcert", folder / "relay-pin.p12", password, "-alias", "g01-relay",
            "-file", folder / "relay.pem", "-noprompt")
    bundle = folder / "relay-bundle.pem"
    bundle.write_bytes((folder / "relay.pem").read_bytes() + (folder / "relay.key").read_bytes())


def verified_settings(folder):
    private(folder, is_dir=True)
    password = private(folder / "store-password").read_text().strip()
    relay = private(folder / "relay.pem")
    client = private(folder / "nifi.pem")
    bundle = private(folder / "relay-bundle.pem")
    for cert, purpose in ((relay, "sslserver"), (client, "sslclient")):
        names = ("-verify_ip", "127.0.0.1") if cert == relay else ()
        command("openssl", "verify", "-check_ss_sig", "-purpose", purpose, *names, "-CAfile", cert, cert)
        command("openssl", "x509", "-in", cert, "-noout", "-checkend", "660")
    for file, cert, entry_type in (("relay-pin.p12", relay, "trustedCertEntry"),
                                    ("nifi.p12", client, "PrivateKeyEntry")):
        output = keytool("-list", private(folder / file), password, "-rfc")
        identities = CERT.findall(output)
        if len(identities) != 1 or identities != CERT.findall(cert.read_text()) or f"Entry type: {entry_type}" not in output:
            raise ValueError("A NiFi store does not contain exactly its expected G01 leaf and entry type.")
    if CERT.findall(bundle.read_text()) != CERT.findall(relay.read_text()):
        raise ValueError("HAProxy's relay bundle does not match the NiFi leaf pin.")
    if len(CERT.findall(client.read_text())) != 1 or "PRIVATE KEY" in client.read_text():
        raise ValueError("HAProxy's client trust file must hold only the NiFi public leaf.")
    if not CA.is_file() or not CA.stat().st_size:
        raise ValueError("The existing WSL public CA bundle is unavailable.")
    return {"RELAY_PORT": PORT, "RELAY_CERT": bundle, "NIFI_CLIENT_CERT": client,
            "UPSTREAM_CA": CA, "UPSTREAM_NAME": HOST}


def render(settings, address):
    config = Path(__file__).with_name("haproxy.cfg.in").read_text()
    for key, value in (settings | {"UPSTREAM_ADDRESS": address}).items():
        config = config.replace(f"@{key}@", str(value))
    return config


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("action", choices=("init", "check"))
    parser.add_argument("directory", type=Path)
    parser.add_argument("--haproxy", required=True, type=Path)
    args = parser.parse_args()
    os.umask(0o077)
    folder = args.directory
    home = Path.home().resolve()
    if (folder.resolve() != folder or not folder.is_relative_to(home) or folder == home
            or folder.is_relative_to(ROOT) or any(char.isspace() or char in '#"\\' for char in str(folder))):
        raise ValueError("Use a new canonical, unquoted private directory under the WSL home, outside the checkout.")
    if args.action == "init":
        issue(folder)
    settings = verified_settings(folder)
    # Parsing the draft substitutes only the backend address. No public DNS or socket is needed.
    with tempfile.NamedTemporaryFile(mode="w", dir=folder) as draft:
        draft.write(render(settings, "127.0.0.1:1"))
        draft.flush()
        command(args.haproxy, "-c", "-f", draft.name)
    config = folder / "haproxy.cfg"
    expected = render(settings, f"{HOST}:443")
    if args.action == "init":
        with config.open("x") as output:
            output.write(expected)
    elif private(config).read_text() != expected:
        raise ValueError("Rendered relay configuration has changed. Preserve it and review the discrepancy.")
    print("PASS private stores, peer pins, certificate validity, loopback IP and offline HAProxy configuration.")


if __name__ == "__main__":
    try:
        main()
    except (ValueError, OSError, subprocess.SubprocessError) as error:
        sys.exit(f"STOP {error}")
