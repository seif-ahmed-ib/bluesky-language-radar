"""Issue and verify per-run synthetic cache credentials on WSL."""

import json
import os
from pathlib import Path
import re
from secrets import token_hex
import subprocess

JAVA11 = Path("/usr/lib/jvm/java-11-openjdk-amd64/bin/keytool")
TABLE = "blr_nifi_cache_guard"
PORT = 14559
ROLES = {"server": "client", "client": "server"}
CERT = re.compile(r"-----BEGIN CERTIFICATE-----\s+[A-Za-z0-9+/=\s]+-----END CERTIFICATE-----")


def command(*args, env=None, timeout=40):
    result = subprocess.run(args, env=env, capture_output=True, text=True, timeout=timeout)
    if result.returncode:
        raise ValueError(f"{Path(args[0]).name} {args[1]} failed during cache setup or preflight.")
    return result.stdout


def keytool(action, path, password, *args):
    return command(JAVA11, "-J-Duser.language=en", action, "-storetype", "PKCS12", "-keystore", path,
                   "-storepass:env", "BLR_DEMO_STORE_PASSWORD", *args,
                   env=os.environ | {"BLR_DEMO_STORE_PASSWORD": password})


def store(directory, role, kind):
    return directory / f"{role}-{kind}.p12"


def create(directory):
    directory.mkdir(mode=0o700)
    passwords = {role: token_hex(24) for role in ROLES}
    for role, password in passwords.items():
        san = ("-ext", "SAN=ip:127.0.0.1") if role == "server" else ()
        keytool("-genkeypair", store(directory, role, "key"), password, "-alias", role,
                "-dname", f"CN=BLR synthetic demo cache {role}", "-keyalg", "RSA", "-keysize", "2048",
                "-validity", "30", "-ext", f"EKU={role}Auth", *san)
        pem = keytool("-exportcert", store(directory, role, "key"), password, "-alias", role, "-rfc")
        (directory / f"{role}.pem").write_text(pem)
    for role, peer in ROLES.items():
        keytool("-importcert", store(directory, role, "trust"), passwords[role], "-alias", peer,
                "-file", directory / f"{peer}.pem", "-noprompt")
    (directory / "passwords.json").write_text(json.dumps(passwords))


def private(path, is_dir=False):
    info = path.stat()
    if (path.resolve() != path or info.st_uid != os.getuid() or info.st_mode & 0o077
            or not (path.is_dir() if is_dir else path.is_file())):
        raise ValueError("Synthetic cache files must be owner-only, regular files in the private run directory.")
    return path


def parameters(directory):
    private(directory, is_dir=True)
    passwords = json.loads(private(directory / "passwords.json").read_text())
    settings = {}
    for role, peer in ROLES.items():
        pem = private(directory / f"{role}.pem")
        key = private(store(directory, role, "key"))
        trust = private(store(directory, role, "trust"))
        password = passwords[role]
        key_listing = keytool("-list", key, password, "-rfc")
        trust_listing = keytool("-list", trust, password, "-rfc")
        exported, trusted = CERT.findall(key_listing), CERT.findall(trust_listing)
        if (exported != CERT.findall(pem.read_text()) or len(exported) != 1
                or trusted != CERT.findall(private(directory / f"{peer}.pem").read_text()) or len(trusted) != 1
                or "Entry type: PrivateKeyEntry" not in key_listing or "Entry type: trustedCertEntry" not in trust_listing):
            raise ValueError("Synthetic cache stores do not pin the expected peer certificates.")
        name = ("-verify_ip", "127.0.0.1") if role == "server" else ()
        command("openssl", "verify", "-check_ss_sig", "-purpose", f"ssl{role}", *name, "-CAfile", pem, pem)
        settings.update({f"Cache {role} keystore": str(key), f"Cache {role} truststore": str(trust),
                         f"Cache {role} store password": password})
    return settings


def verify_rules(document):
    entries = document["nftables"]
    chain = {"family": "inet", "table": TABLE, "name": "input", "type": "filter",
             "hook": "input", "prio": -10, "policy": "accept"}
    chains = [{key: val for key, val in item["chain"].items() if key != "handle"}
              for item in entries if "chain" in item]
    rules = []
    for item in entries:
        if "rule" in item:
            rule = item["rule"]
            if (rule["family"], rule["table"], rule["chain"]) != ("inet", TABLE, "input"):
                raise ValueError("Unexpected cache firewall rule location.")
            rules.append([{key: None if key == "counter" else val for key, val in expr.items()} for expr in rule["expr"]])
    selectors = (({"meta": {"key": "iifname"}}, "lo"),
                 ({"payload": {"protocol": "ip", "field": "daddr"}}, "127.0.0.1"),
                 ({"payload": {"protocol": "ip6", "field": "daddr"}}, "::1"))
    expected = [[{"match": {"op": "!=", "left": selector, "right": destination}},
                 {"match": {"op": "==", "left": {"payload": {"protocol": "tcp", "field": "dport"}}, "right": PORT}},
                 {"counter": None}, {"drop": None}] for selector, destination in selectors]
    if chains != [chain] or rules != expected:
        raise ValueError("Loaded cache firewall rules do not match the approved loopback guard.")


def verify_firewall():
    service = "blr-nifi-cache-guard.service"
    command("systemctl", "is-active", "--quiet", service)
    command("systemctl", "is-enabled", "--quiet", service)
    if subprocess.run(["systemctl", "is-active", "--quiet", "nftables.service"]).returncode != 3:
        raise ValueError("The generic nftables service must be inactive for the approved cache guard.")
    if os.getuid() != 0:
        print("Checking loaded cache firewall rules. Enter your WSL sudo password if prompted.", flush=True)
    query = ["sudo", "--"] if os.getuid() else []
    verify_rules(json.loads(command(*query, "/usr/sbin/nft", "-j", "list", "table", "inet", TABLE, timeout=120)))
