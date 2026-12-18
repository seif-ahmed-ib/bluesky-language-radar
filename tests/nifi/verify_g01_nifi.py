"""Verify the relay from a stock, empty disposable NiFi 1.28.1 instance."""

import argparse
import json
import os
from pathlib import Path
import secrets
import ssl
import sys
import tempfile
import time
from urllib.error import HTTPError
from urllib.parse import urlsplit
from urllib.request import HTTPRedirectHandler, HTTPSHandler, ProxyHandler, Request, build_opener

from verify_g01_relay import HOST, PAYLOAD, ROOT, TARGET, certificates, relay, run, upstream

sys.path.insert(0, str(ROOT / "nifi/flows"))
from build_flow import VERSION, entity


class NoRedirect(HTTPRedirectHandler):
    def redirect_request(self, req, fp, code, msg, headers, newurl):
        return None


def wait_for(check, description):
    deadline = time.monotonic() + 15
    while time.monotonic() < deadline:
        if check():
            return
        time.sleep(0.2)
    raise TimeoutError(description)


def api(args):
    url = urlsplit(args.api)
    if (url.scheme != "https" or url.hostname != "127.0.0.1" or not url.port or url.path != "/nifi-api"
            or any((url.username, url.password, url.query, url.fragment))):
        raise ValueError("Supply the dedicated HTTPS loopback NiFi API URL")
    context = ssl.create_default_context(cafile=str(args.admin_ca))
    context.load_cert_chain(args.admin_cert, args.admin_key)
    opener = build_opener(ProxyHandler({}), HTTPSHandler(context=context), NoRedirect())

    def call(path, payload=None, method=None):
        data = json.dumps(payload).encode() if payload is not None else None
        request = Request(args.api + path, data=data, method=method, headers={"Content-Type": "application/json"})
        with opener.open(request, timeout=10) as response:
            return json.load(response)

    return call


def empty_root(call):
    group = call("/flow/process-groups/root")["processGroupFlow"]
    keys = ("processGroups", "processors", "inputPorts", "outputPorts", "connections")
    assert all(not group["flow"][key] for key in keys), "The G01 test requires an empty disposable root"
    identity = call("/flow/current-user")["identity"]
    [user] = [u for u in call("/tenants/users")["users"] if u["component"]["identity"] == identity]
    root = group["id"]
    resource = f"/process-groups/{root}"
    for action in ("read", "write"):
        try:
            call(f"/policies/{action}{resource}")
        except HTTPError as error:
            if error.code != 404:
                raise
            call("/policies", entity({"resource": resource, "action": action, "users": [{"id": user["id"]}]}))
    flow = call(f"/flow/process-groups/{root}")["processGroupFlow"]["flow"]
    assert all(not flow[key] for key in keys), "The G01 test requires an empty disposable root"
    return root


def nifi_stores(directory, keytool):
    password = directory / "store-password"
    password.write_text(secrets.token_hex(16) + "\n")
    run("openssl", "pkcs12", "-export", "-inkey", directory / "nifi.key", "-in", directory / "nifi.pem",
        "-out", directory / "client.p12", "-passout", f"file:{password}")
    run(keytool, "-importcert", "-noprompt", "-storetype", "PKCS12", "-trustcacerts", "-alias", "g01-relay",
        "-keystore", directory / "relay-pin.p12", "-storepass:file", password, "-file", directory / "relay.pem")
    secret = password.read_text().strip()
    return {"Keystore Filename": str(directory / "client.p12"), "Keystore Type": "PKCS12", "Keystore Password": secret,
            "Truststore Filename": str(directory / "relay-pin.p12"), "Truststore Type": "PKCS12",
            "Truststore Password": secret, "SSL Protocol": "TLSv1.2"}


def set_state(call, resource, wanted):
    current = call(resource)
    call(resource + "/run-status", {"revision": current["revision"], "state": wanted}, "PUT")
    wait_for(lambda: call(resource)["component"]["state"] == wanted, f"{resource} did not reach {wanted}")


def native_case(call, root, directory, tls_properties, port, server, expect_message, unpinned_log=None):
    output = directory / ("unpinned" if unpinned_log else "positive" if expect_message else "negative")
    output.mkdir()
    group = call(f"/process-groups/{root}/process-groups", entity({"name": "G01 " + output.name, "position": {"x": 0, "y": 0}}))["id"]
    parent = f"/process-groups/{group}"

    def component(kind, name, implementation, bundle, **fields):
        payload = {"name": name, "type": implementation,
                   "bundle": {"group": "org.apache.nifi", "artifact": f"nifi-{bundle}-nar", "version": VERSION}, **fields}
        return call(f"{parent}/{kind}", entity(payload))["id"]

    tls = component("controller-services", "Pin the local G01 relay", "org.apache.nifi.ssl.StandardRestrictedSSLContextService",
                    "ssl-context-service", properties=tls_properties)
    client = component("controller-services", "Stock G01 WebSocket client", "org.apache.nifi.websocket.jetty.JettyWebSocketClient",
                       "websocket-services-jetty", properties={"ssl-context-service": tls,
                           "websocket-uri": f"wss://127.0.0.1:{port}{TARGET}", "connection-attempt-timeout": "1"})
    read = component("processors", "Read synthetic G01 WebSocket", "org.apache.nifi.processors.websocket.ConnectWebSocket",
                     "websocket-processors", position={"x": 0, "y": 0}, config={
                         "properties": {"websocket-client-controller-service": client, "websocket-client-id": "g01"},
                         "autoTerminatedRelationships": ["connected", "success", "failure", "binary message"]})
    sink = component("processors", "Count synthetic frames", "org.apache.nifi.processors.standard.PutFile", "standard",
                     position={"x": 350, "y": 0}, config={"properties": {"Directory": str(output), "Permissions": "600"},
                                                          "autoTerminatedRelationships": ["success", "failure"]})
    call(parent + "/connections", entity({"source": {"id": read, "groupId": group, "type": "PROCESSOR"},
        "destination": {"id": sink, "groupId": group, "type": "PROCESSOR"}, "selectedRelationships": ["text message"]}))
    states = [(f"/controller-services/{tls}", "ENABLED", "DISABLED"),
              (f"/controller-services/{client}", "ENABLED", "DISABLED"),
              (f"/processors/{sink}", "RUNNING", "STOPPED"), (f"/processors/{read}", "RUNNING", "STOPPED")]
    active = []
    start = unpinned_log.stat().st_size if unpinned_log else 0
    try:
        for resource, enabled, disabled in states:
            set_state(call, resource, enabled)
            active.append((resource, disabled))
        if unpinned_log:
            wait_for(lambda: b"Path does not chain with any of the trust anchors" in unpinned_log.read_bytes()[start:],
                     "NiFi did not record a PKIX rejection for the replacement relay leaf")
            assert not server.names and not server.requests and not list(output.iterdir())
            print("PASS stock NiFi rejected the replacement relay leaf with the same IP SAN; no upstream connection or text FlowFile")
            return
        wait_for(lambda: server.names, "NiFi did not reach the HAProxy upstream TLS handshake")
        assert all(name == HOST for name in server.names)
        if expect_message:
            wait_for(lambda: any(x.is_file() and not x.name.startswith(".") for x in output.iterdir()), "No NiFi text FlowFile")
            assert [x.read_bytes() for x in output.iterdir()] == [PAYLOAD]
            print("PASS stock NiFi 1.28.1 ConnectWebSocket delivered one exact synthetic text FlowFile")
        else:
            time.sleep(1)
            assert not server.requests and not list(output.iterdir()), "Wrong upstream hostname reached the processor"
            print("PASS trusted wrong upstream hostname produced no WebSocket upgrade or NiFi text FlowFile")
    finally:
        for resource, disabled in reversed(active):
            set_state(call, resource, disabled)


def main():
    if not __debug__:
        raise RuntimeError("Run the G01 verification with assertions enabled")
    parser = argparse.ArgumentParser(description=__doc__)
    for name in ("haproxy", "keytool", "admin-ca", "admin-cert", "admin-key"):
        parser.add_argument(f"--{name}", type=Path, required=True)
    parser.add_argument("--api", required=True)
    parser.add_argument("--unpinned-relay-log", type=Path,
                        help="Run only the replacement-leaf case; supply the disposable nifi-app.log")
    args = parser.parse_args()
    call = api(args)
    root = empty_root(call)
    os.umask(0o077)
    with tempfile.TemporaryDirectory(prefix="blr-g01-nifi-") as temporary:
        directory = Path(temporary)
        certificates(directory)
        props = nifi_stores(directory, args.keytool)
        if args.unpinned_relay_log:
            with upstream(directory, "good", ssl.TLSVersion.TLSv1_3) as server:
                with relay(directory, args.haproxy, server.server_address[1], certificate="relay-alternate") as port:
                    native_case(call, root, directory, props, port, server, False, args.unpinned_relay_log)
            return
        for cert, expected in (("good", True), ("other-name", False)):
            with upstream(directory, cert, ssl.TLSVersion.TLSv1_3) as server:
                with relay(directory, args.haproxy, server.server_address[1]) as port:
                    native_case(call, root, directory, props, port, server, expected)


if __name__ == "__main__":
    main()
