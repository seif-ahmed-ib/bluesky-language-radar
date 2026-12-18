"""Exercise the G01 relay with synthetic loopback peers only."""

import argparse
import base64
from contextlib import contextmanager
import hashlib
import http.client
import os
from pathlib import Path
import socket
import socketserver
import ssl
import subprocess
import tempfile
import threading
import time


ROOT = Path(__file__).resolve().parents[2]
HOST = "jetstream.g01.test"
TARGET = "/subscribe?wantedCollections=app.bsky.feed.post"
PAYLOAD = b'{"kind":"synthetic-g01"}'
GUID = "258EAFA5-E914-47DA-95CA-C5AB0DC85B11"


def run(*command):
    return subprocess.run(command, capture_output=True, text=True, check=True, timeout=20)


def certificates(directory):
    def root(name, extensions, subject=None):
        run("openssl", "req", "-new", "-x509", "-newkey", "rsa:2048", "-nodes", "-days", "2",
            "-subj", f"/CN={subject or name}", "-keyout", directory / f"{name}.key",
            "-out", directory / f"{name}.pem", *extensions)

    def leaf(name, ca, hostname, serial):
        key = directory / f"{name}.key"
        csr = directory / f"{name}.csr"
        ext = directory / f"{name}.ext"
        ext.write_text(f"basicConstraints=critical,CA:FALSE\nextendedKeyUsage=serverAuth\nsubjectAltName=DNS:{hostname}\n")
        run("openssl", "req", "-new", "-newkey", "rsa:2048", "-nodes", "-subj", f"/CN={hostname}",
            "-keyout", key, "-out", csr)
        run("openssl", "x509", "-req", "-days", "2", "-in", csr, "-CA", directory / f"{ca}.pem",
            "-CAkey", directory / f"{ca}.key", "-set_serial", str(serial), "-extfile", ext,
            "-out", directory / f"{name}.pem")

    for ca in ("trusted", "untrusted"):
        root(ca, ["-addext", "basicConstraints=critical,CA:TRUE"])
    for name, ca, hostname, serial in (
        ("good", "trusted", HOST, 1), ("other-name", "trusted", "wrong.g01.test", 2),
        ("other-ca", "untrusted", HOST, 3), ("rotated", "trusted", HOST, 4),
    ):
        leaf(name, ca, hostname, serial)
    for name in ("relay", "relay-alternate"):
        root(name, ["-addext", "basicConstraints=critical,CA:FALSE", "-addext", "extendedKeyUsage=serverAuth",
                    "-addext", "subjectAltName=IP:127.0.0.1"], subject="relay")
        (directory / f"{name}-bundle.pem").write_bytes((directory / f"{name}.pem").read_bytes() +
                                                       (directory / f"{name}.key").read_bytes())
    for name in ("nifi", "unauthorized-client"):
        root(name, ["-addext", "basicConstraints=critical,CA:FALSE", "-addext", "extendedKeyUsage=clientAuth"],
             subject="nifi")


class SyntheticServer(socketserver.ThreadingTCPServer):
    daemon_threads = True


class WebSocketHandler(socketserver.BaseRequestHandler):
    def handle(self):
        try:
            with self.server.context.wrap_socket(self.request, server_side=True) as conn:
                self.upgrade(conn)
        except (ssl.SSLError, TimeoutError, ConnectionResetError):
            # Rejected TLS handshakes never reach upgrade().
            return

    def upgrade(self, conn):
        conn.settimeout(3)
        with conn.makefile("rb") as request:
            line = request.readline().decode("ascii").strip()
            if not line:
                return
            headers = http.client.parse_headers(request)
        self.server.requests.append((line, headers["Host"], conn.version()))
        if self.server.redirect:
            conn.sendall(b"HTTP/1.1 302 Found\r\nLocation: https://redirect.invalid/\r\nContent-Length: 0\r\n\r\n")
            return
        accept = base64.b64encode(hashlib.sha1((headers["Sec-WebSocket-Key"] + GUID).encode("ascii")).digest())
        conn.sendall(b"HTTP/1.1 101 Switching Protocols\r\nConnection: Upgrade\r\nUpgrade: websocket\r\n"
                     b"Sec-WebSocket-Accept: " + accept + b"\r\n\r\n" + bytes([0x81, len(PAYLOAD)]) + PAYLOAD)
        conn.settimeout(15)
        conn.recv(1)


@contextmanager
def upstream(directory, certificate, version, redirect=False):
    context = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
    context.minimum_version = context.maximum_version = version
    context.load_cert_chain(directory / f"{certificate}.pem", directory / f"{certificate}.key")
    with SyntheticServer(("127.0.0.1", 0), WebSocketHandler) as server:
        server.context = context
        server.redirect = redirect
        server.requests = []
        server.names = []
        context.set_servername_callback(lambda _conn, name, _context: server.names.append(name))
        thread = threading.Thread(target=server.serve_forever, kwargs={"poll_interval": 0.05})
        thread.start()
        try:
            yield server
        finally:
            server.shutdown()
            thread.join()


@contextmanager
def relay(directory, binary, upstream_port, certificate="relay"):
    with socket.socket() as reserved:
        reserved.bind(("127.0.0.1", 0))
        port = reserved.getsockname()[1]
    values = {
        "RELAY_PORT": port, "RELAY_CERT": directory / f"{certificate}-bundle.pem",
        "NIFI_CLIENT_CERT": directory / "nifi.pem", "UPSTREAM_ADDRESS": f"127.0.0.1:{upstream_port}",
        "UPSTREAM_CA": directory / "trusted.pem", "UPSTREAM_NAME": HOST,
    }
    config = (ROOT / "nifi/relay/haproxy.cfg.in").read_text()
    for key, value in values.items():
        config = config.replace(f"@{key}@", str(value))
    rendered = directory / "relay.cfg"
    rendered.write_text(config)
    run(binary, "-c", "-f", rendered)
    with (directory / "relay.log").open("wb") as log:
        process = subprocess.Popen([binary, "-db", "-f", rendered], stdout=log, stderr=log)
        try:
            deadline = time.monotonic() + 5
            while time.monotonic() < deadline:
                assert process.poll() is None, "HAProxy stopped before binding"
                try:
                    with socket.create_connection(("127.0.0.1", port), timeout=0.2):
                        break
                except ConnectionRefusedError:
                    time.sleep(0.05)
            else:
                raise TimeoutError("HAProxy did not bind its loopback listener")
            listeners = run("ss", "-Hltn", "sport", "=", f":{port}").stdout.splitlines()
            assert [line.split()[3] for line in listeners] == [f"127.0.0.1:{port}"]
            yield port
        finally:
            if process.poll() is None:
                process.terminate()
                process.wait(timeout=10)


def request(directory, port, target=TARGET, *, client="nifi", method="GET", upgrade=True, trust="relay.pem"):
    context = ssl.create_default_context(cafile=str(directory / trust))
    if client:
        context.load_cert_chain(directory / f"{client}.pem", directory / f"{client}.key")
    connection = http.client.HTTPSConnection("127.0.0.1", port, context=context, timeout=5)
    headers = {"Connection": "Upgrade", "Upgrade": "websocket", "Sec-WebSocket-Key": "MDEyMzQ1Njc4OWFiY2RlZg==",
               "Sec-WebSocket-Version": "13"} if upgrade else {}
    try:
        connection.request(method, target, headers=headers)
        response = connection.getresponse()
        frame = response.fp.read(2 + len(PAYLOAD)) if response.status == 101 else b""
        return response.status, frame
    finally:
        connection.close()


def test_relay(directory, binary):
    for cert, version in (("good", ssl.TLSVersion.TLSv1_3), ("rotated", ssl.TLSVersion.TLSv1_2)):
        with upstream(directory, cert, version) as server, relay(directory, binary, server.server_address[1]) as port:
            assert request(directory, port, "/wrong") == (403, b"")
            assert request(directory, port, method="POST") == (403, b"")
            assert request(directory, port, upgrade=False) == (403, b"")
            assert not server.requests
            try:
                request(directory, port, client=False)
            except ssl.SSLError:
                pass
            else:
                raise AssertionError("Unauthenticated relay connection was accepted")
            try:
                request(directory, port, trust="trusted.pem")
            except ssl.SSLCertVerificationError:
                pass
            else:
                raise AssertionError("Relay was accepted without its pinned certificate")
            assert not server.requests
            assert request(directory, port) == (101, bytes([0x81, len(PAYLOAD)]) + PAYLOAD)
            assert server.requests == [(f"GET {TARGET} HTTP/1.1", HOST, version.name.replace("_", "."))]
            assert server.names == [HOST]
            print(f"PASS {cert} {version.name}: loopback, mTLS, exact upgrade, SNI, Host and frame")

    for cert in ("other-name", "other-ca"):
        with upstream(directory, cert, ssl.TLSVersion.TLSv1_3) as server, relay(directory, binary, server.server_address[1]) as port:
            assert request(directory, port) == (503, b"")
            assert server.names == [HOST] and not server.requests
            print(f"PASS {cert}: upstream TLS rejected before an HTTP request")

    with upstream(directory, "good", ssl.TLSVersion.TLSv1_3, redirect=True) as server:
        with relay(directory, binary, server.server_address[1]) as port:
            assert request(directory, port) == (502, b"") and len(server.requests) == 1
            print("PASS upstream redirect blocked")


def test_unauthorized_client(directory, binary):
    with upstream(directory, "good", ssl.TLSVersion.TLSv1_3) as server:
        with relay(directory, binary, server.server_address[1]) as port:
            try:
                request(directory, port, client="unauthorized-client")
            except ssl.SSLError as error:
                assert error.reason == "TLSV1_ALERT_UNKNOWN_CA", error.reason
            else:
                raise AssertionError("HAProxy accepted an unauthorized certificate with the expected client subject")
            assert not server.names and not server.requests
            print("PASS HAProxy rejected a different client key for the same subject with unknown_ca; no upstream TLS or HTTP")


def main():
    if not __debug__:
        raise RuntimeError("Run the G01 verification with assertions enabled")
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--haproxy", type=Path, required=True)
    parser.add_argument("--unauthorized-client-only", action="store_true")
    args = parser.parse_args()
    os.umask(0o077)
    with tempfile.TemporaryDirectory(prefix="blr-g01-") as temporary:
        directory = Path(temporary)
        certificates(directory)
        binary = args.haproxy.resolve(strict=True)
        if args.unauthorized_client_only:
            test_unauthorized_client(directory, binary)
        else:
            test_relay(directory, binary)


if __name__ == "__main__":
    main()
