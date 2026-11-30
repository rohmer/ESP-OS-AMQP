"""Verified native TLS interoperability and rejection against an owned Python peer."""
from pathlib import Path
import shutil
import socket
import ssl
import subprocess
import sys
import tempfile
import threading


def certificate(directory, name, ip):
    certificate = directory / f"{name}.pem"
    key = directory / f"{name}.key"
    san = "DNS:localhost" + (",IP:127.0.0.1" if ip else "")
    subprocess.run([shutil.which("openssl") or "openssl", "req", "-x509", "-newkey", "rsa:2048", "-nodes",
                    "-keyout", str(key), "-out", str(certificate), "-days", "1", "-subj", "/CN=localhost",
                    "-addext", f"subjectAltName={san}"], check=True, capture_output=True, timeout=30)
    return certificate, key


def run(executable, cert, key, host, trusted, mode):
    listener = socket.socket()
    listener.bind(("127.0.0.1", 0))
    listener.listen(1)
    listener.settimeout(5)
    errors = []
    done = threading.Event()

    def peer():
        try:
            connection, _ = listener.accept()
            with connection:
                connection.settimeout(5)
                if mode == "timeout":
                    done.wait(2)
                    return
                context = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
                context.minimum_version = ssl.TLSVersion.TLSv1_2
                context.load_cert_chain(cert, key)
                try:
                    protected = context.wrap_socket(connection, server_side=True)
                except ssl.SSLError:
                    if mode == "reject":
                        return
                    raise
                with protected:
                    if mode == "reject":
                        raise AssertionError("invalid trust/hostname was accepted")
                    received = bytearray()
                    while len(received) < 16384:
                        chunk = protected.recv(min(37, 16384 - len(received)))
                        if not chunk:
                            raise AssertionError("TLS client closed before its binary payload")
                        received.extend(chunk)
                    expected = bytes((i * 31 + 7) & 255 for i in range(16384))
                    if received != expected:
                        raise AssertionError("TLS peer received different bytes")
                    for offset in range(0, len(received), 29):
                        protected.sendall(received[offset:offset + 29])
        except BaseException as error:
            errors.append(error)
        finally:
            listener.close()

    thread = threading.Thread(target=peer)
    thread.start()
    result = subprocess.run([executable, host, str(listener.getsockname()[1]), "1", str(cert) if trusted else "-", mode],
                            text=True, capture_output=True, timeout=10)
    done.set()
    thread.join(timeout=6)
    if thread.is_alive() or result.returncode or errors:
        raise AssertionError((result.returncode, result.stdout, result.stderr, errors, thread.is_alive()))
    print(result.stdout.strip())


def main():
    if not shutil.which("openssl"):
        raise SystemExit("TLS peer tests require the OpenSSL command-line tool for temporary test certificates")
    with tempfile.TemporaryDirectory(prefix="amqp-test-tls-") as temporary:
        directory = Path(temporary)
        cert, key = certificate(directory, "with-ip", True)
        run(sys.argv[1], cert, key, "localhost", True, "echo")
        run(sys.argv[1], cert, key, "127.0.0.1", True, "echo")
        run(sys.argv[1], cert, key, "localhost", False, "reject")
        dns_cert, dns_key = certificate(directory, "dns-only", False)
        run(sys.argv[1], dns_cert, dns_key, "127.0.0.1", True, "reject")
        run(sys.argv[1], cert, key, "127.0.0.1", True, "timeout")
    print("AMQP_TLS_PEER_OK cases=5 DNS_IP_verified=1 untrusted_hostname_rejected=1 deadline=1 all_peers_joined=1")


if __name__ == "__main__":
    main()
