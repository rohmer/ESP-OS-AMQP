"""Exercise real loopback sockets using an independent Python TCP peer."""
import socket
import subprocess
import sys
import threading


def run(executable, mode):
    listener = socket.socket()
    listener.bind(("127.0.0.1", 0))
    listener.listen(1)
    listener.settimeout(5)
    port = listener.getsockname()[1]
    errors = []

    def peer():
        try:
            connection, _ = listener.accept()
            with connection:
                connection.settimeout(5)
                connection.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
                if mode == "closed":
                    connection.shutdown(socket.SHUT_WR)
                    return
                data = bytearray()
                while len(data) < 16384:
                    chunk = connection.recv(min(37, 16384 - len(data)))
                    if not chunk:
                        raise AssertionError("client closed before sending its payload")
                    data.extend(chunk)
                expected = bytes((i * 31 + 7) & 255 for i in range(16384))
                if data != expected:
                    raise AssertionError("binary payload differs at independent peer")
                for offset in range(0, len(data), 29):
                    connection.sendall(data[offset:offset + 29])
        except BaseException as error:
            errors.append(error)
        finally:
            listener.close()

    thread = threading.Thread(target=peer)
    thread.start()
    result = subprocess.run([executable, "127.0.0.1", str(port), "0", "-", mode],
                            capture_output=True, text=True, timeout=10)
    thread.join(timeout=6)
    if thread.is_alive():
        raise AssertionError("owned peer thread did not terminate")
    if result.returncode or errors:
        raise AssertionError((result.returncode, result.stdout, result.stderr, errors))
    print(result.stdout.strip())


if __name__ == "__main__":
    for case in ("echo", "closed"):
        run(sys.argv[1], case)
    print("AMQP_SOCKET_PEER_OK cases=2 all_owned_peers_joined=1")
