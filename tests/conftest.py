"""Load `dev.env` before the app is imported, as `docker compose` does.

The service URLs are required at startup, so without them importing
`dmm_api.main` exits. Variables already set in the environment win.
"""

import ipaddress
import os
import socket
import tempfile
from pathlib import Path

for line in (Path(__file__).parent.parent / "dev.env").read_text().splitlines():
    line = line.strip()
    if line and not line.startswith("#"):
        name, _, value = line.partition("=")
        os.environ.setdefault(name, value)

# The service refuses to start without a Grafeo token. No test reaches a real
# Grafeo, so any value will do.
os.environ.setdefault("GRAFEO_AUTH_TOKEN", "test-token")

# Log files written while the tests run go to a throwaway folder.
os.environ.setdefault("LOGS_DIR", tempfile.mkdtemp(prefix="dmm-api-test-logs-"))

# `dev.env` points every service URL at the dev cluster, so a test that misses
# a stub would call it. Lookups and connections to anything but loopback are
# refused, and recorded so that the run fails even when the code under test
# swallows the error. This sees Python's sockets only, not DuckDB's own
# networking.
NETWORK_ATTEMPTS: list[str] = []
_LOOPBACK_NAMES = {"localhost"}


def _is_loopback(host: object) -> bool:
    if host is None or host in _LOOPBACK_NAMES:
        return True
    try:
        return ipaddress.ip_address(str(host).split("%")[0]).is_loopback
    except ValueError:
        return False


def _refuse(host: object) -> None:
    NETWORK_ATTEMPTS.append(str(host))
    raise RuntimeError(f"the tests may reach loopback only, not {host}")


_getaddrinfo = socket.getaddrinfo
_connect = socket.socket.connect
_connect_ex = socket.socket.connect_ex


def _guarded_getaddrinfo(host, *args, **kwargs):
    if not _is_loopback(host):
        _refuse(host)
    return _getaddrinfo(host, *args, **kwargs)


def _checked(sock: socket.socket, address: object) -> None:
    if sock.family in (socket.AF_INET, socket.AF_INET6):
        host = address[0]
        if not _is_loopback(host):
            _refuse(host)


def _guarded_connect(self, address):
    _checked(self, address)
    return _connect(self, address)


def _guarded_connect_ex(self, address):
    _checked(self, address)
    return _connect_ex(self, address)


socket.getaddrinfo = _guarded_getaddrinfo
socket.socket.connect = _guarded_connect
socket.socket.connect_ex = _guarded_connect_ex


def pytest_sessionfinish(session, exitstatus):
    if NETWORK_ATTEMPTS:
        print(f"\nTests tried to reach the network: {sorted(set(NETWORK_ATTEMPTS))}")
        session.exitstatus = 1
