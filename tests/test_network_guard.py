"""The tests may reach loopback only.

`dev.env` points every service URL at the dev cluster, so a test that misses
a stub would otherwise call it. The guard in `conftest.py` refuses the lookup
or the connection, and records it so the run fails even when the code under
test swallows the error.

Neither refused call below sends a packet without the guard: a lookup of a
numeric address resolves locally, and connecting a UDP socket only records
the peer.
"""

import re
import socket

import pytest

import conftest

REFUSED = "the tests may reach loopback only, not 192.0.2.1"


@pytest.fixture
def attempts():
    """The attempts this test records, taken out of the run's record after."""
    before = len(conftest.NETWORK_ATTEMPTS)
    yield lambda: conftest.NETWORK_ATTEMPTS[before:]
    del conftest.NETWORK_ATTEMPTS[before:]


def test_a_lookup_of_another_host_is_refused_and_recorded(attempts):
    with pytest.raises(RuntimeError, match=f"^{re.escape(REFUSED)}$"):
        socket.getaddrinfo("192.0.2.1", 80)
    assert attempts() == ["192.0.2.1"]


def test_a_connection_to_another_host_is_refused_and_recorded(attempts):
    with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as sock:
        with pytest.raises(RuntimeError, match=f"^{re.escape(REFUSED)}$"):
            sock.connect(("192.0.2.1", 9))
    assert attempts() == ["192.0.2.1"]


def test_loopback_is_allowed(attempts):
    assert socket.getaddrinfo("localhost", 80)
    assert socket.getaddrinfo("127.0.0.1", 80)
    with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as sock:
        sock.connect(("127.0.0.1", 9))
    assert attempts() == []
