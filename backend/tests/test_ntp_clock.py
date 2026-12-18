from __future__ import annotations

import socket
from types import SimpleNamespace

import ntplib
import pytest

import ntp_clock


def _response(
    *,
    offset: float = 0.25,
    stratum: int = 4,
    leap: int = 0,
    timestamp: float = 3_900_000_000.0,
) -> SimpleNamespace:
    return SimpleNamespace(
        leap=leap,
        version=3,
        mode=4,
        stratum=stratum,
        orig_timestamp=timestamp,
        recv_timestamp=timestamp + 0.1,
        tx_timestamp=timestamp + 0.1,
        dest_timestamp=timestamp + 0.2,
        offset=offset,
    )


def _allow_dns(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(
        ntp_clock.socket,
        "getaddrinfo",
        lambda host, port, **kwargs: [(socket.AF_INET, socket.SOCK_DGRAM, 17, "", ("127.0.0.1", port))],
    )


def _mock_response(
    monkeypatch: pytest.MonkeyPatch, response: object
) -> None:
    class Client:
        def request(self, host: str, version: int, timeout: float) -> object:
            assert version == 3
            assert timeout == 3.0
            return response

    monkeypatch.setattr(ntp_clock.ntplib, "NTPClient", Client)


def test_valid_synchronized_response_records_source_offset_and_stratum(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    _allow_dns(monkeypatch)
    _mock_response(monkeypatch, _response(offset=-0.25))

    assert ntp_clock.check_ntp_drift(
        "time.windows.com", fallback_servers=[]
    ) == (True, 0.25)
    assert ntp_clock.get_last_ntp_check() == {
        "ok": True,
        "source": "time.windows.com",
        "offset_sec": 0.25,
        "stratum": 4,
        "error": None,
        "attempts": [{"source": "time.windows.com", "attempt": 1, "error": None}],
    }


def test_offset_exceeding_one_second_fails_closed(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    _allow_dns(monkeypatch)
    _mock_response(monkeypatch, _response(offset=1.0001))

    assert ntp_clock.check_ntp_drift(
        "time.windows.com", fallback_servers=[]
    ) == (False, -1.0)
    assert "exceeds the 1-second limit" in ntp_clock.get_last_ntp_check()["error"]


def test_stratum_zero_is_rejected(monkeypatch: pytest.MonkeyPatch) -> None:
    _allow_dns(monkeypatch)
    _mock_response(monkeypatch, _response(stratum=0))

    assert ntp_clock.check_ntp_drift(
        "pool.ntp.org", fallback_servers=[]
    ) == (False, -1.0)
    assert "stratum 0" in ntp_clock.get_last_ntp_check()["error"]


def test_timeout_is_recorded_and_fails_closed(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    _allow_dns(monkeypatch)

    class Client:
        def request(self, host: str, version: int, timeout: float) -> object:
            raise socket.timeout("network timeout")

    monkeypatch.setattr(ntp_clock.ntplib, "NTPClient", Client)
    assert ntp_clock.check_ntp_drift(
        "time.windows.com", fallback_servers=[]
    ) == (False, -1.0)
    assert "timed out for time.windows.com" in ntp_clock.get_last_ntp_check()["error"]


def test_dns_failure_is_clearly_reported(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(
        ntp_clock.socket,
        "getaddrinfo",
        lambda *args, **kwargs: (_ for _ in ()).throw(
            socket.gaierror(socket.EAI_NONAME, "name resolution failed")
        ),
    )

    assert ntp_clock.check_ntp_drift(
        "missing.invalid", fallback_servers=[]
    ) == (False, -1.0)
    diagnostics = ntp_clock.get_last_ntp_check()
    assert "DNS lookup failed for missing.invalid" in diagnostics["error"]
    assert isinstance(diagnostics["attempts"], list)


def test_all_sources_unavailable_fail_after_bounded_attempts(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    _allow_dns(monkeypatch)

    class Client:
        def request(self, host: str, version: int, timeout: float) -> object:
            raise ntplib.NTPException("No response received")

    monkeypatch.setattr(ntp_clock.ntplib, "NTPClient", Client)
    result = ntp_clock.check_ntp_drift(
        "primary.example",
        fallback_servers=["secondary.example"],
        retries=2,
    )

    assert result == (False, -1.0)
    diagnostics = ntp_clock.get_last_ntp_check()
    assert diagnostics["source"] is None
    assert len(diagnostics["attempts"]) == 4
    assert all("timed out" in str(item["error"]) for item in diagnostics["attempts"])


def test_falls_back_to_secondary_trustworthy_source(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    _allow_dns(monkeypatch)

    class Client:
        def request(self, host: str, version: int, timeout: float) -> object:
            if host == "primary.example":
                raise ntplib.NTPException("No response received")
            return _response(offset=0.1, stratum=3)

    monkeypatch.setattr(ntp_clock.ntplib, "NTPClient", Client)
    assert ntp_clock.check_ntp_drift(
        "primary.example", fallback_servers=["time.windows.com"]
    ) == (True, 0.1)
    diagnostics = ntp_clock.get_last_ntp_check()
    assert diagnostics["source"] == "time.windows.com"
    assert diagnostics["stratum"] == 3
    assert diagnostics["attempts"][0]["error"].startswith("NTP request timed out")


@pytest.mark.parametrize(
    "response, expected_error",
    [
        (_response(leap=3), "unsynchronized clock"),
        (_response(timestamp=0), "missing or invalid timestamps"),
        (object(), "malformed fields"),
    ],
)
def test_unsynchronized_or_malformed_responses_fail_closed(
    monkeypatch: pytest.MonkeyPatch,
    response: object,
    expected_error: str,
) -> None:
    _allow_dns(monkeypatch)
    _mock_response(monkeypatch, response)

    assert ntp_clock.check_ntp_drift(
        "time.windows.com", fallback_servers=[]
    ) == (False, -1.0)
    assert expected_error in ntp_clock.get_last_ntp_check()["error"]
