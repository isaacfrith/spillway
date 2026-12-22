import pytest

from spillway.endpoint import api_url


def test_local_port(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.delenv("SPILLWAY_API_PORT", raising=False)
    assert api_url() == "http://127.0.0.1:8765"
    monkeypatch.setenv("SPILLWAY_API_PORT", "8766")
    assert api_url() == "http://127.0.0.1:8766"
    for port in ("", "0", "65536", "8766@example.org", "80/path"):
        monkeypatch.setenv("SPILLWAY_API_PORT", port)
        with pytest.raises(ValueError):
            api_url()
