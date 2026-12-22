"""Keep local clients on loopback when another app uses the default port."""

import os


def api_url() -> str:
    port = os.environ.get("SPILLWAY_API_PORT", "8765")
    if not port.isascii() or not port.isdecimal() or not 1 <= int(port) <= 65535:
        raise ValueError("SPILLWAY_API_PORT must be a port from 1 to 65535")
    return f"http://127.0.0.1:{int(port)}"
