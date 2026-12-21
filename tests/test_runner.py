import json
import subprocess
import sys
import time
from unittest.mock import patch

import pytest

from spillway.runner import DRIVER, DockerRunner


@pytest.mark.parametrize(("seconds", "expected"), [(-1, 124), (60, 17)])
def test_driver_deadline_and_exit_code(seconds: int, expected: int) -> None:
    result = subprocess.run(
        [
            sys.executable,
            "-c",
            DRIVER,
            str(time.time() + seconds),
            "1800",
            sys.executable,
            "-c",
            "raise SystemExit(17)",
        ],
        check=False,
        timeout=5,
    )
    assert result.returncode == expected


RUN = {"driver_name": "spillway-test", "approval_digest": "approved", "application_id": None}


def driver(state: str, digest: str = "approved") -> str:
    return json.dumps(
        [
            {
                "Id": "specific-container",
                "Config": {"Labels": {"spillway.approval": digest}},
                "State": {
                    "Status": state,
                    "ExitCode": 143,
                    "FinishedAt": "2026-12-21T08:00:00.123456789Z",
                },
            }
        ]
    )


def test_never_stop_unrelated_driver() -> None:
    with patch("spillway.runner.docker", return_value=driver("running", "other")) as docker:
        with pytest.raises(ValueError, match="label mismatch"):
            DockerRunner().inspect(RUN, stop=True)
        docker.assert_called_once_with("container", "inspect", "spillway-test")


@pytest.mark.parametrize("active", [True, False])
def test_cancel_waits_for_master(active: bool) -> None:
    responses = [driver("running"), "", driver("exited"), "registered app-20261221080000-0001"]
    apps = [{"name": RUN["driver_name"]}] if active else []
    with (
        patch("spillway.runner.docker", side_effect=responses) as docker,
        patch("spillway.runner.master", return_value={"activeapps": apps}),
    ):
        observed = DockerRunner().inspect(RUN, stop=True)
    docker.assert_any_call("stop", "--time", "5", "specific-container")
    assert observed.application_id == "app-20261221080000-0001"
    assert observed.state == ("draining" if active else "exited")
