# /// script
# requires-python = ">=3.12,<3.13"
# dependencies = ["mcp-apache-spark-history-server==1.1.0", "mcp==2.4.0"]
# ///
"""Exercise the local History Server through Kubeflow's stdio transport."""

import asyncio
import json
import os
import re
import sys
from pathlib import Path
from urllib.request import urlopen

from mcp import ClientSession, StdioServerParameters
from mcp.client.stdio import stdio_client


def native(app_id: str, suffix: str = "") -> dict | list:
    url = f"http://127.0.0.1:18080/api/v1/applications/{app_id}{suffix}"
    with urlopen(url, timeout=5) as response:
        return json.load(response)


async def verify_stages(session: ClientSession, app_id: str, capture: bool = False) -> None:
    if not re.fullmatch(r"app-\d+-\d+", app_id):
        raise ValueError("Expected a standalone Spark application ID")
    result = await session.call_tool("list_stages", {"app_id": app_id})
    if result.is_error:
        raise RuntimeError(str(result.content)[:500])
    if result.structured_content:
        stages = result.structured_content["result"]
    else:
        stages = []
        for block in result.content:
            if block.type != "text":
                raise ValueError("Expected JSON stage data")
            value = json.loads(block.text)
            stages.extend(value if isinstance(value, list) else [value])
    rows = await asyncio.to_thread(native, app_id, "/stages?withSummaries=true&quantiles=0.5,0.99")

    def index(rows: list[dict]) -> dict:
        values = {}
        for row in rows:
            key = (
                row.get("stageId", row.get("stage_id")),
                row.get("attemptId", row.get("attempt_id")),
            )
            spill = row.get("diskBytesSpilled", row.get("disk_bytes_spilled"))
            if None in key or key in values or spill is None:
                raise ValueError(f"Missing or duplicate stage data: {key}, spill={spill}")
            values[key] = spill
        return values

    attempts = index(rows)
    if not attempts or index(stages) != attempts:
        raise ValueError(f"Stage spill disagreement for {app_id}")
    if capture:
        application = await asyncio.to_thread(native, app_id)
        plans = await asyncio.to_thread(native, app_id, "/sql")
        print(json.dumps({"application": application, "stages": rows, "mcp": stages, "sql": plans}))
        return
    folder = Path(".spillway/history") / app_id
    folder.mkdir(parents=True, exist_ok=True)
    for source, data in (("mcp", stages), ("rest", rows)):
        (folder / f"{source}.json").write_text(json.dumps(data, indent=2))
    print(f"{app_id}: {len(attempts)} stage records, {sum(attempts.values()):,} disk spill bytes")


async def check() -> None:
    home = Path(".spillway/mcp-home").resolve()
    home.mkdir(parents=True, exist_ok=True)
    params = StdioServerParameters(
        command=str(Path(sys.executable).with_name("spark-mcp")),
        cwd=str(home),
        env={
            "HOME": str(home),
            "AWS_CONFIG_FILE": os.devnull,
            "AWS_SHARED_CREDENTIALS_FILE": os.devnull,
            "AWS_EC2_METADATA_DISABLED": "true",
            "SHS_MCP__TRANSPORT": "stdio",
            "SHS_SERVERS__LOCAL__URL": "http://127.0.0.1:18080",
        },
    )
    async with (
        asyncio.timeout(30),
        stdio_client(params) as (reader, writer),
        ClientSession(reader, writer) as session,
    ):
        await session.initialize()
        tools = await session.list_tools()
        if any(tool.name.startswith("aws_") for tool in tools.tools):
            raise RuntimeError("Unexpected AWS tools in local environment")
        result = await session.call_tool("list_applications", {})
        if result.is_error:
            raise RuntimeError(str(result.content))
        if len(sys.argv) == 1:
            print(result.content)
        if len(sys.argv) == 3 and sys.argv[1] == "--capture":
            await verify_stages(session, sys.argv[2], capture=True)
            return
        for app_id in sys.argv[1:]:
            await verify_stages(session, app_id)


if __name__ == "__main__":
    asyncio.run(check())
