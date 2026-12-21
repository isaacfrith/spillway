# /// script
# requires-python = ">=3.12,<3.13"
# dependencies = ["mcp-apache-spark-history-server==1.1.0", "mcp==2.4.0"]
# ///
"""Exercise the local History Server through Kubeflow's stdio transport."""

import asyncio
import os
import sys
from pathlib import Path

from mcp import ClientSession, StdioServerParameters
from mcp.client.stdio import stdio_client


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
        print(result.content)


if __name__ == "__main__":
    asyncio.run(check())
