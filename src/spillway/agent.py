"""Restricted stdio client for the local Spillway API."""

import argparse
import os
from uuid import UUID

import httpx
from mcp.server.mcpserver import MCPServer

from spillway.endpoint import api_url


async def call(run_id: UUID, action: str = "", body: dict | None = None) -> dict:
    url = f"{api_url()}/runs/{run_id}{action}"
    async with httpx.AsyncClient(trust_env=False, timeout=120) as client:
        response = await client.request("GET" if body is None else "POST", url, json=body)
    if response.is_error:
        raise ValueError(f"Spillway declined the request (HTTP {response.status_code})")
    return response.json()


def build_server(blind_run: UUID | None = None) -> MCPServer:
    server = MCPServer("Spillway")

    if blind_run is not None:

        @server.tool()
        async def observe() -> dict:
            """Read only the measured symptoms for the assigned evaluation run."""
            report = await call(blind_run, "/diagnosis")
            return {"evidence": report["evidence"]}

        return server

    @server.tool()
    async def inspect_run(run_id: UUID) -> dict:
        """Read execution status, effective settings and approval expiry for a known run."""
        run = await call(run_id)
        return {
            key: run[key]
            for key in (
                "id",
                "benchmark",
                "parent_id",
                "execution",
                "settings",
                "hypothesis",
                "prediction",
                "correctness",
                "metrics",
                "expires_at",
                "application_id",
            )
        }

    @server.tool()
    async def diagnose(run_id: UUID) -> dict:
        """Return observations, hypotheses, alternatives and eligible changes."""
        return await call(run_id, "/diagnosis")

    @server.tool()
    async def compare(run_id: UUID) -> dict:
        """Compare stored measurements with the parent and original baseline."""
        return await call(run_id, "/compare")

    @server.tool()
    async def propose(
        run_id: UUID, rule_id: str, hypothesis: str, spill_reduction_percent: int
    ) -> dict:
        """Create a proposal for one eligible rule. Human approval is a separate step."""
        return await call(
            run_id,
            "/suggestions",
            {
                "rule_id": rule_id,
                "hypothesis": hypothesis,
                "prediction": {"reduction_percent": spill_reduction_percent},
            },
        )

    @server.tool()
    async def queue_approved(run_id: UUID) -> dict:
        """Queue an explicitly approved run. A live worker can submit it immediately."""
        run = await call(run_id, "/queue", {})
        return {"id": run["id"], "execution": run["execution"]}

    return server


def main() -> None:
    parser = argparse.ArgumentParser(description="Serve the Spillway stdio tools")
    parser.add_argument("--blind-run", type=UUID, help="Expose evidence for one assigned run only")
    args = parser.parse_args()
    if os.getenv("SPILLWAY_OPERATOR_TOKEN"):
        parser.error("Start the agent client outside the operator environment")
    build_server(args.blind_run).run(transport="stdio")


if __name__ == "__main__":
    main()
