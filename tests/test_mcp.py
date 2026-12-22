import asyncio

import pytest
from mcp import Client
from mcp.server.mcpserver import MCPServer

from toolledger.ledger import Ledger, NeedsReview, make_op_id
from toolledger.mcp_adapter import ledgered_tool


def make_server(tmp_path, clock=None):
    ledger = Ledger(str(tmp_path / "l.db"), lease_seconds=30, clock=clock or __import__("time").time)
    server, calls = MCPServer("payments"), []

    @ledgered_tool(server, ledger)
    def charge(run_id: str, order: int, amount: int) -> dict:
        """Charge a customer for an order."""
        calls.append(order)
        return {"charge_id": len(calls), "order": order}

    return server, ledger, calls


async def call(server, name, args):
    async with Client(server) as client:
        return await client.call_tool(name, args)


def test_tool_keeps_its_schema_so_the_agent_sees_normal_arguments(tmp_path):
    server, _, _ = make_server(tmp_path)

    async def go():
        async with Client(server) as client:
            return (await client.list_tools()).tools

    (tool,) = asyncio.run(go())
    assert tool.name == "charge" and set(tool.input_schema["properties"]) == {"run_id", "order", "amount"}


def test_an_agent_retrying_the_same_call_charges_once(tmp_path):
    server, _, calls = make_server(tmp_path)
    args = {"run_id": "task-1", "order": 7, "amount": 500}
    first = asyncio.run(call(server, "charge", args))
    again = asyncio.run(call(server, "charge", args))        # a retry, even from a fresh MCP session
    assert calls == [7]
    assert str(first.content) == str(again.content) and not first.is_error and not again.is_error


def test_a_different_run_is_a_different_operation(tmp_path):
    server, _, calls = make_server(tmp_path)
    asyncio.run(call(server, "charge", {"run_id": "task-1", "order": 7, "amount": 500}))
    asyncio.run(call(server, "charge", {"run_id": "task-2", "order": 7, "amount": 500}))
    assert calls == [7, 7]


def test_a_held_operation_is_reported_to_the_agent_as_an_error_not_re_run(tmp_path):
    clock = [1000.0]
    server, ledger, calls = make_server(tmp_path, clock=lambda: clock[0])
    args = {"run_id": "task-1", "order": 7, "amount": 500}
    ledger._claim(make_op_id("task-1", "charge", {"run_id": "task-1", "order": 7, "amount": 500}),
                  "task-1", "charge", {"run_id": "task-1", "order": 7, "amount": 500}, "dead-worker")
    clock[0] += 31
    result = asyncio.run(call(server, "charge", args))
    assert result.is_error and calls == []
