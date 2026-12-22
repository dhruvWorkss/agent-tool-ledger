"""Put the ledger in front of MCP tools.

    server = MCPServer("payments")
    ledger = Ledger("ledger.db")

    @ledgered_tool(server, ledger)
    def charge(run_id: str, order: int, amount: int) -> dict: ...

The tool keeps its normal name and schema. The agent passes a stable `run_id` (for example its
conversation or task id); calling the tool again with the same run_id and arguments returns the
stored result instead of charging again. Use `step` in the arguments to make a deliberate repeat.
"""
import functools
import inspect

from .ledger import Ledger


def ledgered_tool(server, ledger: Ledger, *, reconcile=None, idempotent: bool = False, pass_key: bool = False):
    def decorate(fn):
        sig = inspect.signature(fn)

        @functools.wraps(fn)                      # keeps the name, docs and parameter schema the agent sees
        def wrapper(*args, **kwargs):
            bound = sig.bind(*args, **kwargs)
            bound.apply_defaults()
            call_args = dict(bound.arguments)
            run_id = str(call_args.get("run_id", "default"))
            step = str(call_args.get("step", ""))
            return ledger.run(run_id, fn.__name__, call_args, fn, step=step, pass_key=pass_key,
                              reconcile=reconcile, idempotent=idempotent).result

        server.tool()(wrapper)
        return wrapper

    return decorate
