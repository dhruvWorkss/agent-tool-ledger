# Tool ledger: AI agent tool calls that never run twice

When an AI agent's request times out, it retries. If the first attempt actually went through, the customer is charged twice, the email is sent twice, the order ships twice. This is a small, tested reference implementation of a **ledger that sits in front of an agent's tools** and stops that.

## The idea

Record every operation **before** running it:

```python
ledger = Ledger("ledger.db")
ledger.run("task-42", "charge", {"order": 7, "amount": 500}, charge_fn)   # runs charge_fn once
ledger.run("task-42", "charge", {"order": 7, "amount": 500}, charge_fn)   # retry: stored result, charge_fn NOT called
```

An operation is identified by *run id + tool + arguments (+ optional step)*. Same operation, same result, no second side effect.

## What happens when a worker dies mid-call

If a process is killed after the charge but before it writes down the result, **nobody can know** whether the charge happened. A ledger cannot fix that on its own (true exactly-once across a network is impossible), so it never guesses:

| The tool provides | Result after a crash |
|---|---|
| Nothing | The operation is **held for human review** (`needs_review`). Never retried blindly. |
| `reconcile(args, op_id)`: "did a charge with this key happen?" | The ledger asks the downstream service. Found: recorded, not repeated. Not found: safely run. |
| `idempotent=True`: the downstream service de-duplicates by key (like Stripe) | Safe to run again with the same key. |

Other rules, all tested: a worker whose lease expired cannot overwrite a newer result (fencing); a tool can raise `NoEffect` to say "failed, changed nothing, retry is safe"; only one recovering worker can take over a stuck operation.

## Crash test results

Real OS processes are killed with `os._exit` (no cleanup, like `kill -9`) before the charge, right after it, and after the ledger records it. Three workers each try all 100 orders, and a supervisor restarts the dead ones. Afterwards we count the charges in the payment database.

| Mode | Processes killed | Charges made | Customers charged twice | Never charged | Held for review |
|---|---|---|---|---|---|
| Naive retry | 43 | 145 | **35** | 0 | 0 |
| Ledger alone | 35 | 89 | **0** | 0 | 18 |
| Ledger + reconcile | 37 | 100 | **0** | 0 | 0 |
| Ledger + idempotent downstream | 41 | 100 | **0** | 0 | 0 |

The ledger alone is safe but conservative: where it cannot tell what happened, it holds the order for a person. Give it a way to check (or a downstream that de-duplicates) and nothing is held. Raw numbers: `results/chaos.json`. Reproduce: `python -m toolledger.chaos run --ops 100 --workers 3 --crash 0.08`.

## Use it with MCP

```python
server = MCPServer("payments")

@ledgered_tool(server, ledger)
def charge(run_id: str, order: int, amount: int) -> dict:
    ...
```

The tool keeps its normal schema; the agent supplies a stable `run_id`. Tested with a real in-memory MCP client and server (MCP Python SDK 2.x). A held operation is returned to the agent as a tool error.

## Dashboard

`LEDGER_PATH=ledger.db python -m uvicorn toolledger.api:app` shows live operations, the crash-test table, and lets a person settle held operations ("it happened" / "it did not"). Settling needs `X-Admin-Token` when `ADMIN_TOKEN` is set. I have not deployed it publicly, and I have not viewed the page in a browser (its API and page serving are tested).

## Limits, stated plainly

- **Not a new idea.** Idempotency keys, durable-execution frameworks (Temporal, Inngest) and a few small libraries already cover parts of this. This is a compact reference implementation with a crash test, not a replacement for them.
- The ledger is **one SQLite file**: correct for one host, not a distributed ledger. A Postgres backend would be the next step.
- Identical calls (same run id, tool and arguments) count as the same operation. To repeat on purpose, pass a different `step`.
- Results must be JSON-serialisable. The crash test uses a pretend payment service, not a real gateway.
- Lease time needs tuning to your slowest tool: too short and a slow worker is treated as dead.

## Run it

```bash
python -m venv .venv && .venv/Scripts/pip install -r requirements.txt     # Windows
.venv/Scripts/python -m pytest -q                                         # 30 tests (the chaos tests take ~20 s)
```
