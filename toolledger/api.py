"""A small HTTP view of the ledger, plus the dashboard page.

    LEDGER_PATH=ledger.db python -m uvicorn toolledger.api:app
Resolving a held operation needs the X-Admin-Token header when ADMIN_TOKEN is set.
"""
import json
import os
from pathlib import Path

from fastapi import FastAPI, Header, HTTPException
from fastapi.staticfiles import StaticFiles
from pydantic import BaseModel

from .ledger import Ledger

ROOT = Path(__file__).resolve().parent.parent
app = FastAPI(title="Tool ledger")
ledger = Ledger(os.getenv("LEDGER_PATH", str(ROOT / "ledger.db")))


class Resolution(BaseModel):
    happened: bool
    result: dict | list | str | int | float | None = None


def _admin(token: str):
    wanted = os.getenv("ADMIN_TOKEN", "")
    if wanted and token != wanted:
        raise HTTPException(401, "Admin token required")


@app.get("/api/ops")
def ops():
    rows = ledger.all()
    counts = {}
    for r in rows:
        counts[r["state"]] = counts.get(r["state"], 0) + 1
    return {"counts": counts, "ops": [{k: r[k] for k in ("op_id", "run_id", "tool", "args", "state", "attempts",
                                                          "result", "error", "updated")} for r in rows[-300:]]}


@app.post("/api/ops/{op_id}/resolve")
def resolve(op_id: str, body: Resolution, x_admin_token: str = Header(default="")):
    _admin(x_admin_token)
    try:
        ledger.resolve(op_id, body.happened, body.result)
    except KeyError:
        raise HTTPException(409, "That operation is not waiting for review")
    return {"ok": True}


@app.get("/api/chaos")
def chaos_results():
    path = ROOT / "results" / "chaos.json"
    return json.loads(path.read_text()) if path.exists() else []


app.mount("/", StaticFiles(directory=ROOT / "site", html=True), name="site")
