"""Crash test: several agent workers pay for orders while processes are killed at the worst moments.

    python -m toolledger.chaos run --ops 100 --workers 3 --crash 0.08

Each worker is a real OS process killed with os._exit (no cleanup, like `kill -9`) at random points:
before the charge, right after the charge (before the agent notes it), and after the ledger records it.
A supervisor restarts killed workers. At the end we count what the customers were really charged.
"""
import argparse
import json
import os
import random
import sqlite3
import subprocess
import sys
import tempfile
import threading
import time
from pathlib import Path

from .downstream import PaymentService
from .ledger import InProgress, Ledger, NeedsReview

ROOT = Path(__file__).resolve().parent.parent
MODES = ("naive", "ledger", "ledger+reconcile", "ledger+idempotent")


class Progress:
    """The agent's own to-do list, shared by all workers: which orders are finished or held."""
    def __init__(self, path):
        self.path = path
        with self._db() as db:
            db.execute("pragma journal_mode=wal")
            db.execute("create table if not exists done (op integer primary key, status text)")

    def _db(self):
        return sqlite3.connect(self.path, timeout=30, isolation_level=None)

    def is_done(self, op):
        with self._db() as db:
            return db.execute("select 1 from done where op=?", (op,)).fetchone() is not None

    def mark(self, op, status):
        with self._db() as db:
            db.execute("insert or ignore into done values (?,?)", (op, status))

    def statuses(self):
        with self._db() as db:
            return dict(db.execute("select op, status from done").fetchall())


def worker(a):
    rng = random.Random(f"{a.seed}-{a.worker}-{a.restart}")
    kill = lambda: rng.random() < a.crash and os._exit(137)          # hard kill: nothing is cleaned up
    pay, progress = PaymentService(a.payments), Progress(a.progress)
    ledger = Ledger(a.ledger, lease_seconds=a.lease)
    dedupe = a.mode == "ledger+idempotent"

    def charge(order, amount, idempotency_key=None):
        kill()                                                         # dies BEFORE the charge
        result = pay.charge(order, amount, idempotency_key, dedupe)
        kill()                                                         # dies AFTER the charge, before it is recorded
        return result

    for op in range(a.ops):
        if progress.is_done(op):
            continue
        args = {"order": op, "amount": 100 + op}
        if a.mode == "naive":
            charge(**args)
            kill()
            progress.mark(op, "done")
            continue
        while True:
            try:
                ledger.run("chaos", "charge", args, charge,
                           pass_key=a.mode == "ledger+reconcile",
                           idempotent=a.mode == "ledger+idempotent",
                           reconcile=(lambda ar, key: pay.find_by_key(key)) if a.mode == "ledger+reconcile" else None)
                kill()                                                 # dies AFTER the ledger recorded it
                progress.mark(op, "done")
                break
            except InProgress:
                time.sleep(0.05)                                       # another worker is on it
            except NeedsReview:
                progress.mark(op, "held")                              # a human must look at this one
                break


def run_mode(mode, ops=100, workers=3, crash=0.08, lease=0.4, seed=1) -> dict:
    tmp = tempfile.mkdtemp(prefix="chaos-")
    paths = {k: os.path.join(tmp, f"{k}.db") for k in ("ledger", "payments", "progress")}
    PaymentService(paths["payments"]), Progress(paths["progress"]), Ledger(paths["ledger"])
    kills = []

    def supervise(w):
        for restart in range(500):
            cmd = [sys.executable, "-m", "toolledger.chaos", "worker", "--mode", mode, "--ops", str(ops),
                   "--crash", str(crash), "--lease", str(lease), "--seed", str(seed), "--worker", str(w),
                   "--restart", str(restart), "--ledger", paths["ledger"], "--payments", paths["payments"],
                   "--progress", paths["progress"]]
            if subprocess.run(cmd, cwd=ROOT).returncode == 0:
                return
            kills.append(1)
            time.sleep(lease + 0.1)                                    # let the dead worker's lease run out
        raise RuntimeError("worker kept crashing")

    threads = [threading.Thread(target=supervise, args=(w,)) for w in range(workers)]
    started = time.time()
    [t.start() for t in threads]
    [t.join() for t in threads]
    per_order = PaymentService(paths["payments"]).charges_per_order()
    status = Progress(paths["progress"]).statuses()
    held = [o for o, s in status.items() if s == "held"]
    return {
        "mode": mode, "orders": ops, "workers": workers, "processes_killed": len(kills),
        "charges_made": sum(per_order.values()),
        "customers_charged_twice": sum(1 for c in per_order.values() if c > 1),
        "extra_charges": sum(c - 1 for c in per_order.values() if c > 1),
        "never_charged": sum(1 for o in range(ops) if o not in per_order and o not in held),
        "held_for_review": len(held), "seconds": round(time.time() - started, 1),
    }


if __name__ == "__main__":
    p = argparse.ArgumentParser()
    sub = p.add_subparsers(dest="cmd", required=True)
    r = sub.add_parser("run")
    r.add_argument("--ops", type=int, default=100)
    r.add_argument("--workers", type=int, default=3)
    r.add_argument("--crash", type=float, default=0.08)
    r.add_argument("--lease", type=float, default=0.4)
    r.add_argument("--modes", nargs="*", default=list(MODES))
    r.add_argument("--json", action="store_true")
    w = sub.add_parser("worker")
    for name, kind in [("mode", str), ("ops", int), ("crash", float), ("lease", float), ("seed", int), ("worker", int),
                       ("restart", int), ("ledger", str), ("payments", str), ("progress", str)]:
        w.add_argument(f"--{name}", type=kind, required=True)
    a = p.parse_args()
    if a.cmd == "worker":
        worker(a)
    else:
        rows = [run_mode(m, a.ops, a.workers, a.crash, a.lease) for m in a.modes]
        if a.json:
            print(json.dumps(rows))
        else:
            print(f"{a.ops} orders, {a.workers} workers each trying every order, workers killed at random\n")
            print(f"{'mode':20}{'killed':>8}{'charges':>9}{'charged twice':>15}{'never charged':>15}{'held for review':>17}")
            for x in rows:
                print(f"{x['mode']:20}{x['processes_killed']:>8}{x['charges_made']:>9}{x['customers_charged_twice']:>15}"
                      f"{x['never_charged']:>15}{x['held_for_review']:>17}")
