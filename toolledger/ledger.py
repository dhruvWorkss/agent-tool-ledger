"""An execution ledger that stops an AI agent's tool calls from running twice.

Every call is recorded BEFORE it runs. A retry of the same operation gets the stored result instead
of running the tool again. If a worker dies mid-call we do not guess: we ask the downstream service
(`reconcile`), re-run only if that is declared safe, or hold the operation for a human.

States:  started -> succeeded
         started -> failed        (tool raised NoEffect: it changed nothing, so retrying is safe)
         started -> needs_review  (outcome unknown and nobody can tell us)
"""
import hashlib
import json
import sqlite3
import time
import uuid
from dataclasses import dataclass


class InProgress(Exception):
    """Another worker is running this operation right now."""


class NeedsReview(Exception):
    """The outcome is unknown and cannot be checked. A human must decide; we will not guess."""


class LostLease(Exception):
    """Our claim on the operation expired and another worker took over."""


class NoEffect(Exception):
    """Raise this from a tool to say: it failed and definitely changed nothing, so retrying is safe."""


@dataclass
class Outcome:
    result: object
    op_id: str
    replayed: bool = False      # True: stored result returned, the tool was not run again
    reconciled: bool = False    # True: we found the earlier effect by asking the downstream service
    attempts: int = 1


SCHEMA = """
create table if not exists ops (
  op_id text primary key, run_id text, tool text, args text, state text,
  owner text, lease_until real, attempts integer default 0, result text, error text,
  created real, updated real)
"""


def make_op_id(run_id: str, tool: str, args: dict, step: str = "") -> str:
    """Same run + same tool + same arguments + same step = the same operation."""
    canonical = json.dumps([run_id, tool, args, step], sort_keys=True, separators=(",", ":"), default=str)
    return hashlib.sha256(canonical.encode()).hexdigest()[:32]


class Ledger:
    def __init__(self, path: str, lease_seconds: float = 30.0, clock=time.time):
        self.path, self.lease, self.clock = path, lease_seconds, clock
        with self._db() as db:
            db.execute("pragma journal_mode=wal")
            db.execute(SCHEMA)

    def _db(self):
        db = sqlite3.connect(self.path, timeout=30, isolation_level=None)   # we manage transactions
        db.row_factory = sqlite3.Row
        return db

    # ---- the one public call -------------------------------------------------------------------
    def run(self, run_id: str, tool: str, args: dict, fn, *, step: str = "", pass_key: bool = False,
            reconcile=None, idempotent: bool = False) -> Outcome:
        """Run `fn(**args)` at most once for this operation, returning the stored result on repeats.

        pass_key    also hand the operation id to the tool as `idempotency_key`, so a downstream
                    service that supports keys can protect itself too.
        reconcile   `reconcile(args, op_id)` asks the downstream service whether an earlier, unrecorded
                    attempt took effect. Return its result if yes, None if it definitely did not, or
                    raise if it cannot tell. Used only after a worker died mid-call.
        idempotent  the downstream service itself de-duplicates by key, so re-running is always safe
                    (implies pass_key).
        """
        op_id = make_op_id(run_id, tool, args, step)
        owner = uuid.uuid4().hex
        pass_key = pass_key or idempotent
        action, row = self._claim(op_id, run_id, tool, args, owner)
        if action == "replay":
            return Outcome(json.loads(row["result"]), op_id, replayed=True, attempts=row["attempts"])
        reconciled = False
        if action == "recover":
            # An earlier worker died or hung and we do not know if its effect happened.
            attempts = self._take_over(op_id, owner)
            row = {"attempts": attempts}
            if reconcile is not None:
                try:
                    found = reconcile(args, op_id)
                except Exception:
                    self._mark_review(op_id)
                    raise NeedsReview(op_id)
                if found is not None:                 # the earlier attempt DID happen: record it, do not repeat it
                    self._settle(op_id, owner, "succeeded", result=json.dumps(found, default=str))
                    return Outcome(found, op_id, reconciled=True, attempts=attempts)
                reconciled = True                     # confirmed it did NOT happen: safe to run
            elif not idempotent:
                self._mark_review(op_id)
                raise NeedsReview(op_id)
        try:
            result = fn(**args, **({"idempotency_key": op_id} if pass_key else {}))
        except NoEffect as e:
            self._settle(op_id, owner, "failed", error=repr(e))
            raise
        except BaseException as e:
            self._expire_lease(op_id, owner, repr(e))   # outcome unknown: the next caller must check
            raise
        self._settle(op_id, owner, "succeeded", result=json.dumps(result, default=str))
        return Outcome(result, op_id, reconciled=reconciled, attempts=row["attempts"])

    # ---- internals -----------------------------------------------------------------------------
    def _claim(self, op_id, run_id, tool, args, owner):
        now = self.clock()
        db = self._db()
        try:
            db.execute("begin immediate")
            row = db.execute("select * from ops where op_id=?", (op_id,)).fetchone()
            if row is None:
                db.execute("insert into ops values (?,?,?,?,?,?,?,?,?,?,?,?)",
                           (op_id, run_id, tool, json.dumps(args, sort_keys=True, default=str), "started",
                            owner, now + self.lease, 1, None, None, now, now))
                db.execute("commit")
                return "execute", {"attempts": 1}
            if row["state"] == "succeeded":
                db.execute("commit")
                return "replay", row
            if row["state"] == "needs_review":
                db.execute("commit")
                raise NeedsReview(op_id)
            if row["state"] == "failed":      # the tool said it changed nothing, so run it again
                db.execute("update ops set state='started', owner=?, lease_until=?, attempts=attempts+1, updated=? where op_id=?",
                           (owner, now + self.lease, now, op_id))
                db.execute("commit")
                return "execute", {"attempts": row["attempts"] + 1}
            # state == started
            if row["lease_until"] > now:
                db.execute("commit")
                raise InProgress(op_id)
            db.execute("commit")
            return "recover", row
        except BaseException:
            if db.in_transaction:
                db.execute("rollback")
            raise
        finally:
            db.close()

    def _take_over(self, op_id, owner) -> int:
        """Atomically claim an operation whose lease ran out. Only one worker can win."""
        now = self.clock()
        with self._db() as db:
            cur = db.execute("update ops set owner=?, lease_until=?, attempts=attempts+1, updated=? "
                             "where op_id=? and state='started' and lease_until<=?",
                             (owner, now + self.lease, now, op_id, now))
            if cur.rowcount != 1:
                raise InProgress(op_id)               # someone else recovered it first
            return db.execute("select attempts from ops where op_id=?", (op_id,)).fetchone()["attempts"]

    def _mark_review(self, op_id):
        with self._db() as db:
            db.execute("update ops set state='needs_review', updated=? where op_id=?", (self.clock(), op_id))

    def _settle(self, op_id, owner, state, result=None, error=None):
        with self._db() as db:
            cur = db.execute("update ops set state=?, result=?, error=?, updated=? where op_id=? and owner=? and state='started'",
                             (state, result, error, self.clock(), op_id, owner))
            if cur.rowcount != 1:
                raise LostLease(op_id)

    def _expire_lease(self, op_id, owner, error):
        with self._db() as db:
            db.execute("update ops set lease_until=0, error=?, updated=? where op_id=? and owner=? and state='started'",
                       (error, self.clock(), op_id, owner))

    def resolve(self, op_id: str, happened: bool, result=None):
        """A human settles an operation held for review.

        happened=True   the effect did occur: store `result`; the agent will get it as a replay.
        happened=False  it did not occur: mark it failed so the next attempt runs it again.
        """
        with self._db() as db:
            state, res = ("succeeded", json.dumps(result, default=str)) if happened else ("failed", None)
            cur = db.execute("update ops set state=?, result=?, updated=? where op_id=? and state='needs_review'",
                             (state, res, self.clock(), op_id))
            if cur.rowcount != 1:
                raise KeyError(f"{op_id} is not waiting for review")

    def get(self, op_id: str):
        with self._db() as db:
            row = db.execute("select * from ops where op_id=?", (op_id,)).fetchone()
            return dict(row) if row else None

    def all(self):
        with self._db() as db:
            return [dict(r) for r in db.execute("select * from ops order by created, op_id")]
