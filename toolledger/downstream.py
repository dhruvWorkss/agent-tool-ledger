"""A pretend payment service with real, countable side effects, used to test the ledger.

Every charge is a row in a database, so "was this customer charged twice?" has a hard answer.
"""
import sqlite3


class PaymentService:
    def __init__(self, path: str):
        self.path = path
        with self._db() as db:
            db.execute("pragma journal_mode=wal")
            db.execute("create table if not exists charges (id integer primary key autoincrement, "
                       "idem_key text, order_id integer, amount integer)")

    def _db(self):
        return sqlite3.connect(self.path, timeout=30, isolation_level=None)

    def charge(self, order: int, amount: int, idempotency_key: str | None = None, dedupe: bool = False) -> dict:
        """Charge a customer. With dedupe=True the service itself ignores a repeated key (like Stripe)."""
        db = self._db()
        try:
            db.execute("begin immediate")
            if dedupe and idempotency_key:
                row = db.execute("select id, amount from charges where idem_key=?", (idempotency_key,)).fetchone()
                if row:
                    db.execute("commit")
                    return {"charge_id": row[0], "amount": row[1]}
            cur = db.execute("insert into charges (idem_key, order_id, amount) values (?,?,?)",
                             (idempotency_key, order, amount))
            db.execute("commit")
            return {"charge_id": cur.lastrowid, "amount": amount}
        finally:
            db.close()

    def find_by_key(self, key: str) -> dict | None:
        """What `reconcile` uses: did a charge with this key ever happen?"""
        with self._db() as db:
            row = db.execute("select id, amount from charges where idem_key=?", (key,)).fetchone()
        return {"charge_id": row[0], "amount": row[1]} if row else None

    def charges_per_order(self) -> dict:
        with self._db() as db:
            return dict(db.execute("select order_id, count(*) from charges group by order_id").fetchall())
