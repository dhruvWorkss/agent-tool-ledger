import pytest

from toolledger.ledger import InProgress, Ledger, LostLease, NeedsReview, make_op_id


class Clock:
    def __init__(self):
        self.now = 1000.0

    def __call__(self):
        return self.now


@pytest.fixture()
def clock():
    return Clock()


@pytest.fixture()
def ledger(tmp_path, clock):
    return Ledger(str(tmp_path / "l.db"), lease_seconds=30, clock=clock)


def die_mid_call(ledger, args, run_id="r", tool="charge"):
    """A worker claims the operation and is then killed (kill -9): nothing else is recorded."""
    op_id = make_op_id(run_id, tool, args)
    ledger._claim(op_id, run_id, tool, args, owner="dead-worker")
    return op_id


def test_crash_without_a_way_to_check_holds_the_operation_for_review(ledger, clock):
    calls = []
    die_mid_call(ledger, {"amount": 5})
    clock.now += 31                                                   # the lease runs out
    with pytest.raises(NeedsReview):
        ledger.run("r", "charge", {"amount": 5}, lambda amount: calls.append(1))
    assert calls == [] and ledger.all()[0]["state"] == "needs_review"
    with pytest.raises(NeedsReview):                                  # and it stays held
        ledger.run("r", "charge", {"amount": 5}, lambda amount: calls.append(1))


def test_reconcile_finds_the_earlier_charge_so_nothing_is_repeated(ledger, clock):
    calls = []
    die_mid_call(ledger, {"amount": 5})
    clock.now += 31
    out = ledger.run("r", "charge", {"amount": 5}, lambda amount: calls.append(1),
                     reconcile=lambda args, op_id: {"charge_id": 42})
    assert out.reconciled and out.result == {"charge_id": 42} and calls == []
    assert ledger.run("r", "charge", {"amount": 5}, lambda amount: calls.append(1)).replayed


def test_reconcile_confirms_nothing_happened_so_it_runs_once(ledger, clock):
    calls = []
    die_mid_call(ledger, {"amount": 5})
    clock.now += 31
    out = ledger.run("r", "charge", {"amount": 5}, lambda amount: calls.append(1) or "done",
                     reconcile=lambda args, op_id: None)
    assert out.result == "done" and calls == [1] and out.reconciled and out.attempts == 2


def test_reconcile_that_cannot_tell_holds_for_review(ledger, clock):
    die_mid_call(ledger, {"amount": 5})
    clock.now += 31

    def cannot_tell(args, op_id):
        raise ConnectionError("payment provider unreachable")

    with pytest.raises(NeedsReview):
        ledger.run("r", "charge", {"amount": 5}, lambda amount: "x", reconcile=cannot_tell)
    assert ledger.all()[0]["state"] == "needs_review"


def test_idempotent_tool_is_simply_run_again_with_the_same_key(ledger, clock):
    keys = []
    die_mid_call(ledger, {"amount": 5})
    clock.now += 31
    out = ledger.run("r", "charge", {"amount": 5}, lambda amount, idempotency_key: keys.append(idempotency_key) or "ok",
                     idempotent=True)
    assert out.result == "ok" and keys == [out.op_id]


def test_a_live_worker_is_never_taken_over(ledger, clock):
    die_mid_call(ledger, {"amount": 5})
    clock.now += 10                                                   # lease has NOT run out
    with pytest.raises(InProgress):
        ledger.run("r", "charge", {"amount": 5}, lambda amount: "x", reconcile=lambda a, o: None)


def test_two_recoverers_only_one_wins(tmp_path, clock):
    ledger = Ledger(str(tmp_path / "l.db"), lease_seconds=30, clock=clock)
    die_mid_call(ledger, {"amount": 5})
    clock.now += 31
    op_id = ledger.all()[0]["op_id"]
    assert ledger._take_over(op_id, "worker-a") == 2
    with pytest.raises(InProgress):
        ledger._take_over(op_id, "worker-b")


def test_a_worker_that_lost_its_lease_cannot_overwrite_the_result(ledger, clock):
    def slow_then_taken_over(amount):
        clock.now += 31                                               # we hang past our lease...
        op_id = ledger.all()[0]["op_id"]
        ledger._take_over(op_id, "someone-else")                      # ...and another worker takes over
        return "late"

    with pytest.raises(LostLease):
        ledger.run("r", "charge", {"amount": 5}, slow_then_taken_over)
