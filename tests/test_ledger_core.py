import pytest

from toolledger.ledger import InProgress, Ledger, NeedsReview, NoEffect, make_op_id


class Counter:
    def __init__(self):
        self.calls = 0

    def charge(self, amount):
        self.calls += 1
        return {"charged": amount, "n": self.calls}


@pytest.fixture()
def ledger(tmp_path):
    return Ledger(str(tmp_path / "ledger.db"))


def test_first_call_runs_the_tool(ledger):
    c = Counter()
    out = ledger.run("run1", "charge", {"amount": 500}, c.charge)
    assert c.calls == 1 and out.result == {"charged": 500, "n": 1} and not out.replayed


def test_repeating_the_same_call_replays_the_stored_result_without_running_again(ledger):
    c = Counter()
    first = ledger.run("run1", "charge", {"amount": 500}, c.charge)
    again = ledger.run("run1", "charge", {"amount": 500}, c.charge)
    assert c.calls == 1 and again.replayed and again.result == first.result


def test_result_survives_a_new_process(tmp_path):
    path = str(tmp_path / "l.db")
    c = Counter()
    Ledger(path).run("run1", "charge", {"amount": 5}, c.charge)
    Ledger(path).run("run1", "charge", {"amount": 5}, c.charge)       # a fresh object, same file
    assert c.calls == 1


def test_different_arguments_runs_or_steps_are_different_operations(ledger):
    c = Counter()
    ledger.run("run1", "charge", {"amount": 500}, c.charge)
    ledger.run("run1", "charge", {"amount": 600}, c.charge)
    ledger.run("run2", "charge", {"amount": 500}, c.charge)
    ledger.run("run1", "charge", {"amount": 500}, c.charge, step="second payment")   # deliberate repeat
    assert c.calls == 4
    assert make_op_id("r", "t", {"a": 1, "b": 2}) == make_op_id("r", "t", {"b": 2, "a": 1})   # key order does not matter


def test_key_is_passed_to_the_tool_when_asked(ledger):
    seen = []
    out = ledger.run("run1", "charge", {"amount": 1}, lambda amount, idempotency_key: seen.append(idempotency_key), pass_key=True)
    assert seen == [out.op_id]


def test_call_while_another_worker_is_running_is_refused(tmp_path):
    ledger = Ledger(str(tmp_path / "l.db"))

    def slow(amount):
        with pytest.raises(InProgress):                                   # a second caller arrives mid-call
            ledger.run("run1", "charge", {"amount": 1}, lambda amount: None)
        return "ok"

    assert ledger.run("run1", "charge", {"amount": 1}, slow).result == "ok"


def test_no_effect_failure_can_be_retried_and_runs_again(ledger):
    attempts = []

    def flaky(amount):
        attempts.append(1)
        if len(attempts) == 1:
            raise NoEffect("card declined before anything happened")
        return "done"

    with pytest.raises(NoEffect):
        ledger.run("run1", "charge", {"amount": 1}, flaky)
    out = ledger.run("run1", "charge", {"amount": 1}, flaky)
    assert out.result == "done" and len(attempts) == 2 and out.attempts == 2


def test_unexpected_error_leaves_outcome_unknown_so_it_is_held_not_rerun(ledger):
    c = Counter()

    def times_out(amount):
        c.calls += 1
        raise TimeoutError("connection lost after sending")           # the charge may or may not have happened

    with pytest.raises(TimeoutError):
        ledger.run("run1", "charge", {"amount": 1}, times_out)
    with pytest.raises(NeedsReview):                                   # we do not blindly retry
        ledger.run("run1", "charge", {"amount": 1}, times_out)
    assert c.calls == 1
