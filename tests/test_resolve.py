import pytest

from toolledger.ledger import Ledger, NeedsReview, make_op_id


def held_ledger(tmp_path):
    clock = [1000.0]
    ledger = Ledger(str(tmp_path / "l.db"), lease_seconds=30, clock=lambda: clock[0])
    op_id = make_op_id("r", "charge", {"amount": 5})
    ledger._claim(op_id, "r", "charge", {"amount": 5}, owner="dead")
    clock[0] += 31
    with pytest.raises(NeedsReview):
        ledger.run("r", "charge", {"amount": 5}, lambda amount: "x")
    return ledger, op_id


def test_human_says_it_happened_so_the_agent_gets_a_replay(tmp_path):
    ledger, op_id = held_ledger(tmp_path)
    ledger.resolve(op_id, happened=True, result={"charge_id": 9})
    out = ledger.run("r", "charge", {"amount": 5}, lambda amount: pytest.fail("must not run"))
    assert out.replayed and out.result == {"charge_id": 9}


def test_human_says_it_did_not_happen_so_it_runs_again(tmp_path):
    ledger, op_id = held_ledger(tmp_path)
    ledger.resolve(op_id, happened=False)
    assert ledger.run("r", "charge", {"amount": 5}, lambda amount: "ran").result == "ran"


def test_only_held_operations_can_be_resolved(tmp_path):
    ledger = Ledger(str(tmp_path / "l.db"))
    ledger.run("r", "charge", {"amount": 5}, lambda amount: "ok")
    with pytest.raises(KeyError):
        ledger.resolve(ledger.all()[0]["op_id"], happened=False)
