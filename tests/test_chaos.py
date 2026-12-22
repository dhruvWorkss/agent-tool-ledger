"""End-to-end: real worker processes are killed at random while paying for orders."""
import pytest

from toolledger.chaos import run_mode

QUICK = dict(ops=20, workers=2, crash=0.15, lease=0.3, seed=7)


@pytest.mark.parametrize("mode", ["ledger", "ledger+reconcile", "ledger+idempotent"])
def test_the_ledger_never_charges_a_customer_twice(mode):
    r = run_mode(mode, **QUICK)
    assert r["processes_killed"] > 0                    # the test really did kill processes
    assert r["customers_charged_twice"] == 0
    assert r["never_charged"] == 0                      # nothing silently lost


@pytest.mark.parametrize("mode", ["ledger+reconcile", "ledger+idempotent"])
def test_with_downstream_cooperation_every_order_is_charged_exactly_once(mode):
    r = run_mode(mode, **QUICK)
    assert r["charges_made"] == QUICK["ops"] and r["held_for_review"] == 0
