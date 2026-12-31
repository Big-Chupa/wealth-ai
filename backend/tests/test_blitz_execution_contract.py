
import pytest

import follower_runner as follower


@pytest.mark.parametrize("value", [True, False, None, -1, 0, "0", "demo", "4.1", 5.0, "٥"])
def test_blitz_rejects_non_integer_identifiers(value):
    with pytest.raises(ValueError):
        follower._blitz_positive_integer(value, "balance_id")


def test_blitz_normalizes_verified_numeric_configuration():
    assert follower._blitz_positive_integer("6123456789", "balance_id") == 6123456789


@pytest.mark.parametrize("mode", ["read-only", "none", "", None])
def test_token_requires_explicit_read_write_scope(monkeypatch, mode):
    def broker_read(_client, method, args):
        assert method == "get_capabilities" and args == {}
        return {"mode": mode}

    monkeypatch.setattr(follower, "safe_mcp_call", broker_read)
    with pytest.raises(PermissionError, match="read-write"):
        follower._verify_training_order_scope(object())


def test_accept_known_token_scope_without_a_write_call(monkeypatch):
    def broker_read(_client, method, args):
        assert method == "get_capabilities" and args == {}
        return {"mode": "read-write"}

    monkeypatch.setattr(follower, "safe_mcp_call", broker_read)
    follower._verify_training_order_scope(object())


def test_canceled_blitz_settlement_keeps_confirmed_net_pnl(monkeypatch):
    def broker_read(_client, method, args):
        assert method == "get_trade_history"
        return {"history": [
            {"position_id": 12, "result": "win", "net_profit": 80},
            {"position_id": 25, "result": "canceled", "net_profit": -1.75, "profit": 20,
             "close_price": 1.04},
        ]}

    monkeypatch.setattr(follower, "safe_mcp_call", broker_read)
    assert follower._poll_trade_result(object(), "25") == {
        "outcome": "CANCELED", "profit": -1.75, "close_price": 1.04, "settled_ts": None,
    }
