from pipeline.transforms.scoring import (
    amount_points,
    country_points,
    is_alert,
    risk_level,
    score_transaction,
)


def make(amount, country):
    return {
        "transaction_id": "t1",
        "customer_id": "CUST100",
        "amount": amount,
        "country": country,
        "event_time": "2026-12-09T10:00:00+00:00",
    }


def test_amount_points_tiers():
    assert amount_points(1_500_000) == 70
    assert amount_points(600_000) == 50
    assert amount_points(200_000) == 20
    assert amount_points(50_000) == 0


def test_amount_boundaries_are_strictly_greater_than():
    assert amount_points(1_000_000) == 50
    assert amount_points(500_000) == 20
    assert amount_points(100_000) == 0


def test_country_points():
    assert country_points("IN") == 0
    assert country_points("UK") == 0
    assert country_points("NG") == 30


def test_risk_levels():
    assert risk_level(100) == "CRITICAL"
    assert risk_level(80) == "CRITICAL"
    assert risk_level(50) == "HIGH"
    assert risk_level(30) == "MEDIUM"
    assert risk_level(0) == "LOW"


def test_big_foreign_payment_is_critical():
    scored = score_transaction(make(1_200_000, "RU"))
    assert scored["fraud_score"] == 100
    assert scored["risk_level"] == "CRITICAL"
    assert scored["reasons"] == ["high_amount", "foreign_country"]
    assert is_alert(scored)


def test_small_domestic_payment_is_low():
    scored = score_transaction(make(5_000, "IN"))
    assert scored["fraud_score"] == 0
    assert scored["risk_level"] == "LOW"
    assert scored["reasons"] == []
    assert not is_alert(scored)


def test_scoring_does_not_modify_input():
    original = make(600_000, "US")
    score_transaction(original)
    assert "fraud_score" not in original
