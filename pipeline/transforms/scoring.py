"""Rule-based fraud scoring. Same rules as the Kafka version's fraud_engine.py."""

from datetime import datetime, timezone

import apache_beam as beam

from pipeline import config


def amount_points(amount):
    for limit, points in config.AMOUNT_RULES:
        if amount > limit:
            return points
    return 0


def country_points(country):
    if country in config.SAFE_COUNTRIES:
        return 0
    return config.FOREIGN_COUNTRY_POINTS


def risk_level(score):
    for minimum, level in config.RISK_LEVELS:
        if score >= minimum:
            return level
    return "LOW"


def score_transaction(record):
    """Return a new dict: the transaction plus its score, reasons and risk level."""
    reasons = []

    points_for_amount = amount_points(record["amount"])
    if points_for_amount > 0:
        reasons.append("high_amount")

    points_for_country = country_points(record["country"])
    if points_for_country > 0:
        reasons.append("foreign_country")

    score = points_for_amount + points_for_country

    scored = dict(record)
    scored["fraud_score"] = score
    scored["risk_level"] = risk_level(score)
    scored["reasons"] = reasons
    scored["processed_at"] = datetime.now(timezone.utc).isoformat()
    return scored


class ScoreTransactions(beam.PTransform):
    def expand(self, transactions):
        return transactions | "ApplyRules" >> beam.Map(score_transaction)


def is_alert(scored):
    """Transactions worth a human look: HIGH or CRITICAL."""
    return scored["risk_level"] in ("HIGH", "CRITICAL")
