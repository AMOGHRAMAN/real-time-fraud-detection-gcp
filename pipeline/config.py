"""All tunable numbers in one place, so the rules are easy to read and change."""

# ---- Rule-based scoring (same rules as the Kafka version) ----
AMOUNT_RULES = [
    # (amount greater than, points)  -- checked top to bottom, first match wins
    (1_000_000, 70),
    (500_000, 50),
    (100_000, 20),
]
SAFE_COUNTRIES = {"IN", "US", "UK"}
FOREIGN_COUNTRY_POINTS = 30

# Score -> risk level, checked top to bottom
RISK_LEVELS = [
    (80, "CRITICAL"),
    (50, "HIGH"),
    (30, "MEDIUM"),
    (0, "LOW"),
]

# ---- Validation ----
REQUIRED_FIELDS = ["transaction_id", "customer_id", "amount", "country", "event_time"]

# ---- Deduplication ----
# Pub/Sub delivers at least once, so the same transaction can arrive twice.
# Duplicates arriving within this many seconds of each other are dropped.
DEDUPE_WINDOW_SECONDS = 10

# ---- Velocity rule ----
# Flag a customer who makes VELOCITY_THRESHOLD or more transactions inside any
# VELOCITY_WINDOW_SECONDS window. A new window starts every VELOCITY_PERIOD_SECONDS.
VELOCITY_WINDOW_SECONDS = 60
VELOCITY_PERIOD_SECONDS = 10
VELOCITY_THRESHOLD = 5

# How late an event may arrive (after the watermark passes) and still be counted.
ALLOWED_LATENESS_SECONDS = 120
