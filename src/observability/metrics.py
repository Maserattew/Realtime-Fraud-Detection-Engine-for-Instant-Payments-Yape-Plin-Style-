from prometheus_client import Counter, Histogram

TRANSACTIONS_PROCESSED = Counter(
    "fraud_transactions_processed_total",
    "Transactions processed by outcome",
    ["outcome"],
)
DECISIONS_EMITTED = Counter(
    "fraud_decisions_emitted_total",
    "Fraud decisions published by decision type",
    ["decision"],
)
RISK_SCORE = Histogram(
    "fraud_risk_score",
    "Distribution of emitted fraud risk scores",
    buckets=(0, 10, 20, 30, 40, 50, 60, 70, 80, 90, 100),
)
PROCESSING_LATENCY = Histogram(
    "fraud_processing_latency_seconds",
    "Time spent handling a transaction in the processor",
    buckets=(0.001, 0.0025, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5),
)
