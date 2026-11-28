from __future__ import annotations

import os
from pathlib import Path

import duckdb
import streamlit as st

DEFAULT_PARQUET_PATH = Path("data/warehouse/decisions")


def load_decisions(parquet_path: Path):
    files = sorted(parquet_path.glob("event_date=*/*.parquet"))
    if not files:
        return None
    connection = duckdb.connect(":memory:")
    try:
        return connection.execute(
            """
            SELECT tx_id,
                   event_date,
                   json_extract_string(event_json, '$.sender_id') AS sender_id,
                   json_extract_string(event_json, '$.receiver_id') AS receiver_id,
                   CAST(json_extract_string(decision_json, '$.risk_score') AS DOUBLE)
                       AS risk_score,
                   json_extract_string(decision_json, '$.decision') AS decision,
                   json_extract_string(decision_json, '$.reason_codes') AS reason_codes,
                   processing_time_utc,
                   processing_latency_ms,
                   is_fraud,
                   fraud_pattern
            FROM read_parquet(?, hive_partitioning = true)
            ORDER BY processing_time_utc DESC
            """,
            [[str(path) for path in files]],
        ).fetchdf()
    finally:
        connection.close()


def main() -> None:
    st.set_page_config(
        page_title="Fraud Detection Engine",
        page_icon="🛡️",
        layout="wide",
    )
    st.title("Motor de detección de fraude")
    st.caption("Decisiones explicables y alertas históricas del flujo de pagos.")

    parquet_path = Path(os.getenv("PARQUET_PATH", str(DEFAULT_PARQUET_PATH)))
    decisions = load_decisions(parquet_path)
    if decisions is None or decisions.empty:
        st.info(
            "Todavía no hay decisiones archivadas. Inicia el processor y el "
            "sink, y publica transacciones."
        )
        return

    total = len(decisions)
    blocked = int((decisions["decision"] == "BLOCK").sum())
    challenged = int((decisions["decision"] == "CHALLENGE").sum())
    average_score = float(decisions["risk_score"].mean())
    first, second, third, fourth = st.columns(4)
    first.metric("Decisiones archivadas", f"{total:,}")
    second.metric("Bloqueadas", f"{blocked:,}")
    third.metric("En desafío", f"{challenged:,}")
    fourth.metric("Score medio", f"{average_score:.1f}")

    st.subheader("Distribución de scores")
    score_chart = decisions[["risk_score"]].copy()
    score_chart["score_bucket"] = (score_chart["risk_score"] // 10 * 10).astype(int)
    st.bar_chart(score_chart.groupby("score_bucket").size())

    alerts = decisions[decisions["decision"] != "APPROVE"]
    st.subheader("Alertas recientes")
    st.dataframe(
        alerts[
            [
                "tx_id",
                "sender_id",
                "receiver_id",
                "risk_score",
                "decision",
                "reason_codes",
                "processing_latency_ms",
                "is_fraud",
                "fraud_pattern",
            ]
        ].head(100),
        use_container_width=True,
        hide_index=True,
    )

    blocked_options = decisions.loc[
        decisions["decision"] == "BLOCK", "tx_id"
    ].tolist()
    if blocked_options:
        st.subheader("Detalle de transacción bloqueada")
        selected_tx = st.selectbox("Transacción", blocked_options)
        st.json(
            decisions.loc[decisions["tx_id"] == selected_tx]
            .iloc[0]
            .to_dict()
        )


if __name__ == "__main__":
    main()
