from __future__ import annotations

import argparse
import json
import logging
import os
import signal
import threading
from datetime import UTC, datetime
from time import perf_counter
from typing import Any

from kafka import KafkaConsumer, KafkaProducer
from kafka.admin import KafkaAdminClient, NewTopic
from kafka.errors import TopicAlreadyExistsError
from prometheus_client import start_http_server
from pydantic import ValidationError
from redis import Redis

from src.observability.metrics import (
    DECISIONS_EMITTED,
    PROCESSING_LATENCY,
    RISK_SCORE,
    TRANSACTIONS_PROCESSED,
)
from src.schemas import TransactionEvent
from src.scoring import FraudScorer
from src.state import ApplyStatus, RedisSlidingWindowState

LOGGER = logging.getLogger("fraud.streaming")


class KafkaTransactionProcessor:
    def __init__(
        self,
        bootstrap_servers: str,
        redis_url: str,
        input_topic: str = "transactions.raw",
        error_topic: str = "transactions.errors",
        consumer_group: str = "fraud-state-processor",
        redis_prefix: str = "fraud",
        allowed_lateness_seconds: int = 300,
        consumer: Any | None = None,
        producer: Any | None = None,
        state: RedisSlidingWindowState | None = None,
        scorer: FraudScorer | None = None,
        decisions_topic: str = "transactions.decisions",
        metrics_port: int | None = None,
    ) -> None:
        servers = bootstrap_servers.split(",")
        self.input_topic = input_topic
        self.error_topic = error_topic
        self.decisions_topic = decisions_topic
        self.metrics_port = metrics_port
        self.consumer = consumer or KafkaConsumer(
            input_topic,
            bootstrap_servers=servers,
            group_id=consumer_group,
            enable_auto_commit=False,
            auto_offset_reset="earliest",
            max_poll_records=1,
        )
        self.producer = producer or KafkaProducer(
            bootstrap_servers=servers,
            acks="all",
            retries=10,
            max_in_flight_requests_per_connection=1,
        )
        redis_client = Redis.from_url(
            redis_url, encoding="utf-8", decode_responses=True
        )
        redis_client.ping()
        self.state = state or RedisSlidingWindowState(
            redis_client,
            key_prefix=redis_prefix,
            allowed_lateness_seconds=allowed_lateness_seconds,
        )
        self.scorer = scorer or FraudScorer()
        self._stopping = threading.Event()
        self._metrics_started = False

    def ensure_topics(self, bootstrap_servers: str, partitions: int = 1) -> None:
        admin = KafkaAdminClient(bootstrap_servers=bootstrap_servers.split(","))
        try:
            existing = set(admin.list_topics())
            required = {
                topic
                for topic in (self.input_topic, self.error_topic, self.decisions_topic)
                if topic not in existing
            }
            if required:
                try:
                    admin.create_topics(
                        [
                            NewTopic(
                                name=topic,
                                num_partitions=partitions,
                                replication_factor=1,
                            )
                            for topic in sorted(required)
                        ]
                    )
                except TopicAlreadyExistsError:
                    pass
        finally:
            admin.close()

    def process_message(
        self,
        key: bytes | None,
        value: bytes | None,
        topic: str,
        partition: int,
        offset: int,
    ) -> ApplyStatus | None:
        started = perf_counter()
        try:
            if value is None:
                raise ValueError("Kafka message value is empty")
            payload = json.loads(value.decode("utf-8"))
            if not isinstance(payload, dict):
                raise TypeError("Kafka message must contain a JSON object")
            event = TransactionEvent.model_validate(payload)
        except (
            UnicodeDecodeError,
            json.JSONDecodeError,
            ValidationError,
            TypeError,
            ValueError,
        ) as exc:
            self._publish_error(
                key=key,
                topic=topic,
                partition=partition,
                offset=offset,
                raw_value="" if value is None else value.decode("utf-8", errors="replace"),
                error_type="invalid_transaction",
                error=str(exc),
            )
            LOGGER.warning(
                "Rejected invalid transaction at %s[%d] offset %d: %s",
                topic,
                partition,
                offset,
                exc,
            )
            TRANSACTIONS_PROCESSED.labels(outcome="invalid").inc()
            PROCESSING_LATENCY.observe(perf_counter() - started)
            return None

        prior_decision = self.state.get_decision_payload(event.tx_id)
        if prior_decision is not None:
            self._publish_decision(event, prior_decision)
            TRANSACTIONS_PROCESSED.labels(outcome="duplicate").inc()
            PROCESSING_LATENCY.observe(perf_counter() - started)
            return ApplyStatus.DUPLICATE

        sender_snapshot = self.state.get_user_snapshot(event.sender_id, event.timestamp_utc)
        receiver_snapshot = self.state.get_user_snapshot(event.receiver_id, event.timestamp_utc)
        sender_metrics = self.state.preview_metrics(
            event.sender_id,
            event.timestamp_utc,
            direction="outgoing",
            amount_pen=event.amount_pen,
            counterparty_id=event.receiver_id,
        )
        receiver_metrics = self.state.preview_metrics(
            event.receiver_id,
            event.timestamp_utc,
            direction="incoming",
            amount_pen=event.amount_pen,
            counterparty_id=event.sender_id,
        )
        scoring_result = self.scorer.evaluate(
            event,
            self.state,
            sender_snapshot,
            receiver_snapshot,
            sender_metrics,
            receiver_metrics,
        )
        processing_time = datetime.now(UTC)
        envelope = {
            "transaction": event.model_dump(mode="json"),
            "decision": scoring_result.decision.model_dump(mode="json"),
            "processing_time_utc": processing_time.isoformat(),
            "processing_latency_ms": round((perf_counter() - started) * 1000, 3),
        }
        envelope_json = json.dumps(envelope, separators=(",", ":"), ensure_ascii=False)
        result = self.state.apply_event(
            event, decision_payload=envelope_json, include_metrics=False
        )
        if result.status is ApplyStatus.TOO_LATE:
            self._publish_error(
                key=key,
                topic=topic,
                partition=partition,
                offset=offset,
                raw_value=json.dumps(payload, separators=(",", ":")),
                error_type="event_too_late",
                error=(
                    "timestamp_utc is older than the account watermark by more "
                    "than the configured allowed lateness"
                ),
            )
            LOGGER.warning(
                "Rejected late transaction %s from %s[%d] offset %d",
                event.tx_id,
                topic,
                partition,
                offset,
            )
            TRANSACTIONS_PROCESSED.labels(outcome="too_late").inc()
        elif result.status is ApplyStatus.DUPLICATE:
            if result.decision_payload:
                self._publish_decision(event, result.decision_payload)
                DECISIONS_EMITTED.labels(
                    decision=json.loads(result.decision_payload)["decision"]["decision"]
                ).inc()
            TRANSACTIONS_PROCESSED.labels(outcome="duplicate").inc()
            LOGGER.info("Ignored duplicate transaction %s", event.tx_id)
        else:
            if result.decision_payload is None:
                raise RuntimeError(f"Missing decision outbox for transaction {event.tx_id}")
            self._publish_decision(event, result.decision_payload)
            DECISIONS_EMITTED.labels(
                decision=scoring_result.decision.decision.value
            ).inc()
            RISK_SCORE.observe(scoring_result.decision.risk_score)
            TRANSACTIONS_PROCESSED.labels(outcome="applied").inc()
            LOGGER.debug(
                "Applied transaction %s with score %.1f and decision %s",
                event.tx_id,
                scoring_result.decision.risk_score,
                scoring_result.decision.decision.value,
            )
        PROCESSING_LATENCY.observe(perf_counter() - started)
        return result.status

    def run(self) -> None:
        if self.metrics_port is not None and not self._metrics_started:
            start_http_server(self.metrics_port)
            self._metrics_started = True
        LOGGER.info(
            "Consuming %s; decisions go to %s; invalid and late events go to %s",
            self.input_topic,
            self.decisions_topic,
            self.error_topic,
        )
        try:
            while not self._stopping.is_set():
                batches = self.consumer.poll(timeout_ms=1000, max_records=1)
                for topic_partition, messages in batches.items():
                    for message in messages:
                        self.process_message(
                            key=message.key,
                            value=message.value,
                            topic=topic_partition.topic,
                            partition=topic_partition.partition,
                            offset=message.offset,
                        )
                        self.consumer.commit()
        finally:
            self.close()

    def stop(self, *_: object) -> None:
        self._stopping.set()

    def close(self) -> None:
        self.consumer.close()
        self.producer.close()

    def _publish_error(
        self,
        key: bytes | None,
        topic: str,
        partition: int,
        offset: int,
        raw_value: str,
        error_type: str,
        error: str,
    ) -> None:
        error_record = {
            "source_topic": topic,
            "source_partition": partition,
            "source_offset": offset,
            "source_key": None if key is None else key.decode("utf-8", errors="replace"),
            "received_at_utc": datetime.now(UTC).isoformat(),
            "error_type": error_type,
            "error": error,
            "raw_value": raw_value,
        }
        self.producer.send(
            self.error_topic,
            key=key,
            value=json.dumps(error_record, separators=(",", ":")).encode("utf-8"),
        ).get(timeout=30)

    def _publish_decision(
        self, event: TransactionEvent, envelope_json: str
    ) -> None:
        self.producer.send(
            self.decisions_topic,
            key=event.sender_id.encode("utf-8"),
            value=envelope_json.encode("utf-8"),
        ).get(timeout=30)


def main() -> None:
    parser = argparse.ArgumentParser(
        description="Maintain Redis transaction state from a Kafka-compatible topic."
    )
    parser.add_argument(
        "--bootstrap-servers",
        default=os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:19092"),
    )
    parser.add_argument(
        "--redis-url", default=os.getenv("REDIS_URL", "redis://localhost:6379/0")
    )
    parser.add_argument(
        "--input-topic", default=os.getenv("TRANSACTIONS_TOPIC", "transactions.raw")
    )
    parser.add_argument(
        "--error-topic", default=os.getenv("ERRORS_TOPIC", "transactions.errors")
    )
    parser.add_argument(
        "--decisions-topic",
        default=os.getenv("DECISIONS_TOPIC", "transactions.decisions"),
    )
    parser.add_argument(
        "--consumer-group", default=os.getenv("CONSUMER_GROUP", "fraud-state-processor")
    )
    parser.add_argument(
        "--redis-prefix", default=os.getenv("REDIS_KEY_PREFIX", "fraud")
    )
    parser.add_argument("--allowed-lateness-seconds", type=int, default=300)
    parser.add_argument("--metrics-port", type=int, default=8000)
    args = parser.parse_args()

    logging.basicConfig(
        level=os.getenv("LOG_LEVEL", "INFO"),
        format="%(asctime)s %(levelname)s %(name)s %(message)s",
    )
    processor = KafkaTransactionProcessor(
        bootstrap_servers=args.bootstrap_servers,
        redis_url=args.redis_url,
        input_topic=args.input_topic,
        error_topic=args.error_topic,
        consumer_group=args.consumer_group,
        redis_prefix=args.redis_prefix,
        allowed_lateness_seconds=args.allowed_lateness_seconds,
        decisions_topic=args.decisions_topic,
        metrics_port=args.metrics_port,
    )
    processor.ensure_topics(args.bootstrap_servers)
    signal.signal(signal.SIGINT, processor.stop)
    signal.signal(signal.SIGTERM, processor.stop)
    processor.run()


if __name__ == "__main__":
    main()
