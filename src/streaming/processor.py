from __future__ import annotations

import argparse
import json
import logging
import os
import signal
import threading
from datetime import UTC, datetime
from typing import Any

from kafka import KafkaConsumer, KafkaProducer
from kafka.admin import KafkaAdminClient, NewTopic
from kafka.errors import TopicAlreadyExistsError
from pydantic import ValidationError
from redis import Redis

from src.schemas import TransactionEvent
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
    ) -> None:
        servers = bootstrap_servers.split(",")
        self.input_topic = input_topic
        self.error_topic = error_topic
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
        self._stopping = threading.Event()

    def ensure_topics(self, bootstrap_servers: str, partitions: int = 1) -> None:
        admin = KafkaAdminClient(bootstrap_servers=bootstrap_servers.split(","))
        try:
            existing = set(admin.list_topics())
            required = {
                topic
                for topic in (self.input_topic, self.error_topic)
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
            return None

        result = self.state.apply_event(event)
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
        elif result.status is ApplyStatus.DUPLICATE:
            LOGGER.info("Ignored duplicate transaction %s", event.tx_id)
        else:
            LOGGER.debug(
                "Applied transaction %s; sender 60s window: %s",
                event.tx_id,
                result.sender_metrics.windows[60]
                if result.sender_metrics is not None
                else "unavailable",
            )
        return result.status

    def run(self) -> None:
        LOGGER.info(
            "Consuming %s; invalid and late events go to %s",
            self.input_topic,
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
        "--consumer-group", default=os.getenv("CONSUMER_GROUP", "fraud-state-processor")
    )
    parser.add_argument(
        "--redis-prefix", default=os.getenv("REDIS_KEY_PREFIX", "fraud")
    )
    parser.add_argument("--allowed-lateness-seconds", type=int, default=300)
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
    )
    processor.ensure_topics(args.bootstrap_servers)
    signal.signal(signal.SIGINT, processor.stop)
    signal.signal(signal.SIGTERM, processor.stop)
    processor.run()


if __name__ == "__main__":
    main()
