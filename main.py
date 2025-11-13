"""Entrypoint for the classifier service.

The script loads the backend environment, verifies PostgreSQL connectivity, and
then subscribes to the Kafka topic that the Spring service uses to publish
transactions. Extend ``consume_transactions`` with domain logic, e.g. storing
messages in PostgreSQL or piping them into a dedicated ML pipeline.
"""

from __future__ import annotations

import json
import logging
import os
import sys
from dataclasses import dataclass
from typing import Any, Optional
from urllib.parse import urlparse

from dotenv import load_dotenv
from kafka import KafkaConsumer
from kafka.errors import KafkaError
from psycopg import Connection, connect
from psycopg.rows import tuple_row

LOG = logging.getLogger("classifier-service")


def load_environment(env_file: str = ".env") -> None:
    """Populate os.environ with values from `.env` if present."""
    load_dotenv(env_file, override=False)


@dataclass(frozen=True)
class DatabaseConfig:
    host: str
    port: int
    database: str
    user: str
    password: str

    @classmethod
    def from_env(cls) -> "DatabaseConfig":
        """Build config from the shared DB_* environment variables."""
        raw_url = os.environ.get("DB_URL")
        user = os.environ.get("DB_USERNAME")
        password = os.environ.get("DB_PASSWORD")

        missing = [name for name, value in [
            ("DB_URL", raw_url),
            ("DB_USERNAME", user),
            ("DB_PASSWORD", password),
        ] if not value]

        if missing:
            raise RuntimeError(
                f"Missing required database env vars: {', '.join(missing)}"
            )

        parsed = _parse_postgres_url(raw_url)

        return cls(
            host=parsed.hostname or "localhost",
            port=parsed.port or 5432,
            database=parsed.path.lstrip("/") or "",
            user=user,  # type: ignore[arg-type]
            password=password,  # type: ignore[arg-type]
        )

    def connect(self) -> Connection:
        """Create a psycopg connection using the stored settings."""
        if not self.database:
            raise RuntimeError("Database name is empty in DB_URL.")

        return connect(
            host=self.host,
            port=self.port,
            dbname=self.database,
            user=self.user,
            password=self.password,
        )


def _parse_postgres_url(raw_url: str):
    """Support bare host:port/db URLs by prefixing the PostgreSQL scheme."""
    candidate = raw_url if raw_url.startswith("postgresql://") else f"postgresql://{raw_url}"
    return urlparse(candidate)


def run_health_check(cfg: DatabaseConfig) -> str:
    """Open a connection and return the PostgreSQL version string."""
    with cfg.connect() as conn:
        with conn.cursor(row_factory=tuple_row) as cur:
            cur.execute("SELECT version();")
            version_row = cur.fetchone()
            if not version_row:
                raise RuntimeError("Failed to fetch PostgreSQL version.")
            return version_row[0]


@dataclass(frozen=True)
class KafkaConsumerConfig:
    bootstrap_servers: list[str]
    topic: str
    group_id: str
    auto_offset_reset: str = "latest"

    @classmethod
    def from_env(cls) -> "KafkaConsumerConfig":
        servers = os.environ.get("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
        topic = os.environ.get("KAFKA_TRANSACTIONS_TOPIC", "transactions.manual")
        group = os.environ.get("KAFKA_CONSUMER_GROUP", "classifier-service")

        bootstrap_servers = [address.strip() for address in servers.split(",") if address.strip()]
        if not bootstrap_servers:
            raise RuntimeError("KAFKA_BOOTSTRAP_SERVERS must provide at least one host.")
        if not topic:
            raise RuntimeError("KAFKA_TRANSACTIONS_TOPIC must not be empty.")

        group_id = group or "classifier-service"
        return cls(bootstrap_servers=bootstrap_servers, topic=topic, group_id=group_id)


def consume_transactions(cfg: KafkaConsumerConfig) -> None:
    """Subscribe to Kafka and log each transaction payload."""
    consumer = KafkaConsumer(
        cfg.topic,
        bootstrap_servers=cfg.bootstrap_servers,
        group_id=cfg.group_id,
        key_deserializer=_decode_string,
        value_deserializer=_decode_json,
        auto_offset_reset=cfg.auto_offset_reset,
        enable_auto_commit=True,
        consumer_timeout_ms=1000,
    )
    LOG.info(
        "Listening for transactions on topic '%s' (group: %s, bootstrap: %s)",
        cfg.topic,
        cfg.group_id,
        ", ".join(cfg.bootstrap_servers),
    )

    try:
        while True:
            records = consumer.poll(timeout_ms=1000)
            for messages in records.values():
                for message in messages:
                    _log_transaction(message)
    except KeyboardInterrupt:
        LOG.info("Kafka consumer interrupted, shutting down...")
    except KafkaError as exc:
        LOG.error("Kafka consumer failure: %s", exc)
        raise
    finally:
        consumer.close()


def _log_transaction(message) -> None:
    LOG.info("Kafka transaction message: %s", message)


def _decode_string(raw: Optional[bytes]) -> Optional[str]:
    return raw.decode("utf-8") if raw else None


def _decode_json(raw: Optional[bytes]) -> dict[str, Any]:
    if raw is None:
        return {}
    try:
        return json.loads(raw.decode("utf-8"))
    except json.JSONDecodeError as exc:
        LOG.warning("Failed to decode Kafka payload: %s", exc, exc_info=False)
        return {}


def main(argv: Optional[list[str]] = None) -> int:
    argv = argv or sys.argv[1:]
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s %(levelname)s %(name)s - %(message)s",
    )
    load_environment()
    config = DatabaseConfig.from_env()
    version = run_health_check(config)
    LOG.info(
        "Connected to PostgreSQL at %s:%s/%s (server version: %s)",
        config.host,
        config.port,
        config.database,
        version,
    )
    kafka_cfg = KafkaConsumerConfig.from_env()
    try:
        consume_transactions(kafka_cfg)
    except KafkaError:
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
