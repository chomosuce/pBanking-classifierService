import json
import logging
import os
import re
import sys
import time
from dataclasses import dataclass
from enum import Enum
from pathlib import Path
from threading import Lock, Thread
from typing import Any, Iterable, Optional
from urllib.parse import urlparse

import joblib
import pandas as pd
from dotenv import load_dotenv
from fastapi import FastAPI, HTTPException, Query
from kafka import KafkaConsumer
from kafka.errors import KafkaError, NoBrokersAvailable
from pydantic import AliasChoices, BaseModel, ConfigDict, Field, ValidationError
from psycopg import Connection, connect
from psycopg.rows import tuple_row
from psycopg_pool import ConnectionPool

LOG = logging.getLogger("classifier-service")
app = FastAPI(title="Classifier Service", version="0.2.0")
_consumer_thread: Optional[Thread] = None

MODEL_PATH = Path(__file__).with_name("txn_classifier.pkl")
WORD_PATTERN = re.compile(r"[0-9a-zA-Zа-яА-ЯёЁ]+", re.UNICODE)
MAX_AUTOGEN_TOKENS = 5
MIN_TOKEN_LEN = 2

BUSINESS_TOKEN_SEED = [
    "фнс", "налог", "страхов", "взнос", "усн", "патент",
    "аренда", "офис", "ип", "ооо", "юр", "контрагент",
    "реклама", "директ", "vk ads", "mytarget", "yandex direct",
    "эквайринг", "счёт на оплату", "безнал", "б/н", "договора",
    "договор №", "сопровождение", "бухгалтер", "1с",
    "хостинг", "домен", "логистика",
    "курьерская служба", "почта россии", "услуги связи",
    "аренда склада",
]

PERSONAL_TOKEN_SEED = [
    "пятёрочка", "магнит", "перекрёсток", "ozon", "wildberries",
    "wb", "самокат", "delivery club", "яндекс.еда", "yandex.taxi",
    "такси", "mcdonalds", "kfc", "бургер", "кофе", "starbucks",
    "жкх", "коммуналка", "мобильная связь", "мтс", "tele2",
    "аптека", "лекарств", "одежда", "h&m",
    "lamoda", "кино", "подписка", "netflix", "spotify", "подарок", "игрушки", "детский мир",
    "fixprice", "спорттовары",
]


class PurposeType(str, Enum):
    PERSONAL = "PERSONAL"
    BUSINESS = "BUSINESS"
    NONE = "NONE"

    @classmethod
    def from_value(cls, value: Optional[str]) -> "PurposeType":
        if value is None:
            return cls.NONE
        normalized = value.strip().upper()
        try:
            return cls(normalized)
        except ValueError:
            return cls.NONE


class PredictionSource(str, Enum):
    TOKEN = "TOKEN"
    MODEL = "MODEL"


class Amount(BaseModel):
    amount: Optional[float] = None
    currency: Optional[str] = None

    def as_float(self) -> float:
        return float(self.amount) if self.amount is not None else 0.0


class TransactionDto(BaseModel):
    model_config = ConfigDict(extra="allow", populate_by_name=True)

    user_id: Optional[str] = Field(
        default=None,
        validation_alias=AliasChoices("userId", "user_id"),
        serialization_alias="userId",
    )
    bankId: Optional[str] = None
    accountId: Optional[str] = None
    transactionId: Optional[str] = None
    type: PurposeType = PurposeType.NONE
    amount: Optional[Amount] = None
    creditDebitIndicator: Optional[str] = None
    status: Optional[str] = None
    bookingDateTime: Optional[str] = None
    valueDateTime: Optional[str] = None
    transactionInformation: Optional[str] = Field(default=None, alias="transactionInformation")
    code: Optional[str] = None
    card: Optional[dict[str, Any]] = None

    def amount_value(self) -> float:
        return self.amount.as_float() if self.amount else 0.0

    def resolved_user_id(self) -> Optional[str]:
        return self.user_id


class PredictionResponse(BaseModel):
    type: PurposeType


def _configure_logging() -> None:
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s %(levelname)s %(name)s - %(message)s",
    )


def load_environment(env_file: str = ".env") -> None:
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
        if not self.database:
            raise RuntimeError("Database name is empty in DB_URL.")

        return connect(
            host=self.host,
            port=self.port,
            dbname=self.database,
            user=self.user,
            password=self.password,
        )

    def dsn(self) -> str:
        return (
            f"host={self.host} port={self.port} dbname={self.database} "
            f"user={self.user} password={self.password}"
        )


def _parse_postgres_url(raw_url: str):
    candidate = raw_url if raw_url.startswith("postgresql://") else f"postgresql://{raw_url}"
    return urlparse(candidate)


def run_health_check(cfg: DatabaseConfig) -> str:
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
        topic = os.environ.get("KAFKA_TRANSACTIONS_TOPIC", "manual")
        group = os.environ.get("KAFKA_CONSUMER_GROUP", "classifier-service")

        bootstrap_servers = [address.strip() for address in servers.split(",") if address.strip()]
        if not bootstrap_servers:
            raise RuntimeError("KAFKA_BOOTSTRAP_SERVERS must provide at least one host.")
        if not topic:
            raise RuntimeError("KAFKA_TRANSACTIONS_TOPIC must not be empty.")

        group_id = group or "classifier-service"
        return cls(bootstrap_servers=bootstrap_servers, topic=topic, group_id=group_id)


@dataclass
class AppState:
    db_config: Optional[DatabaseConfig] = None
    pool: Optional[ConnectionPool] = None
    token_service: Optional["TokenService"] = None
    history_repo: Optional["ClassificationHistoryRepository"] = None
    classifier: Optional["ClassifierEngine"] = None
    kafka_cfg: Optional[KafkaConsumerConfig] = None


state = AppState()


@dataclass(frozen=True)
class TokenEntry:
    user_id: str
    token: str
    purpose: PurposeType


class TokenRepository:
    GLOBAL_USER = "GLOBAL"

    def __init__(self, pool: ConnectionPool):
        self.pool = pool
        self._ensure_table()

    def _ensure_table(self) -> None:
        with self.pool.connection() as conn:
            with conn.cursor() as cur:
                cur.execute(
                    """
        CREATE TABLE IF NOT EXISTS classifier_tokens (
            user_id TEXT NOT NULL,
            token TEXT NOT NULL,
            purpose TEXT NOT NULL,
            created_at TIMESTAMPTZ DEFAULT now(),
            updated_at TIMESTAMPTZ DEFAULT now(),
            PRIMARY KEY (user_id, token)
        );
                    """
                )
                cur.execute(
                    "ALTER TABLE classifier_tokens ADD COLUMN IF NOT EXISTS user_id TEXT"
                )
                cur.execute(
                    "ALTER TABLE classifier_tokens ADD COLUMN IF NOT EXISTS created_at TIMESTAMPTZ DEFAULT now()"
                )
                cur.execute(
                    "ALTER TABLE classifier_tokens ADD COLUMN IF NOT EXISTS updated_at TIMESTAMPTZ DEFAULT now()"
                )
                cur.execute(
                    "UPDATE classifier_tokens SET user_id = %s WHERE user_id IS NULL",
                    (self.GLOBAL_USER,),
                )
                cur.execute(
                    "ALTER TABLE classifier_tokens ALTER COLUMN user_id SET NOT NULL"
                )
                cur.execute(
                    "ALTER TABLE classifier_tokens ALTER COLUMN purpose SET NOT NULL"
                )
                cur.execute(
                    "ALTER TABLE classifier_tokens DROP CONSTRAINT IF EXISTS classifier_tokens_pkey"
                )
                cur.execute(
                    "ALTER TABLE classifier_tokens ADD CONSTRAINT classifier_tokens_pkey PRIMARY KEY (user_id, token)"
                )

    def upsert_token(self, user_id: str, token: str, purpose: PurposeType) -> None:
        if not token or not user_id:
            return
        query = """
        INSERT INTO classifier_tokens (user_id, token, purpose)
        VALUES (%s, %s, %s)
        ON CONFLICT (user_id, token)
        DO UPDATE SET purpose = EXCLUDED.purpose, updated_at = now();
        """
        with self.pool.connection() as conn:
            with conn.cursor() as cur:
                cur.execute(query, (user_id, token, purpose.value))

    def fetch_for_user(self, user_id: str) -> list[TokenEntry]:
        if not user_id:
            return []
        query = """
        SELECT user_id, token, purpose
        FROM classifier_tokens
        WHERE user_id = %s
        ORDER BY length(token) DESC, token ASC;
        """
        with self.pool.connection() as conn:
            with conn.cursor() as cur:
                cur.execute(query, (user_id,))
                rows = cur.fetchall()
        return [
            TokenEntry(user_id=row[0], token=row[1], purpose=PurposeType.from_value(row[2]))
            for row in rows
        ]

    def seed_defaults_for_user(self, user_id: str) -> None:
        if not user_id:
            return
        if user_id == self.GLOBAL_USER:
            return
        query = "SELECT 1 FROM classifier_tokens WHERE user_id = %s LIMIT 1;"
        with self.pool.connection() as conn:
            with conn.cursor() as cur:
                cur.execute(query, (user_id,))
                if cur.fetchone():
                    return
        for raw in BUSINESS_TOKEN_SEED:
            normalized = normalize_token(raw)
            if normalized:
                self.upsert_token(user_id, normalized, PurposeType.BUSINESS)
        for raw in PERSONAL_TOKEN_SEED:
            normalized = normalize_token(raw)
            if normalized:
                self.upsert_token(user_id, normalized, PurposeType.PERSONAL)


class TokenService:
    def __init__(self, repo: TokenRepository):
        self.repo = repo
        self._cache: dict[str, list[TokenEntry]] = {}
        self._lock = Lock()

    def _load_cache(self, user_id: str) -> list[TokenEntry]:
        if not user_id:
            return []
        with self._lock:
            cached = self._cache.get(user_id)
            if cached is None:
                tokens = self.repo.fetch_for_user(user_id)
                if not tokens and user_id != TokenRepository.GLOBAL_USER:
                    self.repo.seed_defaults_for_user(user_id)
                    tokens = self.repo.fetch_for_user(user_id)
                self._cache[user_id] = tokens
                return list(tokens)
            return list(cached)

    def invalidate_cache(self, user_id: Optional[str] = None) -> None:
        with self._lock:
            if user_id is None:
                self._cache.clear()
            else:
                self._cache.pop(user_id, None)

    def match(self, user_id: Optional[str], normalized_text: str) -> Optional[TokenEntry]:
        if not normalized_text or not user_id:
            return None
        for entry in self._load_cache(user_id):
            if entry.token and entry.token in normalized_text:
                return entry
        return None

    def move_token(self, user_id: Optional[str], token: str, purpose: PurposeType) -> None:
        normalized = normalize_token(token)
        if not user_id or not normalized:
            return
        self.repo.upsert_token(user_id, normalized, purpose)
        self.invalidate_cache(user_id)

    def add_tokens(self, user_id: Optional[str], tokens: Iterable[str], purpose: PurposeType) -> int:
        if not user_id:
            return 0
        processed = set()
        inserted = 0
        for token in tokens:
            normalized = normalize_token(token)
            if not normalized or normalized in processed:
                continue
            processed.add(normalized)
            self.repo.upsert_token(user_id, normalized, purpose)
            inserted += 1
        if processed:
            self.invalidate_cache(user_id)
        return inserted

    def extract_tokens(self, normalized_text: str) -> list[str]:
        if not normalized_text:
            return []
        words = [match.group(0) for match in WORD_PATTERN.finditer(normalized_text)]
        words = [w for w in words if len(w) >= MIN_TOKEN_LEN]
        if not words:
            return []

        tokens: list[str] = []
        for first, second in zip(words, words[1:]):
            pair = f"{first} {second}"
            tokens.append(pair)
        tokens.extend(words)

        unique_tokens: list[str] = []
        seen: set[str] = set()
        for token in tokens:
            normalized = normalize_token(token)
            if not normalized or normalized in seen:
                continue
            seen.add(normalized)
            unique_tokens.append(normalized)
            if len(unique_tokens) >= MAX_AUTOGEN_TOKENS:
                break
        return unique_tokens


@dataclass(frozen=True)
class ClassificationRecord:
    user_id: str
    transaction_id: str
    predicted_type: PurposeType
    source: PredictionSource
    matched_token: Optional[str]


class ClassificationHistoryRepository:
    def __init__(self, pool: ConnectionPool):
        self.pool = pool
        self._ensure_table()

    def _ensure_table(self) -> None:
        query = """
        CREATE TABLE IF NOT EXISTS classification_history (
            transaction_id TEXT NOT NULL,
            user_id TEXT NOT NULL,
            predicted_type TEXT NOT NULL,
            prediction_source TEXT NOT NULL,
            matched_token TEXT,
            probability_business DOUBLE PRECISION,
            probability_personal DOUBLE PRECISION,
            manual_type TEXT,
            manual_updated_at TIMESTAMPTZ,
            created_at TIMESTAMPTZ DEFAULT now(),
            updated_at TIMESTAMPTZ DEFAULT now(),
            PRIMARY KEY (transaction_id, user_id)
        );
        """
        with self.pool.connection() as conn:
            with conn.cursor() as cur:
                cur.execute(query)

    def record_prediction(
        self,
        transaction_id: str,
        user_id: Optional[str],
        predicted_type: PurposeType,
        source: PredictionSource,
        matched_token: Optional[str],
        probabilities: Optional[dict[PurposeType, float]],
    ) -> None:
        if not transaction_id or not user_id:
            return
        prob_business = probabilities.get(PurposeType.BUSINESS) if probabilities else None
        prob_personal = probabilities.get(PurposeType.PERSONAL) if probabilities else None
        query = """
        INSERT INTO classification_history (
            transaction_id, user_id, predicted_type, prediction_source, matched_token,
            probability_business, probability_personal
        ) VALUES (%s, %s, %s, %s, %s, %s, %s)
        ON CONFLICT (transaction_id, user_id)
        DO UPDATE SET
            predicted_type = EXCLUDED.predicted_type,
            prediction_source = EXCLUDED.prediction_source,
            matched_token = EXCLUDED.matched_token,
            probability_business = EXCLUDED.probability_business,
            probability_personal = EXCLUDED.probability_personal,
            updated_at = now();
        """
        with self.pool.connection() as conn:
            with conn.cursor() as cur:
                cur.execute(
                    query,
                    (
                        transaction_id,
                        user_id,
                        predicted_type.value,
                        source.value,
                        matched_token,
                        prob_business,
                        prob_personal,
                    ),
                )

    def find(self, transaction_id: str, user_id: Optional[str]) -> Optional[ClassificationRecord]:
        if not transaction_id or not user_id:
            return None
        query = """
        SELECT transaction_id, user_id, predicted_type, prediction_source, matched_token
        FROM classification_history
        WHERE transaction_id = %s AND user_id = %s;
        """
        with self.pool.connection() as conn:
            with conn.cursor() as cur:
                cur.execute(query, (transaction_id, user_id))
                row = cur.fetchone()
        if not row:
            return None
        return ClassificationRecord(
            transaction_id=row[0],
            user_id=row[1],
            predicted_type=PurposeType.from_value(row[2]),
            source=PredictionSource(row[3]),
            matched_token=row[4],
        )

    def record_manual_feedback(self, transaction_id: str, user_id: Optional[str], manual_type: PurposeType) -> None:
        if not transaction_id or not user_id:
            return
        query = """
        INSERT INTO classification_history (
            transaction_id, user_id, predicted_type, prediction_source, matched_token,
            manual_type, manual_updated_at
        ) VALUES (%s, %s, %s, %s, %s, %s, now())
        ON CONFLICT (transaction_id, user_id)
        DO UPDATE SET
            manual_type = EXCLUDED.manual_type,
            manual_updated_at = now(),
            updated_at = now();
        """
        with self.pool.connection() as conn:
            with conn.cursor() as cur:
                cur.execute(
                    query,
                    (
                        transaction_id,
                        user_id,
                        manual_type.value,
                        PredictionSource.TOKEN.value,
                        None,
                        manual_type.value,
                    ),
                )




class ClassifierEngine:
    def __init__(
        self,
        token_service: TokenService,
        history_repo: ClassificationHistoryRepository,
        model_path: Optional[Path] = None,
    ):
        self.token_service = token_service
        self.history_repo = history_repo
        path = model_path or MODEL_PATH
        if not path.exists():
            raise FileNotFoundError(f"Model file not found at {path}")
        self.model = joblib.load(path)
        self.class_index = {
            normalize_model_label(label): idx
            for idx, label in enumerate(getattr(self.model, "classes_", []))
        }

    def predict(self, transaction: TransactionDto, user_id: Optional[str]) -> PurposeType:
        description = normalize_text(transaction.transactionInformation or "")
        amount = transaction.amount_value()
        match = self.token_service.match(user_id, description)
        matched_token = match.token if match else None
        probabilities: Optional[dict[PurposeType, float]] = None

        if match:
            predicted = match.purpose
            source = PredictionSource.TOKEN
            LOG.debug(
                "Token match for user %s transaction %s -> %s (token=%s)",
                user_id,
                transaction.transactionId,
                predicted.value,
                matched_token,
            )
        else:
            predicted, probabilities = self._predict_with_model(description, amount)
            source = PredictionSource.MODEL
            LOG.debug(
                "Model prediction for user %s transaction %s -> %s (prob=%s)",
                user_id,
                transaction.transactionId,
                predicted.value,
                probabilities,
            )

        if transaction.transactionId:
            self.history_repo.record_prediction(
                transaction.transactionId,
                user_id,
                predicted,
                source,
                matched_token,
                probabilities,
            )
        return predicted

    def _predict_with_model(
        self,
        description: str,
        amount: float,
    ) -> tuple[PurposeType, dict[PurposeType, float]]:
        df = pd.DataFrame([{
            "transactionInformation": description,
            "amount": amount,
        }])
        raw_prediction = self.model.predict(df)[0]
        normalized_label = normalize_model_label(raw_prediction)
        probabilities: dict[PurposeType, float] = {}

        if hasattr(self.model, "predict_proba"):
            proba = self.model.predict_proba(df)[0]
            for original_label, idx in self.class_index.items():
                if original_label is None or idx >= len(proba):
                    continue
                purpose = label_to_purpose(original_label)
                if purpose is not PurposeType.NONE:
                    probabilities[purpose] = float(proba[idx])

        purpose = label_to_purpose(normalized_label)
        return purpose, probabilities


def normalize_text(text: str) -> str:
    normalized = text.lower()
    return " ".join(normalized.split())


def normalize_token(token: str) -> str:
    if token is None:
        return ""
    normalized = " ".join(token.lower().split())
    return normalized


def normalize_model_label(label: Any) -> Optional[str]:
    if label is None:
        return None
    normalized = str(label).strip().lower()
    if not normalized:
        return None
    if normalized in {"business", "biz"}:
        return "business"
    if normalized in {"life", "personal"}:
        return "personal"
    return normalized


def label_to_purpose(label: Optional[str]) -> PurposeType:
    if label == "business":
        return PurposeType.BUSINESS
    if label == "personal":
        return PurposeType.PERSONAL
    return PurposeType.NONE


def initialize_state() -> None:
    if state.classifier:
        return

    cfg = DatabaseConfig.from_env()
    pool = ConnectionPool(cfg.dsn(), min_size=1, max_size=10, kwargs={"autocommit": True})
    state.db_config = cfg
    state.pool = pool

    try:
        version = run_health_check(cfg)
        LOG.info(
            "Connected to PostgreSQL at %s:%s/%s (server version: %s)",
            cfg.host,
            cfg.port,
            cfg.database,
            version,
        )
    except Exception as exc:  # noqa: BLE001
        LOG.warning("Database health check failed: %s", exc)

    token_repo = TokenRepository(pool)
    token_service = TokenService(token_repo)
    history_repo = ClassificationHistoryRepository(pool)
    classifier = ClassifierEngine(token_service, history_repo)

    state.token_service = token_service
    state.history_repo = history_repo
    state.classifier = classifier
    state.kafka_cfg = KafkaConsumerConfig.from_env()


@app.post("/getPredict", response_model=PredictionResponse)
def get_predict(
    transaction: TransactionDto,
    user_id_query: Optional[str] = Query(default=None, alias="userId"),
) -> PredictionResponse:
    if state.classifier is None:
        initialize_state()
    if state.classifier is None:
        raise HTTPException(status_code=503, detail="Classifier is not initialized")
    resolved_user_id = user_id_query or transaction.resolved_user_id()
    if not resolved_user_id:
        raise HTTPException(status_code=400, detail="userId is required")
    transaction.user_id = transaction.user_id or resolved_user_id
    predicted = state.classifier.predict(transaction, resolved_user_id)
    return PredictionResponse(type=predicted)


@app.on_event("startup")
def on_startup() -> None:
    _configure_logging()
    load_environment()
    initialize_state()
    _ensure_consumer_thread()


@app.on_event("shutdown")
def on_shutdown() -> None:
    if state.pool is not None:
        state.pool.close()


def _ensure_consumer_thread() -> None:
    global _consumer_thread
    if state.kafka_cfg is None:
        return
    if _consumer_thread is not None and _consumer_thread.is_alive():
        return

    def _consume() -> None:
        while True:
            try:
                consume_transactions(state.kafka_cfg)
            except KeyboardInterrupt:
                LOG.info("Kafka consumer interrupted, stopping thread")
                break
            except NoBrokersAvailable as exc:
                LOG.warning("Kafka unavailable: %s. Retrying in 5s", exc)
                time.sleep(5)
            except Exception as exc:  # noqa: BLE001
                LOG.exception("Kafka consumer terminated unexpectedly: %s", exc)
                time.sleep(5)

    _consumer_thread = Thread(target=_consume, name="kafka-consumer", daemon=True)
    _consumer_thread.start()


def consume_transactions(cfg: KafkaConsumerConfig) -> None:
    """Subscribe to Kafka and process manual classification events."""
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
            if not records:
                continue
            for messages in records.values():
                for message in messages:
                    _handle_kafka_message(message.key, message.value)
    except KeyboardInterrupt:
        LOG.info("Kafka consumer interrupted, shutting down...")
    except KafkaError as exc:
        LOG.error("Kafka consumer failure: %s", exc)
        raise
    finally:
        consumer.close()


def _handle_kafka_message(user_id: Optional[str], payload: dict[str, Any]) -> None:
    if state.token_service is None or state.history_repo is None:
        LOG.warning("Classifier service not initialized; skipping Kafka payload")
        return
    if not payload:
        return
    if not user_id:
        LOG.warning("Kafka payload missing user id; skipping transaction %s", payload.get("transactionId"))
        return
    try:
        transaction = TransactionDto.model_validate(payload)
    except ValidationError as exc:
        LOG.warning("Failed to parse transaction payload: %s", exc)
        return
    transaction.user_id = transaction.user_id or user_id
    process_manual_transaction(transaction, user_id)


def process_manual_transaction(transaction: TransactionDto, user_id: Optional[str]) -> None:
    if not user_id:
        LOG.debug("Manual transaction missing user id; skipping %s", transaction.transactionId)
        return
    manual_type = transaction.type
    if manual_type in (PurposeType.NONE, None):
        LOG.debug("Ignoring manual transaction without type: %s", transaction.transactionId)
        return

    token_service = state.token_service
    history_repo = state.history_repo
    if token_service is None or history_repo is None:
        LOG.warning("Services not initialized; manual transaction skipped")
        return

    record = history_repo.find(transaction.transactionId, user_id) if transaction.transactionId else None
    description = normalize_text(transaction.transactionInformation or "")

    if record and record.source == PredictionSource.TOKEN and record.matched_token:
        token_service.move_token(user_id, record.matched_token, manual_type)
        history_repo.record_manual_feedback(transaction.transactionId, user_id, manual_type)
        LOG.info(
            "User %s moved token '%s' to %s due to manual override on transaction %s",
            user_id,
            record.matched_token,
            manual_type.value,
            transaction.transactionId,
        )
        return

    tokens = token_service.extract_tokens(description)
    if not tokens:
        LOG.debug("No tokens derived from transaction %s for manual update", transaction.transactionId)
        history_repo.record_manual_feedback(transaction.transactionId, user_id, manual_type)
        return

    inserted = token_service.add_tokens(user_id, tokens, manual_type)
    history_repo.record_manual_feedback(transaction.transactionId, user_id, manual_type)
    LOG.info(
        "User %s added %d tokens for transaction %s (%s)",
        user_id,
        inserted,
        transaction.transactionId,
        manual_type.value,
    )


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
    _configure_logging()
    load_environment()
    initialize_state()
    if state.kafka_cfg is None:
        LOG.error("Kafka configuration is missing")
        return 1
    try:
        consume_transactions(state.kafka_cfg)
    except KafkaError:
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
