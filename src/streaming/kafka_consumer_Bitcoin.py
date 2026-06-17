"""src/streaming/kafka_consumer_bitcoin.py

Kafka consumer for Bitcoin pipeline.

Consumes Bitcoin price messages from a Kafka topic:
  - Validates each message against the Bitcoin data contract
  - Writes valid messages to CSV
  - Writes valid messages to DuckDB
  - Writes rejected messages to a rejected CSV and DuckDB table

Run from the root project folder:

    uv run python src/streaming/kafka_consumer_bitcoin.py
"""

# === DECLARE IMPORTS ===

import os
from pathlib import Path
from typing import Any, Final

from confluent_kafka.cimpl import OFFSET_BEGINNING, TopicPartition
from datafun_streaming.io.io_utils import append_csv_row
from datafun_streaming.kafka.kafka_admin_utils import (
    create_admin_client,
    get_topic_message_count,
    topic_exists,
)
from datafun_streaming.kafka.kafka_connection_utils import verify_kafka_connection
from datafun_streaming.kafka.kafka_consumer_utils import (
    consume_kafka_message,
    create_consumer,
)
from datafun_streaming.kafka.kafka_settings import KafkaSettings
from datafun_toolkit.logger import get_logger, log_header, log_path
from dotenv import load_dotenv
import duckdb
from datafun_streaming.stats.stats_utils import RunningStats
from streaming.core.utils import log_env_vars
from streaming.visualizations.live_visualizations_bitcoin import (
    close_live_chart,
    init_live_chart,
    save_live_chart,
    update_live_chart,
)

# === CONFIGURE LOGGER ===

LOG = get_logger("BTC_CONSUMER", level="DEBUG")

# === LOAD ENVIRONMENT VARIABLES ===

load_dotenv(override=True)
log_env_vars(LOG)

# === DECLARE GLOBAL CONSTANTS ===

TIMEOUT_SECONDS: Final[float] = float(os.getenv("CONSUMER_TIMEOUT_SECONDS", "100.0"))
MAX_MESSAGES: Final[int] = int(os.getenv("CONSUMER_MAX_MESSAGES", "1000"))

# === DECLARE CONSTANT PATHS ===

ROOT_DIR: Final[Path] = Path.cwd()
DATA_DIR: Final[Path] = ROOT_DIR / "data"
OUTPUT_DIR: Final[Path] = DATA_DIR / "output"

VALID_CSV: Final[Path] = OUTPUT_DIR / "consumed_valid_bitcoin.csv"
REJECTED_CSV: Final[Path] = OUTPUT_DIR / "consumed_rejected_bitcoin.csv"
OUTPUT_DB: Final[Path] = OUTPUT_DIR / "bitcoin_prices.duckdb"

# === BITCOIN DATA CONTRACT ===
OUTPUT_CHART: Final[Path] = OUTPUT_DIR / "bitcoin_chart.png"
BITCOIN_REQUIRED_FIELDS: Final[list[str]] = [
    "symbol",
    "name",
    "price",
    "timestamp",
]

BITCOIN_FIELDNAMES: Final[list[str]] = [
    "symbol",
    "name",
    "price",
    "timestamp",
]

REJECTED_FIELDNAMES: Final[list[str]] = ["symbol", "name", "price", "timestamp","rejection_reason"]


# ==========================================================
# DEFINE SECTION A. ACQUIRE RESOURCES AND GET READY HELPERS
# ==========================================================


def log_paths() -> None:
    """Log run header and all paths."""
    log_header(LOG, "BTC_CONSUMER")
    LOG.info("========================")
    LOG.info("START consumer main()")
    LOG.info("========================")
    log_path(LOG, "ROOT_DIR", ROOT_DIR)
    log_path(LOG, "DATA_DIR", DATA_DIR)
    log_path(LOG, "VALID_CSV", VALID_CSV)
    log_path(LOG, "REJECTED_CSV", REJECTED_CSV)
    log_path(LOG, "OUTPUT_DB", OUTPUT_DB)


def load_settings() -> KafkaSettings:
    """Load settings from .env and log them."""
    LOG.info("Loading settings from .env...")
    settings = KafkaSettings.from_env()
    LOG.info(f"KAFKA_BOOTSTRAP_SERVERS  = {settings.bootstrap_servers}")
    LOG.info(f"KAFKA_TOPIC              = {settings.topic}")
    LOG.info(f"KAFKA_GROUP_ID           = {settings.group_id}")
    LOG.info(f"CONSUMER_TIMEOUT_SECONDS = {TIMEOUT_SECONDS}")
    LOG.info(f"CONSUMER_MAX_MESSAGES    = {MAX_MESSAGES}")
    return settings


def verify_connection(settings: KafkaSettings) -> None:
    """Verify Kafka is reachable before doing anything else."""
    LOG.info("Verifying Kafka connection...")
    try:
        verify_kafka_connection(settings)
        LOG.info("Kafka port is reachable.")
    except ConnectionError as error:
        LOG.error(str(error))
        raise SystemExit(1) from error


def verify_topic(settings: KafkaSettings) -> None:
    """Verify the topic exists and has messages."""
    LOG.info("Verifying Kafka topic...")
    admin = create_admin_client(settings)

    if not topic_exists(admin, settings.topic):
        LOG.error(f"Topic {settings.topic!r} does not exist.")
        LOG.error("Run the producer first.")
        raise SystemExit(1)

    message_count = get_topic_message_count(admin, settings.topic, settings)
    LOG.info(f"Topic {settings.topic!r} exists.")
    LOG.info(f"Found {message_count} message(s) available.")

    if message_count == 0:
        LOG.error("Topic is empty. Run the producer first.")
        raise SystemExit(1)


def get_kafka_consumer(settings: KafkaSettings) -> Any:
    """Create a Kafka consumer subscribed to the topic."""
    LOG.info("Creating Kafka consumer...")
    consumer = create_consumer(settings)
    consumer.subscribe(
        [settings.topic],
        on_assign=lambda c, partitions: c.assign(
            [
                TopicPartition(
                    partition.topic,
                    partition.partition,
                    OFFSET_BEGINNING,
                )
                for partition in partitions
            ]
        ),
    )
    LOG.info(f"Subscribed to topic: {settings.topic!r} (reading from beginning)")
    return consumer


# ==========================================================
# DEFINE STORAGE HELPERS
# ==========================================================


def initialize_output() -> tuple[Any, Any, list[int], list[float], RunningStats]:
    """Initialize output files, database, chart, and running stats."""
    LOG.info("Initializing output...")
    OUTPUT_DIR.mkdir(parents=True, exist_ok=True)

    if VALID_CSV.exists():
        VALID_CSV.unlink()
        LOG.info(f"Cleared existing file: {VALID_CSV.name}")

    if REJECTED_CSV.exists():
        REJECTED_CSV.unlink()
        LOG.info(f"Cleared existing file: {REJECTED_CSV.name}")

    if OUTPUT_DB.exists():
        OUTPUT_DB.unlink()
        LOG.info(f"Cleared existing database: {OUTPUT_DB.name}")

    init_db(OUTPUT_DB)
    LOG.info(f"Database initialized: {OUTPUT_DB.name}")

    figure, axis, x_values, y_values = init_live_chart()
    LOG.info("Live chart initialized.")

    stats = RunningStats()
    return figure, axis, x_values, y_values, stats


def init_db(db_path: Path) -> None:
    """Create DuckDB tables if they do not already exist."""
    con = duckdb.connect(str(db_path))

    con.execute("""
        CREATE TABLE IF NOT EXISTS consumed_valid_bitcoin (
            symbol VARCHAR,
            name VARCHAR,
            price DOUBLE,
            timestamp VARCHAR

        )
    """)

    con.execute("""
        CREATE TABLE IF NOT EXISTS consumed_rejected_bitcoin (
            symbol VARCHAR,
            name VARCHAR,
            price DOUBLE,
            timestamp VARCHAR,
            rejection_reason VARCHAR

        )
    """)

    con.close()


def write_valid_record(db_path: Path, row: dict[str, Any]) -> None:
    """Write one valid Bitcoin record to DuckDB."""
    con = duckdb.connect(str(db_path))
    con.execute(
        """
        INSERT INTO consumed_valid_bitcoin (
            symbol, name, price,timestamp
        )
        VALUES (?, ?, ?, ?)
        """,
        [
            row.get("symbol"),
            row.get("name"),
            safe_float(row.get("price")),
            row.get("timestamp")
        ],
    )
    con.close()


def write_rejected_record(db_path: Path, row: dict[str, Any], reason: str) -> None:
    """Write one rejected Bitcoin record to DuckDB."""
    con = duckdb.connect(str(db_path))
    con.execute(
        """
        INSERT INTO consumed_rejected_bitcoin (
            symbol, name, price_usd, timestamp, rejection_reason
        )
        VALUES (?, ?, ?, ?)
        """,
        [
            row.get("symbol"),
            row.get("name"),
            safe_float(row.get("price_usd")),
            row.get("timestamp")
        ],
    )
    con.close()


# ==========================================================
# DEFINE VALIDATION HELPERS
# ==========================================================


def safe_float(value: Any) -> float | None:
    """Convert a value to float if possible, else None."""
    if value in (None, "", "null"):
        return None
    try:
        return float(value)
    except (TypeError, ValueError):
        return None


def safe_int(value: Any) -> int | None:
    """Convert a value to int if possible, else None."""
    if value in (None, "", "null"):
        return None
    try:
        return int(value)
    except (TypeError, ValueError):
        return None


def validate_required_fields(
    record: dict[str, Any], required_fields: list[str]
) -> list[str]:
    """Return a list of missing/empty required fields."""
    errors: list[str] = []

    for field in required_fields:
        value = record.get(field)
        if value is None or value == "":
            errors.append(f"Missing required field: {field}")

    return errors


def validate_bitcoin_message(record: dict[str, Any]) -> list[str]:
    """Validate Bitcoin message fields."""
    errors = validate_required_fields(record, BITCOIN_REQUIRED_FIELDS)

    price = safe_float(record.get("price"))
    if price is None:
        errors.append("price must be numeric")

    return errors


# ==========================================================
# DEFINE CONSUME AND PROCESS HELPERS
# ==========================================================


def process_message(row: dict[str, Any],
                    *,
                    stats: RunningStats,
                    figure: Any,
                    axis: Any,
                    x_values: list[int],
                    y_values: list[float],) -> tuple[dict[str, Any] | None, str | None]:
    """Validate one consumed Bitcoin message.

    Returns:
        (validated_row, rejection_reason)
    """
    errors = validate_bitcoin_message(row)
    if errors:
        reason = "; ".join(errors)
        LOG.warning(f"Validation failed: {reason}")
        return None, reason

    cleaned = {
        "symbol": row.get("symbol"),
        "name": row.get("name"),
        "price": safe_float(row.get("price")),
        "timestamp": row.get("timestamp"),
    }

    stats.update(cleaned["price"])
    update_live_chart(
        figure=figure,
        axis=axis,
        x_values=x_values,
        y_values=y_values,
        message=cleaned,
    )


    return cleaned, None


def consume_messages(consumer: Any,
                     *,
                     stats: RunningStats,
                     figure: Any,
                     axis: Any,
                     x_values: list[int],
                     y_values: list[float]) -> tuple[int, int]:
    """Consume and process messages from the Kafka topic."""
    LOG.info("Consuming messages...")
    LOG.info(f"Waiting for up to {MAX_MESSAGES} message(s).")
    LOG.info("Press CTRL+C to stop early.\n")

    consumed_count = 0
    skipped_count = 0

    while consumed_count + skipped_count < MAX_MESSAGES:
        row = consume_kafka_message(
            consumer=consumer,
            timeout_seconds=TIMEOUT_SECONDS,
        )

        if row is None:
            LOG.info(f"No message received within {TIMEOUT_SECONDS}s timeout.")
            LOG.info("Producer finished or paused. Stopping consumer.")
            break

        LOG.info(f"Raw message: {row}")

        validated, rejection_reason = process_message(
            row,
            stats=stats,
            figure=figure,
            axis=axis,
            x_values=x_values,
            y_values=y_values
        )

        if validated is None:
            skipped_count += 1

            rejected_row = {
                field: row.get(field, "") for field in BITCOIN_REQUIRED_FIELDS
            }
            rejected_row["rejection_reason"] = (
                rejection_reason or "Unknown validation error"
            )

            append_csv_row(
                path=REJECTED_CSV,
                row=rejected_row,
                fieldnames=REJECTED_FIELDNAMES,
            )

            write_rejected_record(
                OUTPUT_DB,
                row,
                rejection_reason or "Unknown validation error",
            )

            LOG.warning("MESSAGE REJECTED")
            LOG.warning(f"reason={rejection_reason}")
            LOG.warning(f"skipped={skipped_count}")
            continue

        write_valid_record(OUTPUT_DB, validated)
        LOG.info("Wrote valid record to DuckDB")
        LOG.info(f"  symbol={validated['symbol']}")
        LOG.info(f"  price_usd={validated['price']}")

        append_csv_row(
            path=VALID_CSV,
            row={field: validated.get(field, "") for field in BITCOIN_FIELDNAMES},
            fieldnames=BITCOIN_FIELDNAMES,
        )

        consumed_count += 1
        LOG.info("MESSAGE ACCEPTED")
        LOG.info(f"symbol={validated['symbol']}")
        LOG.info(f"price=${validated['price']}")
        LOG.info(f"consumed={consumed_count}")

    return consumed_count, skipped_count


def save_artifacts(figure: Any) -> None:
    """Save output artifact locations."""
    LOG.info("Saving artifacts...")
    save_live_chart(figure=figure, chart_path=OUTPUT_CHART)
    log_path(LOG, "WROTE OUTPUT_CHART", OUTPUT_CHART)
    log_path(LOG, "WROTE VALID_CSV", VALID_CSV)
    log_path(LOG, "WROTE REJECTED_CSV", REJECTED_CSV)
    log_path(LOG, "WROTE OUTPUT_DB", OUTPUT_DB)

# ==========================================================
# DEFINE EXIT AND CLEANUP HELPERS
# ==========================================================


def log_summary(
    consumed_count: int,
    skipped_count: int,
    settings: KafkaSettings,
) -> None:
    """Log final summary statistics."""
    LOG.info("Summary:")
    LOG.info(f"Consumed {consumed_count} message(s) from topic {settings.topic!r}.")
    LOG.info(f"Skipped  {skipped_count} message(s).")
    log_path(LOG, "VALID_CSV", VALID_CSV)
    log_path(LOG, "REJECTED_CSV", REJECTED_CSV)
    log_path(LOG, "OUTPUT_DB", OUTPUT_DB)

    LOG.info("========================")
    LOG.info("Consumer executed successfully!")
    LOG.info("========================")


# ==========================================================
# MAIN FUNCTION
# ==========================================================


def main() -> None:
    """Main entry point for the Kafka consumer."""
    log_paths()

    LOG.info("========================")
    LOG.info("SECTION A. Acquire")
    LOG.info("========================")

    settings = load_settings()
    verify_connection(settings)
    verify_topic(settings)
    consumer = get_kafka_consumer(settings)

    LOG.info("========================")
    LOG.info("SECTION C. Consume and Process Messages")
    LOG.info("========================")

    initialize_output()

    consumed_count = 0
    skipped_count = 0

    try:

        figure, axis, x_values, y_values, stats = initialize_output()

        consumed_count, skipped_count = consume_messages(
            consumer,
            stats=stats,
            figure=figure,
            axis=axis,
            x_values=x_values,
            y_values=y_values,
        )

    finally:
        consumer.close()
        LOG.info("Kafka consumer closed.")

    save_artifacts()

    LOG.info("========================")
    LOG.info("SECTION E. Exit")
    LOG.info("========================")

    log_summary(consumed_count, skipped_count, settings)


if __name__ == "__main__":
    main()
