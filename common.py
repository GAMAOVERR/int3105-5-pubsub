"""Shared RabbitMQ helpers, configuration, and JSON persistence."""

from __future__ import annotations

import json
import os
import sys
from pathlib import Path
from typing import Any, Callable

import pika

RABBITMQ_HOST = os.environ.get("RABBITMQ_HOST", "localhost")
RABBITMQ_PORT = int(os.environ.get("RABBITMQ_PORT", "5672"))
RABBITMQ_USER = os.environ.get("RABBITMQ_USER", "guest")
RABBITMQ_PASS = os.environ.get("RABBITMQ_PASS", "guest")

EXCHANGE_NAME = "dang_ky_mon"
SHARED_QUEUE_NAME = "q_chung"
DEFAULT_DON_GIA = 500_000
DATA_DIR = Path(__file__).resolve().parent / "data"


def configure_utf8_console() -> None:
    """Reconfigure stdout and stderr to UTF-8 for Vietnamese output on Windows."""
    for stream in (sys.stdout, sys.stderr):
        reconfigure = getattr(stream, "reconfigure", None)
        if callable(reconfigure):
            reconfigure(encoding="utf-8", errors="replace")


def connect_rabbitmq() -> pika.BlockingConnection:
    """Connect to RabbitMQ using environment/default credentials."""
    credentials = pika.PlainCredentials(RABBITMQ_USER, RABBITMQ_PASS)
    parameters = pika.ConnectionParameters(
        host=RABBITMQ_HOST,
        port=RABBITMQ_PORT,
        credentials=credentials,
        heartbeat=30,
    )
    try:
        return pika.BlockingConnection(parameters)
    except pika.exceptions.AMQPConnectionError as exc:
        print(
            f"[Lỗi] Không thể kết nối RabbitMQ tại {RABBITMQ_HOST}:{RABBITMQ_PORT}. "
            "Hãy chắc chắn RabbitMQ đang chạy (ví dụ: `docker compose up -d`).",
            file=sys.stderr,
        )
        raise SystemExit(1) from exc


def declare_exchange(channel: Any) -> None:
    """Declare the durable fanout exchange used by all programs."""
    channel.exchange_declare(
        exchange=EXCHANGE_NAME,
        exchange_type="fanout",
        durable=True,
    )


def setup_consumer_queue(
    channel: Any,
    default_queue_name: str,
    *,
    temp_queue: bool = False,
    shared_queue: bool = False,
    custom_queue: str | None = None,
) -> tuple[str, bool]:
    """Declare and bind a consumer queue to the fanout exchange.

    Returns (actual_queue_name, is_durable).
    """
    declare_exchange(channel)

    if temp_queue:
        result = channel.queue_declare(
            queue="",
            durable=False,
            exclusive=True,
            auto_delete=True,
        )
        actual_queue = result.method.queue
        is_durable = False
    else:
        q_name = custom_queue or (
            SHARED_QUEUE_NAME if shared_queue else default_queue_name
        )
        result = channel.queue_declare(
            queue=q_name,
            durable=True,
            exclusive=False,
            auto_delete=False,
        )
        actual_queue = result.method.queue or q_name
        is_durable = True

    channel.queue_bind(exchange=EXCHANGE_NAME, queue=actual_queue)
    channel.basic_qos(prefetch_count=1)
    return actual_queue, is_durable


def consume_forever(
    connection: Any,
    channel: Any,
    queue_name: str,
    on_message: Callable[..., Any],
) -> None:
    """Consume messages with manual ack and responsive Ctrl+C handling on Windows."""
    channel.basic_consume(
        queue=queue_name,
        on_message_callback=on_message,
        auto_ack=False,
    )
    try:
        while connection.is_open:
            connection.process_data_events(time_limit=0.5)
    except KeyboardInterrupt:
        print("\nĐã dừng chương trình theo yêu cầu (Ctrl+C).")
    finally:
        try:
            if channel.is_open:
                channel.close()
        except Exception:
            pass
        try:
            if connection.is_open:
                connection.close()
        except Exception:
            pass


def parse_message(body: bytes) -> dict[str, Any]:
    """Parse a JSON notification payload and validate required fields."""
    data = json.loads(body.decode("utf-8"))
    required = ("ma_thong_bao", "ma_sv", "ma_mon", "so_tin_chi")
    missing = [k for k in required if k not in data]
    if missing:
        raise ValueError(f"Thiếu trường bắt buộc trong thông báo: {', '.join(missing)}")
    return data


def load_json(path: Path, default: Any) -> Any:
    """Load JSON from disk, returning a fresh copy of default if absent."""
    if not path.exists():
        return json.loads(json.dumps(default))
    with path.open("r", encoding="utf-8") as f:
        return json.load(f)


def save_json(path: Path, data: Any) -> None:
    """Persist JSON data to disk using UTF-8 encoding."""
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", encoding="utf-8") as f:
        json.dump(data, f, ensure_ascii=False, indent=2)


def format_vnd(amount: int) -> str:
    """Format an integer amount in Vietnamese Dong."""
    return f"{amount:,} VNĐ"
