"""Chương trình Email (Consumer) - nhận thông báo và in xác nhận gửi email."""

from __future__ import annotations

import argparse
from typing import Any

from common import (
    configure_utf8_console,
    connect_rabbitmq,
    consume_forever,
    parse_message,
    setup_consumer_queue,
)

DEFAULT_QUEUE = "q_email"


def handle_email(payload: dict[str, Any]) -> str:
    """Format the email confirmation message for a registration payload."""
    return (
        f"Đã gửi email cho SV {payload['ma_sv']}: "
        f"đăng ký môn {payload['ma_mon']} ({payload['so_tin_chi']} tín chỉ) "
        f"[ma_thong_bao={payload['ma_thong_bao']}]"
    )


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Chương trình Email (Consumer) lắng nghe thông báo đăng ký môn."
    )
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument(
        "--shared-queue",
        action="store_true",
        help="Dùng chung hàng đợi q_chung (thử nghiệm Câu 2)",
    )
    mode.add_argument(
        "--temp-queue",
        action="store_true",
        help="Dùng hàng đợi tạm exclusive/auto-delete",
    )
    parser.add_argument("--queue", help="Tên hàng đợi tùy chỉnh")
    return parser.parse_args()


def main() -> None:
    configure_utf8_console()
    args = parse_args()

    connection = connect_rabbitmq()
    channel = connection.channel()
    queue_name, is_durable = setup_consumer_queue(
        channel,
        DEFAULT_QUEUE,
        temp_queue=args.temp_queue,
        shared_queue=args.shared_queue,
        custom_queue=args.queue,
    )

    print(
        f"[Email] Đang lắng nghe trên queue='{queue_name}' "
        f"(durable={is_durable}). Nhấn Ctrl+C để dừng."
    )

    def on_message(ch: Any, method: Any, _properties: Any, body: bytes) -> None:
        try:
            payload = parse_message(body)
            print(f"[Email] {handle_email(payload)}")
        except Exception as exc:
            print(f"[Email] [LỖI] Không thể xử lý thông báo: {exc}")
        finally:
            ch.basic_ack(delivery_tag=method.delivery_tag)

    consume_forever(connection, channel, queue_name, on_message)


if __name__ == "__main__":
    main()
