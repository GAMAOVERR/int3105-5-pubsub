"""Chương trình Thời khóa biểu (Consumer) - thêm môn và in danh sách môn đã đăng ký."""

from __future__ import annotations

import argparse
from pathlib import Path
from typing import Any

from common import (
    DATA_DIR,
    configure_utf8_console,
    connect_rabbitmq,
    consume_forever,
    load_json,
    parse_message,
    save_json,
    setup_consumer_queue,
)

DEFAULT_QUEUE = "q_thoi_khoa_bieu"
STATE_PATH = DATA_DIR / "tkb_state.json"


class ThoiKhoaBieuProcessor:
    """Stateful student schedule tracker with optional message-ID deduplication."""

    def __init__(self, state_path: Path = STATE_PATH, dedup: bool = True) -> None:
        self.state_path = state_path
        self.dedup = dedup
        self.state: dict[str, Any] = load_json(
            self.state_path, {"mon_theo_sv": {}, "processed_ids": []}
        )

    def process(self, payload: dict[str, Any]) -> tuple[bool, str]:
        """Add course to student schedule and return formatted summary."""
        msg_id = payload["ma_thong_bao"]
        ma_sv = payload["ma_sv"]
        ma_mon = payload["ma_mon"]
        so_tin_chi = int(payload["so_tin_chi"])

        processed_ids: list[str] = self.state.setdefault("processed_ids", [])
        mon_theo_sv: dict[str, list[dict[str, Any]]] = self.state.setdefault(
            "mon_theo_sv", {}
        )

        if self.dedup and msg_id in processed_ids:
            courses = mon_theo_sv.get(ma_sv, [])
            summary = ", ".join(
                f"{c['ma_mon']} ({c['so_tin_chi']} TC)" for c in courses
            )
            return (
                False,
                f"[Thời khóa biểu] [BỎ QUA TRÙNG] ma_thong_bao={msg_id} | "
                f"Danh sách môn của {ma_sv}: [{summary}]",
            )

        courses = mon_theo_sv.setdefault(ma_sv, [])
        courses.append({"ma_mon": ma_mon, "so_tin_chi": so_tin_chi})
        if msg_id not in processed_ids:
            processed_ids.append(msg_id)
        save_json(self.state_path, self.state)

        summary = ", ".join(f"{c['ma_mon']} ({c['so_tin_chi']} TC)" for c in courses)
        return (
            True,
            f"[Thời khóa biểu] Đã thêm môn {ma_mon} cho SV {ma_sv} | "
            f"Danh sách môn ({len(courses)}): [{summary}] [ma_thong_bao={msg_id}]",
        )


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Chương trình Thời khóa biểu quản lý danh sách môn."
    )
    parser.add_argument(
        "--no-dedup",
        action="store_true",
        help="Tắt chống trùng lặp theo ma_thong_bao",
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
    parser.add_argument(
        "--reset",
        action="store_true",
        help="Xóa thời khóa biểu đã lưu trước khi chạy",
    )
    return parser.parse_args()


def main() -> None:
    configure_utf8_console()
    args = parse_args()

    if args.reset and STATE_PATH.exists():
        STATE_PATH.unlink()
        print("[Thời khóa biểu] Đã xóa dữ liệu thời khóa biểu cũ.")

    processor = ThoiKhoaBieuProcessor(state_path=STATE_PATH, dedup=not args.no_dedup)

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
        f"[Thời khóa biểu] Đang lắng nghe trên queue='{queue_name}' "
        f"(durable={is_durable}, dedup={not args.no_dedup}). Nhấn Ctrl+C để dừng."
    )

    def on_message(ch: Any, method: Any, _properties: Any, body: bytes) -> None:
        try:
            payload = parse_message(body)
            _applied, log_line = processor.process(payload)
            print(log_line)
        except Exception as exc:
            print(f"[Thời khóa biểu] [LỖI] Không thể xử lý thông báo: {exc}")
        finally:
            ch.basic_ack(delivery_tag=method.delivery_tag)

    consume_forever(connection, channel, queue_name, on_message)


if __name__ == "__main__":
    main()
