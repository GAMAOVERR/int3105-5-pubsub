"""Chương trình Thống kê sĩ số từng môn (Consumer mở rộng cho Câu 4)."""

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

DEFAULT_QUEUE = "q_thong_ke"
STATE_PATH = DATA_DIR / "thong_ke_state.json"


class ThongKeProcessor:
    """Stateful course enrollment counter subscribed independently to the fanout exchange."""

    def __init__(self, state_path: Path = STATE_PATH, dedup: bool = True) -> None:
        self.state_path = state_path
        self.dedup = dedup
        self.state: dict[str, Any] = load_json(
            self.state_path, {"sv_theo_mon": {}, "processed_ids": []}
        )

    def process(self, payload: dict[str, Any]) -> tuple[bool, str]:
        """Update enrollment count for the course and return formatted summary."""
        msg_id = payload["ma_thong_bao"]
        ma_sv = payload["ma_sv"]
        ma_mon = payload["ma_mon"]

        processed_ids: list[str] = self.state.setdefault("processed_ids", [])
        sv_theo_mon: dict[str, list[str]] = self.state.setdefault("sv_theo_mon", {})

        if self.dedup and msg_id in processed_ids:
            count = len(sv_theo_mon.get(ma_mon, []))
            return (
                False,
                f"[Thống kê] [BỎ QUA TRÙNG] ma_thong_bao={msg_id} | "
                f"Môn {ma_mon} giữ nguyên sĩ số: {count} SV",
            )

        students = sv_theo_mon.setdefault(ma_mon, [])
        if ma_sv not in students:
            students.append(ma_sv)
        if msg_id not in processed_ids:
            processed_ids.append(msg_id)
        save_json(self.state_path, self.state)

        all_counts = ", ".join(
            f"{m}: {len(svs)} SV" for m, svs in sorted(sv_theo_mon.items())
        )
        return (
            True,
            f"[Thống kê] Môn {ma_mon} vừa thêm SV {ma_sv} -> Sĩ số hiện tại: "
            f"{len(students)} SV | Toàn bảng: [{all_counts}] [ma_thong_bao={msg_id}]",
        )


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Chương trình Thống kê sĩ số từng môn (Consumer mở rộng - Câu 4)."
    )
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument(
        "--shared-queue",
        action="store_true",
        help="Dùng chung hàng đợi q_chung",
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
        help="Xóa dữ liệu thống kê đã lưu trước khi chạy",
    )
    return parser.parse_args()


def main() -> None:
    configure_utf8_console()
    args = parse_args()

    if args.reset and STATE_PATH.exists():
        STATE_PATH.unlink()
        print("[Thống kê] Đã xóa dữ liệu thống kê cũ.")

    processor = ThongKeProcessor(state_path=STATE_PATH)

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
        f"[Thống kê] Đang lắng nghe trên queue='{queue_name}' "
        f"(durable={is_durable}). Nhấn Ctrl+C để dừng."
    )

    def on_message(ch: Any, method: Any, _properties: Any, body: bytes) -> None:
        try:
            payload = parse_message(body)
            _applied, log_line = processor.process(payload)
            print(log_line)
        except Exception as exc:
            print(f"[Thống kê] [LỖI] Không thể xử lý thông báo: {exc}")
        finally:
            ch.basic_ack(delivery_tag=method.delivery_tag)

    consume_forever(connection, channel, queue_name, on_message)


if __name__ == "__main__":
    main()
