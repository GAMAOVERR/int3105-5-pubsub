"""Chương trình Học phí (Consumer) - cộng số tín chỉ x đơn giá và in tổng tiền."""

from __future__ import annotations

import argparse
from pathlib import Path
from typing import Any

from common import (
    DATA_DIR,
    DEFAULT_DON_GIA,
    configure_utf8_console,
    connect_rabbitmq,
    consume_forever,
    format_vnd,
    load_json,
    parse_message,
    save_json,
    setup_consumer_queue,
)

DEFAULT_QUEUE = "q_hoc_phi"
STATE_PATH = DATA_DIR / "hoc_phi_state.json"


class HocPhiProcessor:
    """Stateful tuition calculator with optional message-ID deduplication."""

    def __init__(
        self,
        state_path: Path = STATE_PATH,
        don_gia: int = DEFAULT_DON_GIA,
        dedup: bool = True,
    ) -> None:
        self.state_path = state_path
        self.don_gia = don_gia
        self.dedup = dedup
        self.state: dict[str, Any] = load_json(
            self.state_path, {"tong_tien": {}, "processed_ids": []}
        )

    def process(self, payload: dict[str, Any]) -> tuple[bool, str]:
        """Process a registration notification and return (applied, log_line)."""
        msg_id = payload["ma_thong_bao"]
        ma_sv = payload["ma_sv"]
        ma_mon = payload["ma_mon"]
        so_tin_chi = int(payload["so_tin_chi"])

        processed_ids: list[str] = self.state.setdefault("processed_ids", [])
        tong_tien: dict[str, int] = self.state.setdefault("tong_tien", {})

        if self.dedup and msg_id in processed_ids:
            current_total = int(tong_tien.get(ma_sv, 0))
            return (
                False,
                f"[Học phí] [BỎ QUA TRÙNG] ma_thong_bao={msg_id} đã được xử lý trước đó | "
                f"Tổng tiền SV {ma_sv} giữ nguyên: {format_vnd(current_total)}",
            )

        tien_mon = so_tin_chi * self.don_gia
        new_total = int(tong_tien.get(ma_sv, 0)) + tien_mon
        tong_tien[ma_sv] = new_total
        if msg_id not in processed_ids:
            processed_ids.append(msg_id)
        save_json(self.state_path, self.state)

        return (
            True,
            f"[Học phí] SV {ma_sv} | Môn {ma_mon} ({so_tin_chi} TC x {format_vnd(self.don_gia)} = "
            f"+{format_vnd(tien_mon)}) | Tổng tiền: {format_vnd(new_total)} "
            f"[ma_thong_bao={msg_id}]",
        )


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Chương trình Học phí (Consumer) tính tổng học phí theo tín chỉ."
    )
    parser.add_argument(
        "--don-gia",
        type=int,
        default=DEFAULT_DON_GIA,
        help=f"Đơn giá mỗi tín chỉ (mặc định: {DEFAULT_DON_GIA})",
    )
    parser.add_argument(
        "--no-dedup",
        action="store_true",
        help="Tắt chống trùng lặp theo ma_thong_bao (để minh họa lỗi cộng 2 lần ở Câu 5)",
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
        help="Dùng hàng đợi tạm không bền vững (để minh họa mất tin ở Câu 3)",
    )
    parser.add_argument("--queue", help="Tên hàng đợi tùy chỉnh")
    parser.add_argument(
        "--reset",
        action="store_true",
        help="Xóa dữ liệu học phí đã lưu trước khi chạy",
    )
    return parser.parse_args()


def main() -> None:
    configure_utf8_console()
    args = parse_args()

    if args.reset and STATE_PATH.exists():
        STATE_PATH.unlink()
        print("[Học phí] Đã xóa trạng thái học phí cũ.")

    processor = HocPhiProcessor(
        state_path=STATE_PATH,
        don_gia=args.don_gia,
        dedup=not args.no_dedup,
    )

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
        f"[Học phí] Đang lắng nghe trên queue='{queue_name}' "
        f"(durable={is_durable}, don_gia={format_vnd(args.don_gia)}, "
        f"dedup={not args.no_dedup}). Nhấn Ctrl+C để dừng."
    )

    def on_message(ch: Any, method: Any, _properties: Any, body: bytes) -> None:
        try:
            payload = parse_message(body)
            _applied, log_line = processor.process(payload)
            print(log_line)
        except Exception as exc:
            print(f"[Học phí] [LỖI] Không thể xử lý thông báo: {exc}")
        finally:
            ch.basic_ack(delivery_tag=method.delivery_tag)

    consume_forever(connection, channel, queue_name, on_message)


if __name__ == "__main__":
    main()
