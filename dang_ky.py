"""Chương trình Đăng ký môn (Producer) - phát thông báo qua RabbitMQ fanout exchange."""

from __future__ import annotations

import argparse
import json
import uuid
from datetime import datetime
from pathlib import Path
from typing import Any

import pika

from common import (
    DATA_DIR,
    EXCHANGE_NAME,
    configure_utf8_console,
    connect_rabbitmq,
    declare_exchange,
    load_json,
    save_json,
)

HISTORY_PATH = DATA_DIR / "lich_su_dang_ky.json"

SAMPLE_COURSES: list[tuple[str, int]] = [
    ("INT1434", 3),
    ("INT1306", 3),
    ("INT1313", 2),
    ("INT1332", 4),
    ("INT1408", 3),
]


def generate_notification_id() -> str:
    """Create a unique notification ID like TB-YYYYMMDD-HHMMSS-ab12."""
    ts = datetime.now().strftime("%Y%m%d-%H%M%S")
    suffix = uuid.uuid4().hex[:4]
    return f"TB-{ts}-{suffix}"


def build_notification(
    ma_sv: str,
    ma_mon: str,
    so_tin_chi: int,
    ma_thong_bao: str | None = None,
) -> dict[str, Any]:
    """Build a course registration notification payload."""
    return {
        "ma_thong_bao": ma_thong_bao or generate_notification_id(),
        "ma_sv": ma_sv.strip(),
        "ma_mon": ma_mon.strip(),
        "so_tin_chi": int(so_tin_chi),
    }


def publish_notification(channel: Any, payload: dict[str, Any]) -> None:
    """Publish a persistent JSON notification to the fanout exchange."""
    body = json.dumps(payload, ensure_ascii=False).encode("utf-8")
    properties = pika.BasicProperties(
        delivery_mode=pika.DeliveryMode.Persistent,
        content_type="application/json",
        message_id=payload["ma_thong_bao"],
    )
    channel.basic_publish(
        exchange=EXCHANGE_NAME,
        routing_key="",
        body=body,
        properties=properties,
    )


def append_history(payload: dict[str, Any], history_path: Path = HISTORY_PATH) -> None:
    """Save a notification to history if its ID is not already stored."""
    history: list[dict[str, Any]] = load_json(history_path, [])
    if not any(item.get("ma_thong_bao") == payload["ma_thong_bao"] for item in history):
        history.append(payload)
        save_json(history_path, history)


def send_and_record(
    channel: Any,
    payload: dict[str, Any],
    *,
    is_resend: bool = False,
    history_path: Path = HISTORY_PATH,
) -> None:
    """Publish notification and record it in history."""
    publish_notification(channel, payload)
    if not is_resend:
        append_history(payload, history_path)
    tag = "GỬI LẠI" if is_resend else "ĐÃ GỬI"
    print(
        f"[Đăng ký] [{tag}] ma_thong_bao={payload['ma_thong_bao']} | "
        f"SV={payload['ma_sv']} | Môn={payload['ma_mon']} | "
        f"Tín chỉ={payload['so_tin_chi']}"
    )


def find_in_history(
    selector: str, history: list[dict[str, Any]]
) -> dict[str, Any] | None:
    """Find a notification by 1-based index or by exact ma_thong_bao."""
    if selector.isdigit():
        idx = int(selector) - 1
        if 0 <= idx < len(history):
            return history[idx]
    for item in history:
        if item.get("ma_thong_bao") == selector:
            return item
    return None


def print_history(history: list[dict[str, Any]]) -> None:
    """Display previously sent notifications."""
    if not history:
        print("Chưa có thông báo nào trong lịch sử.")
        return
    print("\n--- Lịch sử thông báo đã gửi ---")
    for i, item in enumerate(history, start=1):
        print(
            f"  {i}. [{item['ma_thong_bao']}] SV={item['ma_sv']} | "
            f"Môn={item['ma_mon']} | {item['so_tin_chi']} tín chỉ"
        )


def run_batch(channel: Any, ma_sv: str, count: int) -> None:
    """Send count sample courses for the given student."""
    for idx in range(count):
        base_mon, credits = SAMPLE_COURSES[idx % len(SAMPLE_COURSES)]
        ma_mon = base_mon if idx < len(SAMPLE_COURSES) else f"{base_mon}_{idx + 1}"
        payload = build_notification(ma_sv, ma_mon, credits)
        send_and_record(channel, payload)


def interactive_loop(channel: Any) -> None:
    """Run interactive CLI menu for sending and resending notifications."""
    while True:
        print(
            "\n=== CHƯƠNG TRÌNH ĐĂNG KÝ MÔN (PRODUCER) ===\n"
            "1. Đăng ký 1 môn mới\n"
            "2. Gửi lại thông báo cũ (giữ nguyên mã thông báo)\n"
            "3. Đăng ký nhanh 5 môn mẫu (dùng cho Câu 3)\n"
            "4. Xem lịch sử thông báo đã gửi\n"
            "0. Thoát"
        )
        choice = input("Chọn chức năng (0-4): ").strip()
        if choice == "0":
            print("Đã thoát chương trình Đăng ký.")
            break
        elif choice == "1":
            ma_sv = input("Nhập mã sinh viên (vd: SV001): ").strip() or "SV001"
            ma_mon = input("Nhập mã môn (vd: INT1434): ").strip() or "INT1434"
            raw_tc = input("Nhập số tín chỉ (vd: 3): ").strip() or "3"
            try:
                so_tin_chi = int(raw_tc)
            except ValueError:
                print("Số tín chỉ phải là số nguyên.")
                continue
            payload = build_notification(ma_sv, ma_mon, so_tin_chi)
            send_and_record(channel, payload)
        elif choice == "2":
            history = load_json(HISTORY_PATH, [])
            print_history(history)
            if not history:
                continue
            sel = input(
                "Nhập số thứ tự hoặc mã thông báo muốn gửi lại (Enter = mới nhất): "
            ).strip()
            target = history[-1] if sel == "" else find_in_history(sel, history)
            if target is None:
                print("Không tìm thấy thông báo phù hợp.")
                continue
            send_and_record(channel, target, is_resend=True)
        elif choice == "3":
            ma_sv = input("Nhập mã sinh viên (mặc định SV001): ").strip() or "SV001"
            run_batch(channel, ma_sv, 5)
        elif choice == "4":
            history = load_json(HISTORY_PATH, [])
            print_history(history)
        else:
            print("Lựa chọn không hợp lệ, vui lòng chọn từ 0 đến 4.")


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Chương trình Đăng ký môn (Producer) gửi thông báo qua RabbitMQ."
    )
    parser.add_argument("--sv", help="Mã sinh viên (vd: SV001)")
    parser.add_argument("--mon", help="Mã môn học (vd: INT1434)")
    parser.add_argument("--tin-chi", type=int, help="Số tín chỉ (vd: 3)")
    parser.add_argument("--id", dest="ma_thong_bao", help="Mã thông báo tùy chọn")
    parser.add_argument(
        "--batch",
        type=int,
        metavar="N",
        help="Gửi nhanh N môn mẫu cho sinh viên (mặc định --sv SV001)",
    )
    parser.add_argument(
        "--resend",
        metavar="INDEX_OR_ID",
        help="Gửi lại thông báo cũ theo số thứ tự hoặc mã thông báo",
    )
    parser.add_argument(
        "--resend-last",
        action="store_true",
        help="Gửi lại thông báo gần nhất (giữ nguyên mã thông báo)",
    )
    parser.add_argument(
        "--clear-history",
        action="store_true",
        help="Xóa lịch sử thông báo đã lưu",
    )
    return parser.parse_args()


def main() -> None:
    configure_utf8_console()
    args = parse_args()

    if args.clear_history:
        if HISTORY_PATH.exists():
            HISTORY_PATH.unlink()
        print("Đã xóa lịch sử thông báo.")
        if not any([args.sv and args.mon, args.batch, args.resend, args.resend_last]):
            return

    connection = connect_rabbitmq()
    channel = connection.channel()
    declare_exchange(channel)

    try:
        has_cli_action = False

        if args.sv or args.mon or args.tin_chi is not None:
            if not (args.sv and args.mon and args.tin_chi is not None):
                if args.batch is None:
                    raise SystemExit(
                        "Lỗi: cần cung cấp đủ --sv, --mon và --tin-chi để đăng ký 1 môn."
                    )
            else:
                has_cli_action = True
                payload = build_notification(
                    args.sv, args.mon, args.tin_chi, args.ma_thong_bao
                )
                send_and_record(channel, payload)

        if args.batch is not None:
            has_cli_action = True
            run_batch(channel, args.sv or "SV001", args.batch)

        if args.resend or args.resend_last:
            has_cli_action = True
            history = load_json(HISTORY_PATH, [])
            if not history:
                raise SystemExit("Chưa có lịch sử thông báo để gửi lại.")
            if args.resend_last:
                target = history[-1]
            else:
                target = find_in_history(args.resend, history)
            if target is None:
                raise SystemExit(
                    f"Không tìm thấy thông báo '{args.resend}' trong lịch sử."
                )
            send_and_record(channel, target, is_resend=True)

        if not has_cli_action:
            interactive_loop(channel)
    except KeyboardInterrupt:
        print("\nĐã dừng chương trình Đăng ký.")
    finally:
        if connection.is_open:
            connection.close()


if __name__ == "__main__":
    main()
