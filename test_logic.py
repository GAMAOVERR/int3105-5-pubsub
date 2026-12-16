"""Unit tests for the RabbitMQ Pub/Sub course registration project."""

from __future__ import annotations

import json
import tempfile
import unittest
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import MagicMock

import pika

from common import EXCHANGE_NAME, SHARED_QUEUE_NAME, parse_message, setup_consumer_queue
from dang_ky import build_notification, publish_notification
from email_service import handle_email
from hoc_phi import HocPhiProcessor
from thoi_khoa_bieu import ThoiKhoaBieuProcessor
from thong_ke import ThongKeProcessor


class TestProducerAndTopology(unittest.TestCase):
    def test_build_notification_schema(self) -> None:
        payload = build_notification("SV001", "INT1434", 3)
        self.assertEqual(
            set(payload.keys()),
            {"ma_thong_bao", "ma_sv", "ma_mon", "so_tin_chi"},
        )
        self.assertTrue(payload["ma_thong_bao"].startswith("TB-"))
        self.assertEqual(payload["ma_sv"], "SV001")
        self.assertEqual(payload["ma_mon"], "INT1434")
        self.assertEqual(payload["so_tin_chi"], 3)

    def test_publish_notification_persistent_fanout(self) -> None:
        channel = MagicMock()
        payload = build_notification("SV001", "INT1434", 3, ma_thong_bao="TB-TEST-1")
        publish_notification(channel, payload)

        channel.basic_publish.assert_called_once()
        kwargs = channel.basic_publish.call_args.kwargs
        self.assertEqual(kwargs["exchange"], EXCHANGE_NAME)
        self.assertEqual(kwargs["routing_key"], "")
        decoded = parse_message(kwargs["body"])
        self.assertEqual(decoded, payload)
        props = kwargs["properties"]
        self.assertEqual(props.delivery_mode, pika.DeliveryMode.Persistent)
        self.assertEqual(props.message_id, "TB-TEST-1")

    def test_setup_consumer_queue_modes(self) -> None:
        # Default durable named queue
        ch_default = MagicMock()
        ch_default.queue_declare.return_value = SimpleNamespace(
            method=SimpleNamespace(queue="q_hoc_phi")
        )
        q_name, durable = setup_consumer_queue(ch_default, "q_hoc_phi")
        self.assertEqual(q_name, "q_hoc_phi")
        self.assertTrue(durable)
        ch_default.exchange_declare.assert_called_once_with(
            exchange=EXCHANGE_NAME, exchange_type="fanout", durable=True
        )
        ch_default.queue_declare.assert_called_once_with(
            queue="q_hoc_phi", durable=True, exclusive=False, auto_delete=False
        )
        ch_default.queue_bind.assert_called_once_with(
            exchange=EXCHANGE_NAME, queue="q_hoc_phi"
        )
        ch_default.basic_qos.assert_called_once_with(prefetch_count=1)

        # Temporary exclusive queue (--temp-queue)
        ch_temp = MagicMock()
        ch_temp.queue_declare.return_value = SimpleNamespace(
            method=SimpleNamespace(queue="amq.gen-123")
        )
        q_temp, durable_temp = setup_consumer_queue(
            ch_temp, "q_hoc_phi", temp_queue=True
        )
        self.assertEqual(q_temp, "amq.gen-123")
        self.assertFalse(durable_temp)
        ch_temp.queue_declare.assert_called_once_with(
            queue="", durable=False, exclusive=True, auto_delete=True
        )
        ch_temp.queue_bind.assert_called_once_with(
            exchange=EXCHANGE_NAME, queue="amq.gen-123"
        )

        # Shared queue (--shared-queue)
        ch_shared = MagicMock()
        ch_shared.queue_declare.return_value = SimpleNamespace(
            method=SimpleNamespace(queue=SHARED_QUEUE_NAME)
        )
        q_shared, durable_shared = setup_consumer_queue(
            ch_shared, "q_hoc_phi", shared_queue=True
        )
        self.assertEqual(q_shared, SHARED_QUEUE_NAME)
        self.assertTrue(durable_shared)
        ch_shared.queue_declare.assert_called_once_with(
            queue=SHARED_QUEUE_NAME, durable=True, exclusive=False, auto_delete=False
        )


class TestConsumersLogic(unittest.TestCase):
    def test_handle_email(self) -> None:
        payload = build_notification("SV001", "INT1434", 3, ma_thong_bao="TB-1")
        msg = handle_email(payload)
        self.assertIn("Đã gửi email cho SV SV001", msg)
        self.assertIn("INT1434", msg)
        self.assertIn("TB-1", msg)

    def test_hoc_phi_sum_persistence_and_dedup(self) -> None:
        with tempfile.TemporaryDirectory() as tmpdir:
            state_path = Path(tmpdir) / "hoc_phi.json"
            p1 = HocPhiProcessor(state_path=state_path, don_gia=500_000, dedup=True)

            applied1, _ = p1.process(
                build_notification("SV001", "INT1434", 3, ma_thong_bao="TB-1")
            )
            applied2, _ = p1.process(
                build_notification("SV001", "INT1306", 2, ma_thong_bao="TB-2")
            )
            self.assertTrue(applied1)
            self.assertTrue(applied2)
            self.assertEqual(p1.state["tong_tien"]["SV001"], 2_500_000)

            # Simulate restart by creating a new processor loading the saved file
            p2 = HocPhiProcessor(state_path=state_path, don_gia=500_000, dedup=True)
            applied_dup, msg_dup = p2.process(
                build_notification("SV001", "INT1434", 3, ma_thong_bao="TB-1")
            )
            self.assertFalse(applied_dup)
            self.assertIn("BỎ QUA TRÙNG", msg_dup)
            self.assertEqual(p2.state["tong_tien"]["SV001"], 2_500_000)

            # With dedup=False, resend double-charges
            p_no_dedup = HocPhiProcessor(
                state_path=state_path, don_gia=500_000, dedup=False
            )
            applied_again, _ = p_no_dedup.process(
                build_notification("SV001", "INT1434", 3, ma_thong_bao="TB-1")
            )
            self.assertTrue(applied_again)
            self.assertEqual(p_no_dedup.state["tong_tien"]["SV001"], 4_000_000)

    def test_thoi_khoa_bieu_and_dedup(self) -> None:
        with tempfile.TemporaryDirectory() as tmpdir:
            state_path = Path(tmpdir) / "tkb.json"
            proc = ThoiKhoaBieuProcessor(state_path=state_path, dedup=True)

            ok1, msg1 = proc.process(
                build_notification("SV001", "INT1434", 3, ma_thong_bao="TB-1")
            )
            ok2, msg2 = proc.process(
                build_notification("SV001", "INT1306", 2, ma_thong_bao="TB-2")
            )
            dup, msg_dup = proc.process(
                build_notification("SV001", "INT1434", 3, ma_thong_bao="TB-1")
            )
            self.assertTrue(ok1)
            self.assertTrue(ok2)
            self.assertFalse(dup)
            self.assertIn("INT1434", msg1)
            self.assertIn("INT1306", msg2)
            self.assertIn("BỎ QUA TRÙNG", msg_dup)
            self.assertEqual(len(proc.state["mon_theo_sv"]["SV001"]), 2)

    def test_thong_ke_enrollment_and_dedup(self) -> None:
        with tempfile.TemporaryDirectory() as tmpdir:
            state_path = Path(tmpdir) / "thong_ke.json"
            proc = ThongKeProcessor(state_path=state_path)

            ok1, _ = proc.process(
                build_notification("SV001", "INT1434", 3, ma_thong_bao="TB-1")
            )
            ok2, msg2 = proc.process(
                build_notification("SV002", "INT1434", 3, ma_thong_bao="TB-2")
            )
            dup, _ = proc.process(
                build_notification("SV001", "INT1434", 3, ma_thong_bao="TB-1")
            )
            self.assertTrue(ok1)
            self.assertTrue(ok2)
            self.assertFalse(dup)
            self.assertIn("2 SV", msg2)
            self.assertEqual(proc.state["sv_theo_mon"]["INT1434"], ["SV001", "SV002"])

    def test_parse_message_validation(self) -> None:
        bad = json.dumps({"ma_sv": "SV001"}).encode("utf-8")
        with self.assertRaises(ValueError):
            parse_message(bad)


if __name__ == "__main__":
    unittest.main()
