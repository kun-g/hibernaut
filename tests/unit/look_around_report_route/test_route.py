import tempfile
import unittest
from pathlib import Path

from switchboard.config import OutboundConfig
from switchboard.envelope import CanonicalEvent
from switchboard.outbound.gateway import OutboundGateway
from switchboard.store_sqlite import SwitchboardStore
from tests.support.switchboard_support import FakeClock


def report(**metadata: object) -> CanonicalEvent:
    return CanonicalEvent(
        source="hibernaut", event_type="execution.reported", external_id=f"r:{sorted(metadata.items())}",
        scope="user:main", correlation_key="look-around:config:look-around:2026-12-03T00:30:00+00:00",
        subject="巡视报告", body="巡视报告 2026-12-03：没有要你定的事。",
        metadata={"run_id": "r1", "session_id": "s1", "outcome_kind": "emit", **metadata},
    )


class TestMorningReportRoute(unittest.TestCase):
    def setUp(self) -> None:
        tmp = self.enterContext(tempfile.TemporaryDirectory())
        self.store = SwitchboardStore(str(Path(tmp) / "sb.db"))
        self.addCleanup(self.store.close)

    def gateway(self, **config: object) -> OutboundGateway:
        return OutboundGateway(self.store, {}, config=OutboundConfig(**config), clock=FakeClock())  # type: ignore[arg-type]

    def test_the_report_goes_where_approval_cards_go(self) -> None:
        gateway = self.gateway(approval_channel="feishu", approval_target="oc_kun", notify_target="oc_todo")
        msg = gateway.message_for_report(report(notify_approver=True))
        assert msg is not None
        self.assertEqual((msg.channel, dict(msg.target), msg.kind), ("feishu", {"chat_id": "oc_kun"}, "text"))
        self.assertEqual(msg.body_md, "巡视报告 2026-12-03：没有要你定的事。")

    def test_without_the_flag_or_an_approval_target_nothing_is_sent(self) -> None:
        self.assertIsNone(self.gateway(approval_target="oc_kun").message_for_report(report()))
        self.assertIsNone(self.gateway().message_for_report(report(notify_approver=True)))


if __name__ == "__main__":
    unittest.main()
