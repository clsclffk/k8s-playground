"""
실습 환경 자동 회수 테스트

- 제한 시간을 넘긴 실습 환경만 삭제
- 삭제 실패 시 다음 검사 때 재시도
- 실습 환경 생성 및 최초 연결에 따른 Annotation 변경 확인
- Namespace 조회 실패 후 자동 회수 작업 재개 확인
"""

import asyncio
from datetime import datetime, timedelta, timezone
from unittest import IsolatedAsyncioTestCase
from unittest.mock import Mock, patch

from kubernetes.client import V1Namespace, V1ObjectMeta

import cleanup
import main
import terminal
from lab_manager import LabManager


# 테스트용 Namespace 생성 (기본값은 실습 시간이 끝난 상태)
def lab(name, expiry="2000-01-01T00:00:00Z", deleting=False):
    return V1Namespace(
        metadata=V1ObjectMeta(
            name=name,
            labels={"managed-by": "lab-manager"},
            annotations={LabManager.EXPIRY_ANNOTATION: expiry} if expiry else None,
            deletion_timestamp=expiry if deleting else None,
            uid=name,
            resource_version="42",
        )
    )


class CleanupTests(IsolatedAsyncioTestCase):
    def setUp(self):
        # 실제 Kubernetes 클러스터에 접속하지 않도록 초기화 과정 생략
        self.manager = LabManager.__new__(LabManager)
        self.api = self.manager.core_api = Mock()

        async def run_mock(func, *args, **kwargs):
            await asyncio.sleep(0)
            return func(*args, **kwargs)

        self.enterContext(patch.object(asyncio, "to_thread", run_mock))

    async def test_retry_and_filter(self):
        entries = [
            lab("failed"),
            lab("future", "2999-01-01T00:00:00Z"),
            lab("creating", None),
            lab("invalid", "bad"),
            lab("deleting", deleting=True),
            lab("expired"),
        ]
        self.api.list_namespace.return_value.items = entries
        self.api.read_namespace.side_effect = lambda name: next(
            ns for ns in entries if ns.metadata.name == name
        )
        # 첫 번째 삭제 요청만 실패하도록 설정
        self.api.delete_namespace.side_effect = [OSError(), None, None]
        with self.assertLogs("cleanup", level="WARNING"):
            await cleanup.cleanup_expired_labs(self.manager)
            entries.pop()  # 삭제에 성공한 expired를 목록에서 제거
            await cleanup.cleanup_expired_labs(self.manager)

        self.api.list_namespace.assert_called_with(
            label_selector="managed-by=lab-manager"
        )
        calls = self.api.delete_namespace.call_args_list
        self.assertEqual(
            [c.kwargs["name"] for c in calls], ["failed", "expired", "failed"]
        )
        conditions = calls[0].kwargs["body"].preconditions
        self.assertEqual(
            (conditions.uid, conditions.resource_version), ("failed", "42")
        )

    async def test_creation_and_first_connection_deadlines(self):
        now = datetime.now(timezone.utc)
        # 생성 중인 환경과 생성 제한 시간을 넘긴 환경
        building = lab("building", None)
        stalled = lab("stalled", None)
        for ns in (building, stalled):
            ns.metadata.annotations = {LabManager.CREATING_ANNOTATION: "true"}
            ns.metadata.creation_timestamp = now - timedelta(minutes=5)
        stalled.metadata.creation_timestamp = now - LabManager.CREATION_TIMEOUT

        waiting = lab("waiting", "2999-01-01T00:00:00Z")
        abandoned = lab("abandoned", "2999-01-01T00:00:00Z")
        connecting = lab("connecting", "2999-01-01T00:00:00Z")
        waiting.metadata.annotations[LabManager.CONNECT_BY_ANNOTATION] = (
            now + timedelta(minutes=1)
        ).isoformat()
        for ns in (abandoned, connecting):
            ns.metadata.annotations[LabManager.CONNECT_BY_ANNOTATION] = now.isoformat()

        entries = [building, stalled, waiting, abandoned, connecting, lab("ttl")]
        self.api.list_namespace.return_value.items = entries
        self.api.read_namespace.side_effect = {
            ns.metadata.name: ns for ns in entries
        }.get
        # 최초 연결 대기 시간이 지나도 연결 중이면 유지, 실습 시간이 끝나면 삭제
        active = {"connecting": {"a": "master"}, "ttl": {"b": "worker"}}
        with patch.dict(terminal.active_connections, active):
            await cleanup.cleanup_expired_labs(self.manager)
        calls = self.api.delete_namespace.call_args_list
        self.assertEqual(
            [c.kwargs["name"] for c in calls], ["stalled", "abandoned", "ttl"]
        )

    def test_lifecycle_annotations(self):
        self.manager.create_namespace("lab-test")
        metadata = self.api.create_namespace.call_args.kwargs["body"].metadata
        self.assertEqual(metadata.annotations[LabManager.CREATING_ANNOTATION], "true")
        # 최초 연결 제한 시간과 실습 만료 시간 계산을 위해 현재 시각 고정
        with patch("lab_manager.datetime") as clock:
            clock.now.return_value = datetime(2026, 1, 1, tzinfo=timezone.utc)
            self.manager.record_lab_expiry("lab-test")
        annotations = self.api.patch_namespace.call_args.kwargs["body"]["metadata"][
            "annotations"
        ]
        self.assertIsNone(annotations[LabManager.CREATING_ANNOTATION])
        self.assertEqual(
            annotations[LabManager.CONNECT_BY_ANNOTATION], "2026-01-01T00:10:00Z"
        )
        self.assertEqual(
            annotations[LabManager.EXPIRY_ANNOTATION], "2026-01-01T01:00:00Z"
        )
        self.manager.mark_connected("lab-test")
        self.api.patch_namespace.assert_called_with(
            name="lab-test",
            body={
                "metadata": {"annotations": {LabManager.CONNECT_BY_ANNOTATION: None}}
            },
        )

    async def test_lifespan_recovers_after_scan_error(self):
        scanned = asyncio.Event()

        def scan(*, label_selector):
            # 첫 번째 Namespace 조회만 실패하도록 설정
            if self.api.list_namespace.call_count == 1:
                raise OSError()
            scanned.set()
            return Mock(items=[])

        self.api.list_namespace.side_effect = scan
        with (
            patch.object(cleanup, "LabManager", return_value=self.manager),
            patch.object(cleanup, "CHECK_INTERVAL", 0.01),
            self.assertLogs("cleanup", level="ERROR"),
        ):
            async with main.app.router.lifespan_context(main.app):
                await asyncio.wait_for(scanned.wait(), 1)
                task = next(
                    t for t in asyncio.all_tasks() if t.get_name() == "lab-ttl-cleanup"
                )
            # 서버 종료 시 자동 회수 작업도 함께 종료되는지 확인
            self.assertTrue(task.cancelled())
