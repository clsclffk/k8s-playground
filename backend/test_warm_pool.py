"""
실습 환경 사전 생성 테스트

- 서버 시작 시 사전 생성과 사용자 요청 처리 확인
- 기존 환경이 있거나 서버가 동시에 시작할 때 중복 생성 방지
- 생성 완료 시 상태 변경 및 실패 시 리소스 정리 확인
"""

import asyncio
from threading import Event, get_ident
from unittest import IsolatedAsyncioTestCase
from unittest.mock import Mock, patch

from fastapi import HTTPException
from kubernetes.client.exceptions import ApiException

import main
import warm_pool
from lab_manager import LabManager


class WarmPoolTests(IsolatedAsyncioTestCase):
    def setUp(self):
        self.manager = self.enterContext(patch.object(warm_pool, "LabManager")).return_value
        self.manager.list_lab_metadata.return_value = []
        self.enterContext(patch.object(main, "cleanup_loop"))

    async def test_disabled_keeps_user_creation(self):
        with (
            patch.object(warm_pool, "WARM_POOL_ENABLED", False),
            patch.object(main, "LabManager") as factory,
        ):
            async with main.lifespan(main.app):
                main._allocate_lab()
            factory.return_value.create_lab.assert_called_once()
            self.manager.list_lab_metadata.assert_not_called()

    async def test_startup_allows_requests_and_blocks_creation(self):
        loop = asyncio.get_running_loop()
        started = loop.create_future()
        finish = Event()
        server_thread = get_ident()

        def create(namespace, *, prewarm):
            loop.call_soon_threadsafe(started.set_result, get_ident())
            finish.wait(timeout=3)

        self.manager.create_lab.side_effect = create
        with (
            patch.object(warm_pool, "WARM_POOL_ENABLED", True),
            patch.object(main, "LabManager") as factory,
        ):
            async with main.lifespan(main.app):
                try:
                    thread_id = await asyncio.wait_for(started, timeout=1)
                    self.assertNotEqual(thread_id, server_thread)
                    self.assertEqual(main.health(), {"status": "ok"})
                    factory.return_value.allocate_lab.return_value = None
                    with self.assertRaises(HTTPException) as error:
                        main._allocate_lab()
                    self.assertEqual(error.exception.status_code, 503)
                    factory.return_value.create_lab.assert_not_called()
                finally:
                    finish.set()

        self.manager.create_lab.assert_called_once_with(
            warm_pool.WARM_POOL_NAMESPACE, prewarm=True
        )

    async def test_existing_lab_skips_creation(self):
        self.manager.list_lab_metadata.return_value = [Mock(name="lab-existing")]
        await warm_pool.prepare_warm_pool()
        self.manager.create_lab.assert_not_called()

    async def test_list_failure_skips_creation(self):
        self.manager.list_lab_metadata.side_effect = OSError()
        with self.assertLogs("warm_pool", level="ERROR"):
            await warm_pool.prepare_warm_pool()
        self.manager.create_lab.assert_not_called()

    def mock_cluster(self):
        # 실제 클러스터와 SSH 연결 없이 create_lab의 상태 전환 경로 실행
        manager = LabManager.__new__(LabManager)
        warm_pool.LabManager.return_value = manager
        manager.list_lab_metadata = Mock(return_value=[])
        manager.ssh_key_path = manager.ssh_public_key_path = Mock()
        for method in (
            "create_namespace", "create_network_policy", "create_vms", "wait_for_vm",
            "connect_ssh", "setup_node", "init_master", "install_calico", "join_worker",
            "run_command", "mark_lab_ready", "record_lab_expiry", "delete_namespace",
        ):
            setattr(manager, method, Mock())
        manager.wait_for_vm.return_value = ("ip", "vmi-id")
        self.vmi_uids = {
            LabManager.MASTER_UID_ANNOTATION: "vmi-id",
            LabManager.WORKER_UID_ANNOTATION: "vmi-id",
        }
        self.enterContext(patch("lab_manager.print"))
        return manager

    async def test_prewarm_skips_active_and_deadlines(self):
        manager = self.mock_cluster()
        await warm_pool.prepare_warm_pool()
        manager.create_vms.assert_called_once_with(warm_pool.WARM_POOL_NAMESPACE)
        manager.join_worker.assert_called_once()
        manager.mark_lab_ready.assert_called_once_with(warm_pool.WARM_POOL_NAMESPACE, self.vmi_uids)
        manager.record_lab_expiry.assert_not_called()

    def test_user_lab_starts_deadlines(self):
        manager = self.mock_cluster()
        manager.create_lab("lab-test")
        manager.record_lab_expiry.assert_called_once_with("lab-test", vmi_uids=self.vmi_uids)
        manager.mark_lab_ready.assert_not_called()

    async def test_setup_or_ready_failure_cleans_up(self):
        for method in ("create_vms", "mark_lab_ready"):
            with self.subTest(method=method):
                manager = self.mock_cluster()
                getattr(manager, method).side_effect = OSError()
                with self.assertLogs("warm_pool", level="ERROR"):
                    await warm_pool.prepare_warm_pool()
                manager.delete_namespace.assert_called_once_with(
                    warm_pool.WARM_POOL_NAMESPACE
                )
                manager.record_lab_expiry.assert_not_called()

    async def test_namespace_conflict_preserves_existing_lab(self):
        manager = self.mock_cluster()
        manager.create_namespace.side_effect = ApiException(status=409)
        with self.assertLogs("warm_pool", level="ERROR"):
            await warm_pool.prepare_warm_pool()
        manager.create_vms.assert_not_called()
        manager.delete_namespace.assert_not_called()

    async def test_replenish_after_namespace_removed(self):
        # 생성, 대기, 사용, 삭제 중에는 모두 같은 Namespace가 조회됨
        loop = asyncio.get_running_loop()
        stop = asyncio.Event()
        self.manager.list_lab_metadata.side_effect = [[Mock(name="lab-existing")]] * 4 + [[]]

        def created(namespace, *, prewarm):
            loop.call_soon_threadsafe(stop.set)

        self.manager.create_lab.side_effect = created
        with (
            patch.object(warm_pool, "CHECK_INTERVAL", 0.01),
            self.assertLogs("warm_pool", level="INFO") as logs,
        ):
            await asyncio.wait_for(warm_pool.warm_pool_loop(stop), timeout=2)

        self.assertEqual(self.manager.list_lab_metadata.call_count, 5)
        self.manager.create_lab.assert_called_once_with(
            warm_pool.WARM_POOL_NAMESPACE, prewarm=True
        )
        self.assertIn("Starting warm pool", logs.output[0])
        self.assertIn("Warm pool lab ready", logs.output[-1])

    async def test_retry_after_failed_creation_and_cleanup(self):
        manager = self.mock_cluster()
        loop = asyncio.get_running_loop()
        stop = asyncio.Event()
        # 첫 생성 실패 후 Namespace가 삭제 중인 동안에는 재시도하지 않음
        manager.list_lab_metadata.side_effect = [[], [Mock(deletion_timestamp=True)], []]
        manager.create_vms.side_effect = [OSError(), None]
        manager.mark_lab_ready.side_effect = lambda name, uids: loop.call_soon_threadsafe(stop.set)

        with (
            patch.object(warm_pool, "CHECK_INTERVAL", 0.01),
            self.assertLogs("warm_pool", level="ERROR"),
        ):
            await asyncio.wait_for(warm_pool.warm_pool_loop(stop), timeout=2)

        self.assertEqual(manager.list_lab_metadata.call_count, 3)
        self.assertEqual(manager.create_namespace.call_count, 2)
        manager.delete_namespace.assert_called_once_with(warm_pool.WARM_POOL_NAMESPACE)
        manager.mark_lab_ready.assert_called_once_with(warm_pool.WARM_POOL_NAMESPACE, self.vmi_uids)

    async def test_shutdown_waits_for_creation_without_overlap(self):
        loop = asyncio.get_running_loop()
        started = asyncio.Event()
        finish = Event()
        completed = Event()

        def create(namespace, *, prewarm):
            loop.call_soon_threadsafe(started.set)
            if finish.wait(timeout=3):
                completed.set()

        self.manager.create_lab.side_effect = create

        async def run_server():
            async with main.lifespan(main.app):
                await asyncio.wait_for(started.wait(), timeout=1)
                # 검사 주기보다 오래 걸리는 생성 작업 재현
                await asyncio.sleep(0.05)

        with (
            patch.object(warm_pool, "WARM_POOL_ENABLED", True),
            patch.object(warm_pool, "CHECK_INTERVAL", 0.01),
        ):
            server = asyncio.create_task(run_server())
            try:
                await asyncio.wait_for(started.wait(), timeout=1)
                await asyncio.sleep(0.1)
                self.assertFalse(server.done())
                self.manager.list_lab_metadata.assert_called_once()
                self.manager.create_lab.assert_called_once()
            finally:
                finish.set()
                await asyncio.wait_for(server, timeout=1)

        self.assertTrue(completed.is_set())
        self.manager.create_lab.assert_called_once()

    async def test_shutdown_during_scan_skips_creation(self):
        loop = asyncio.get_running_loop()
        stop = asyncio.Event()

        def scan():
            loop.call_soon_threadsafe(stop.set)
            return []

        self.manager.list_lab_metadata.side_effect = scan
        await asyncio.wait_for(warm_pool.warm_pool_loop(stop), timeout=1)
        self.manager.create_lab.assert_not_called()
