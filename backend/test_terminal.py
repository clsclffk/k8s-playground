"""
웹 터미널 연결 및 실습 환경 삭제 테스트

- 마지막 WebSocket 연결이 끊기면 실습 환경 삭제
- SSH 접속 실패 시 실습 환경 유지
- Worker가 뒤늦게 연결되는 경우 실습 환경 유지
- 연결 종료와 삭제 요청이 겹치는 경우 중복 삭제 방지
"""

import asyncio
from unittest import IsolatedAsyncioTestCase
from unittest.mock import AsyncMock, Mock, patch

from uuid import uuid4

import main
import terminal


class TerminalTests(IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        # 테스트에서는 별도 스레드를 만들지 않고 다른 비동기 작업에 실행 기회만 제공
        async def run_mock(func, *args, **kwargs):
            await asyncio.sleep(0)
            return func(*args, **kwargs)

        self.enterContext(patch.object(asyncio, "to_thread", run_mock))
        self.manager = Mock(MASTER_NAME="master", WORKER_NAME="worker")
        self.sessions = self.enterContext(patch.object(terminal, "session_manager"))
        self.sessions.owns_session.return_value = True
        self.cookies = {"browser_id": str(uuid4())}
        self.request = Mock(cookies=self.cookies)
        self.manager.get_lab_metadata.return_value = Mock(uid="uid1", deletion_timestamp=None, resource_version="42")
        self.manager.lab_phase_from_metadata.return_value = "active"
        self.manager.delete_lab.side_effect = self.mark_deleting
        self.manager.wait_for_vm.return_value = "ip"
        channel = self.manager.connect_ssh.return_value.invoke_shell.return_value
        channel.recv_ready.return_value = False
        channel.closed = False
        channel.exit_status_ready.return_value = False
        for module in (terminal, main):
            self.enterContext(
                patch.object(module, "LabManager", return_value=self.manager)
            )
        self.enterContext(patch.object(terminal, "INITIAL_CONNECT_GRACE", 0.05))

    def mark_deleting(self, namespace, **kwargs):
        self.manager.lab_phase_from_metadata.return_value = "deleting"

    # 실제 브라우저 없이 WebSocket 연결 및 종료 재현
    async def connect(self, node):
        started = asyncio.Event()
        closed = asyncio.Event()

        async def receive():
            started.set()
            await closed.wait()
            raise terminal.WebSocketDisconnect()

        ws = AsyncMock(cookies=self.cookies)
        ws.receive_text.side_effect = receive
        task = asyncio.create_task(terminal.terminal(ws, "lab-test", node))
        await asyncio.wait_for(started.wait(), 2)

        async def disconnect():
            closed.set()
            await task

        return disconnect

    # Master와 Worker 연결이 모두 끊어져야 실습 환경 삭제
    async def test_last_connection(self):
        master = await self.connect("master")
        worker = await self.connect("worker")
        self.manager.mark_connected.assert_called_once_with("lab-test", resource_version="42")
        await master()
        self.manager.delete_lab.assert_not_called()
        await worker()
        self.sessions.release_session_by_namespace.assert_called_once_with("lab-test", "uid1")
        self.manager.delete_lab.assert_called_once_with("lab-test", uid="uid1", resource_version=None)
        self.assertNotIn(("lab-test", "uid1"), terminal.active_connections)

    # SSH 접속 실패 시 연결 기록만 정리
    async def test_failed_setup(self):
        self.manager.connect_ssh.side_effect = OSError()
        await terminal.terminal(AsyncMock(cookies=self.cookies), "lab-test", "master")
        self.manager.mark_connected.assert_not_called()
        self.manager.delete_lab.assert_not_called()
        self.assertNotIn(("lab-test", "uid1"), terminal.active_connections)

    # Master 연결이 끊어진 직후 Worker가 뒤늦게 연결되는 경우
    async def test_late_worker(self):
        master = await self.connect("master")
        closing = asyncio.create_task(master())
        while terminal.active_connections.get(("lab-test", "uid1")):
            await asyncio.sleep(0)
        worker = await self.connect("worker")
        await closing
        self.manager.delete_lab.assert_not_called()
        await worker()
        self.manager.delete_lab.assert_called_once_with("lab-test", uid="uid1", resource_version=None)

    # 두 터미널 연결 종료와 API 삭제 요청이 동시에 발생하는 경우
    async def test_delete_race(self):
        master = await self.connect("master")
        worker = await self.connect("worker")
        await asyncio.gather(master(), worker(), main.delete_lab("lab-test", self.request))
        self.manager.delete_lab.assert_called_once_with("lab-test", uid="uid1", resource_version=None)

    # 연결 종료로 삭제를 요청한 뒤 API로 다시 삭제를 요청하는 경우
    async def test_api_after_disconnect(self):
        master = await self.connect("master")
        await master()
        with self.assertRaises(main.HTTPException):
            await main.delete_lab("lab-test", self.request)
        self.manager.delete_lab.assert_called_once_with("lab-test", uid="uid1", resource_version=None)

    async def test_manual_delete(self):
        await main.delete_lab("lab-warm-pool.uid1", self.request)
        self.sessions.release_session_by_namespace.assert_called_once_with("lab-warm-pool", "uid1")

    async def test_stale_or_unowned_request(self):
        self.sessions.owns_session.return_value = False
        for reference in ("lab-warm-pool.old", "lab-warm-pool", "lab-warm-pool.uid1"):
            with self.assertRaises(main.HTTPException):
                await main.delete_lab(reference, self.request)
            await terminal.terminal(AsyncMock(cookies=self.cookies), reference, "master")
        self.sessions.owns_session.assert_called()
        self.manager.wait_for_vm.assert_not_called()
        self.manager.delete_lab.assert_not_called()
        self.sessions.release_session_by_namespace.assert_not_called()
