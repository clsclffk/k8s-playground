"""
웹 터미널과 실습용 VM 간 연결 관리

- WebSocket으로 브라우저와 서버 연결
- SSH로 실습용 VM에 접속
- 터미널 입력과 출력 전달
- 모든 터미널 연결이 끊기면 실습 환경 삭제 요청
"""

import asyncio
import logging
from weakref import WeakValueDictionary
from uuid import UUID, uuid4

from fastapi import APIRouter, WebSocket, WebSocketDisconnect

from lab_manager import LabManager


router = APIRouter()

# 현재 프로세스의 Namespace별 연결 ID와 대상 노드
active_connections: dict[str, dict[UUID, str]] = {}


INITIAL_CONNECT_GRACE = 3
_ready_nodes: dict[str, set[str]] = {}
_locks: WeakValueDictionary[str, asyncio.Lock] = WeakValueDictionary()


def _lab_lock(namespace: str):
    return _locks.setdefault(namespace, asyncio.Lock())


async def request_lab_deletion(
    manager,
    namespace,
    *,
    expected_connections=None,
    resource_version=None,
    require_idle=False,
):
    # 새로운 연결이 들어오는 도중 실습 환경이 삭제되지 않도록 보호
    async with _lab_lock(namespace):
        if require_idle and active_connections.get(namespace):
            return False
        if expected_connections is not None and (
            active_connections.get(namespace) is not expected_connections
            or expected_connections
            or namespace not in _ready_nodes
        ):
            return False

        phase = await asyncio.to_thread(manager.get_lab_phase, namespace)
        if phase in ("creating", "ready", "active"):
            options = (
                {}
                if resource_version is None
                else {"resource_version": resource_version}
            )
            await asyncio.to_thread(manager.delete_lab, namespace, **options)
        _ready_nodes.pop(namespace, None)
        return phase is not None


async def _disconnect(manager, namespace, connection_id):
    connections = active_connections[namespace]
    del connections[connection_id]
    if connections:
        return

    try:
        ready = _ready_nodes.get(namespace)
        if not ready:
            return
        if len(ready) == 1:
            # 첫 번째 터미널이 먼저 끊어진 경우 두 번째 터미널 연결을 위해 3초 대기
            await asyncio.sleep(INITIAL_CONNECT_GRACE)
        await request_lab_deletion(manager, namespace, expected_connections=connections)
    except Exception:
        logging.exception("Failed to delete disconnected lab %s", namespace)
    finally:
        if active_connections.get(namespace) is connections and not connections:
            active_connections.pop(namespace)
            _ready_nodes.pop(namespace, None)


@router.websocket("/ws/{namespace}/{node}")
async def terminal(websocket: WebSocket, namespace: str, node: str):

    await websocket.accept()

    connection_id = None
    ssh = None
    channel = None
    tasks = []

    try:
        manager = LabManager(trust_new_hosts=True)

        # 접속 대상 VM 결정
        node_map = {"master": manager.MASTER_NAME, "worker": manager.WORKER_NAME}

        if node not in node_map:
            await websocket.close(code=1008)
            return

        async with _lab_lock(namespace):
            phase = await asyncio.to_thread(manager.get_lab_phase, namespace)
            if phase != "active":
                await websocket.close(code=1008)
                return

            connection_id = uuid4()
            if not active_connections.get(namespace):
                active_connections[namespace] = {}
            active_connections[namespace][connection_id] = node

        # VM 상태 및 IP 조회
        ip = await asyncio.to_thread(manager.wait_for_vm, namespace, node_map[node])

        # SSH 접속
        ssh = await asyncio.to_thread(manager.connect_ssh, ip)

        # 대화형 터미널 생성
        channel = await asyncio.to_thread(
            ssh.invoke_shell, term="xterm-256color", width=120, height=30
        )

        async with _lab_lock(namespace):
            if namespace not in _ready_nodes:
                await asyncio.to_thread(manager.mark_connected, namespace)
            _ready_nodes.setdefault(namespace, set()).add(node)

        # 브라우저 → 실습용 VM
        async def receive_input():
            while True:
                data = await websocket.receive_text()

                await asyncio.to_thread(channel.sendall, data.encode("utf-8"))

        # 실습용 VM → 브라우저
        async def send_output():
            while True:
                if channel.recv_ready():
                    data = await asyncio.to_thread(channel.recv, 4096)

                    if not data:
                        break

                    await websocket.send_bytes(data)

                elif channel.closed or channel.exit_status_ready():
                    break

                else:
                    await asyncio.sleep(0.02)

        # 입력과 출력을 동시에 처리
        tasks = [
            asyncio.create_task(receive_input()),
            asyncio.create_task(send_output()),
        ]

        done, pending = await asyncio.wait(tasks, return_when=asyncio.FIRST_COMPLETED)

        for task in done:
            task.result()

    except WebSocketDisconnect:
        pass

    except Exception:
        try:
            await websocket.close(code=1011)
        except Exception:
            pass

    finally:
        try:
            await _close_terminal(websocket, channel, ssh, tasks)
        finally:
            if connection_id is not None:
                await _disconnect(manager, namespace, connection_id)


async def _close_terminal(websocket, channel, ssh, tasks):
    # SSH 채널 및 연결 종료
    if channel is not None:
        channel.close()

    if ssh is not None:
        ssh.close()

    # 남아 있는 비동기 작업 종료
    for task in tasks:
        task.cancel()

    if tasks:
        await asyncio.gather(*tasks, return_exceptions=True)

    try:
        await websocket.close()
    except Exception:
        pass
