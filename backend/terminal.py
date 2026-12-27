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

import session_manager
from lab_manager import LabManager
from warm_pool import WARM_POOL_NAMESPACE


router = APIRouter()

# 현재 프로세스의 Namespace별 연결 ID와 대상 노드
active_connections: dict[tuple[str, str], dict[UUID, str]] = {}


INITIAL_CONNECT_GRACE = 3
_ready_nodes: dict[tuple[str, str], set[str]] = {}
_locks: WeakValueDictionary[str, asyncio.Lock] = WeakValueDictionary()


def _lab_lock(namespace: str):
    return _locks.setdefault(namespace, asyncio.Lock())


def owned_lab(manager, reference, cookies):
    """브라우저와 할당 당시의 Namespace UID가 모두 일치하는지 확인한다."""
    try:
        browser_id = UUID(cookies.get("browser_id", ""))
    except ValueError:
        return None
    namespace, _, expected_uid = reference.partition(".")
    if namespace == WARM_POOL_NAMESPACE and not expected_uid:
        return None
    metadata = manager.get_lab_metadata(namespace)
    if not metadata or not metadata.uid or (expected_uid and expected_uid != metadata.uid):
        return None
    if manager.lab_phase_from_metadata(metadata) != "active":
        return None
    if not session_manager.owns_session(browser_id, namespace, metadata.uid):
        return None
    return namespace, metadata.uid


async def request_lab_deletion(
    manager,
    namespace,
    *,
    uid,
    expected_connections=None,
    resource_version=None,
    require_idle=False,
):
    if not uid:
        raise ValueError("Missing namespace UID")
    key = (namespace, uid)
    async with _lab_lock(namespace):
        if require_idle and active_connections.get(key):
            return False
        if expected_connections is not None and (
            active_connections.get(key) is not expected_connections
            or expected_connections
            or key not in _ready_nodes
        ):
            return False

        await asyncio.to_thread(
            manager.delete_lab, namespace, uid=uid, resource_version=resource_version
        )
        _ready_nodes.pop(key, None)
        await asyncio.to_thread(session_manager.release_session_by_namespace, namespace, uid)
        return True


async def _disconnect(manager, key, connection_id):
    namespace, uid = key
    connections = active_connections[key]
    del connections[connection_id]
    if connections:
        return

    try:
        ready = _ready_nodes.get(key)
        if not ready:
            return
        if len(ready) == 1:
            await asyncio.sleep(INITIAL_CONNECT_GRACE)
        await request_lab_deletion(manager, namespace, uid=uid, expected_connections=connections)
    except Exception:
        logging.exception("Failed to delete disconnected lab %s", namespace)
    finally:
        if active_connections.get(key) is connections and not connections:
            active_connections.pop(key)
            _ready_nodes.pop(key, None)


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

        reference = namespace
        namespace = reference.partition(".")[0]
        async with _lab_lock(namespace):
            key = await asyncio.to_thread(owned_lab, manager, reference, websocket.cookies)
            if not key:
                await websocket.close(code=1008)
                return

            connection_id = uuid4()
            if not active_connections.get(key):
                active_connections[key] = {}
            active_connections[key][connection_id] = node

        # VM 상태 및 IP 조회
        ip = await asyncio.to_thread(manager.wait_for_vm, namespace, node_map[node])

        # SSH 접속
        ssh = await asyncio.to_thread(manager.connect_ssh, ip)

        # 대화형 터미널 생성
        channel = await asyncio.to_thread(
            ssh.invoke_shell, term="xterm-256color", width=120, height=30
        )

        async with _lab_lock(namespace):
            if key not in _ready_nodes:
                metadata = await asyncio.to_thread(manager.get_lab_metadata, namespace)
                if not metadata or metadata.uid != key[1] or metadata.deletion_timestamp:
                    return
                await asyncio.to_thread(
                    manager.mark_connected, namespace, resource_version=metadata.resource_version
                )
            _ready_nodes.setdefault(key, set()).add(node)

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
                await _disconnect(manager, key, connection_id)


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
