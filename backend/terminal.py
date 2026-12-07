import asyncio

from fastapi import APIRouter, WebSocket, WebSocketDisconnect

from lab_manager import LabManager


router = APIRouter()


@router.websocket("/ws/{namespace}/{node}")
async def terminal(websocket: WebSocket, namespace: str, node: str):

    await websocket.accept()

    ssh = None
    channel = None
    tasks = []

    try:
        manager = LabManager(trust_new_hosts=True)

        # 실습 환경 존재 여부 확인
        namespaces = await asyncio.to_thread(manager.list_namespaces)

        if namespace not in namespaces:
            await websocket.close(code=1008)
            return

        # 접속 대상 VM 결정
        node_map = {"master": manager.MASTER_NAME, "worker": manager.WORKER_NAME}

        if node not in node_map:
            await websocket.close(code=1008)
            return

        # VM 상태 및 IP 조회
        ip = await asyncio.to_thread(manager.wait_for_vm, namespace, node_map[node])

        # SSH 접속
        ssh = await asyncio.to_thread(manager.connect_ssh, ip)

        # 대화형 터미널 생성
        channel = await asyncio.to_thread(
            ssh.invoke_shell, term="xterm-256color", width=120, height=30
        )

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
