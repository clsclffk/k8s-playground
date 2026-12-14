"""
FastAPI 애플리케이션 진입점

- 사용자가 웹에 접속하면 프론트엔드에서 자동으로 실습 환경 생성 요청
- 사용자별 Kubernetes 클러스터 생성 함수 호출
"""

import asyncio
from contextlib import asynccontextmanager, suppress

from fastapi import FastAPI, HTTPException
from kubernetes.client.exceptions import ApiException

import warm_pool
from cleanup import cleanup_loop
from lab_manager import LabManager
from terminal import request_lab_deletion, router as terminal_router

from pathlib import Path
from uuid import uuid4
from fastapi.staticfiles import StaticFiles
from fastapi.responses import FileResponse


@asynccontextmanager
async def lifespan(app: FastAPI):
    # 서버 시작 시 사용 시간이 끝난 실습 주기적 정리
    task = asyncio.create_task(cleanup_loop(), name="lab-ttl-cleanup")

    # Warm Pool 활성화 시 실습 환경 자동 보충
    pool_stop = asyncio.Event()
    pool_task = None
    if warm_pool.WARM_POOL_ENABLED:
        pool_task = asyncio.create_task(
            warm_pool.warm_pool_loop(pool_stop), name="lab-warm-pool"
        )

    try:
        yield
    finally:
        # 서버 종료 시 정리 작업도 함께 종료
        pool_stop.set()
        task.cancel()
        with suppress(asyncio.CancelledError):
            await task

        # 실행 중인 생성 스레드가 상태 기록 또는 실패 정리를 마칠 때까지 대기
        if pool_task is not None:
            await pool_task


app = FastAPI(title="K8s Playground", lifespan=lifespan)

# terminal.py에 정의한 웹 터미널 연결 경로 추가
app.include_router(terminal_router)

# 프론트엔드 디렉터리 경로
FRONTEND_DIR = Path(__file__).resolve().parent.parent / "frontend"

# 프론트엔드 정적파일 제공
app.mount("/static", StaticFiles(directory=FRONTEND_DIR), name="static")


# 웹 메인 페이지
@app.get("/")
def index():
    return FileResponse(FRONTEND_DIR / "index.html")


# 서버 상태 확인
@app.get("/health")
def health():
    return {"status": "ok"}


# 실습 환경 할당 또는 생성
@app.post("/labs", status_code=201)
def create_lab():
    manager = LabManager(trust_new_hosts=True)

    try:
        if warm_pool.WARM_POOL_ENABLED:
            lab = manager.allocate_lab()
            if lab is None:
                raise HTTPException(status_code=503, detail="No ready lab available")
            return lab

        # 사용자별 VM을 구분하여 관리하기 위한 Namespace 이름 자동 생성
        namespace = f"lab-{uuid4()}"
        return manager.create_lab(namespace)

    except HTTPException:
        raise

    except ValueError as e:
        raise HTTPException(status_code=400, detail=str(e))

    except ApiException as e:
        if e.status == 409:
            raise HTTPException(status_code=409, detail="Lab already exists")
        raise HTTPException(status_code=500, detail="Kubernetes API error")

    except Exception:
        import traceback

        traceback.print_exc()
        raise HTTPException(status_code=500, detail="Failed to create lab")


# 실습 환경 목록 조회
@app.get("/labs")
def list_labs():
    manager = LabManager(trust_new_hosts=True)

    return {"labs": manager.list_namespaces()}


# 특정 실습 환경 상태 조회
@app.get("/labs/{namespace}")
def get_lab(namespace: str):
    manager = LabManager(trust_new_hosts=True)

    if namespace not in manager.list_namespaces():
        raise HTTPException(status_code=404, detail="Lab not found")

    return manager.get_lab_status(namespace)


# 실습 환경 삭제
@app.delete("/labs/{namespace}", status_code=202)
async def delete_lab(namespace: str):
    manager = await asyncio.to_thread(LabManager, trust_new_hosts=True)

    if not await request_lab_deletion(manager, namespace):
        raise HTTPException(status_code=404, detail="Lab not found")

    return {"namespace": namespace, "status": "deleting"}


if __name__ == "__main__":
    import uvicorn

    # 10초마다 Ping을 보내고 60초 동안 Pong이 오지 않으면 연결 종료
    uvicorn.run(app, ws_ping_interval=10, ws_ping_timeout=60)
