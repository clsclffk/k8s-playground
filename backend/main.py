"""
FastAPI 애플리케이션 진입점

- 사용자가 웹에 접속하면 프론트엔드에서 자동으로 실습 환경 생성 요청
- 사용자별 Kubernetes 클러스터 생성 함수 호출
"""

import asyncio
import logging
from contextlib import asynccontextmanager, suppress

from fastapi import FastAPI, HTTPException, Request
from kubernetes.client.exceptions import ApiException

import session_manager
import warm_pool
from cleanup import cleanup_loop
from lab_manager import LabManager
from terminal import owned_lab, request_lab_deletion, router as terminal_router

from pathlib import Path
from uuid import UUID, uuid4
from fastapi.staticfiles import StaticFiles
from fastapi.responses import FileResponse


logger = logging.getLogger(__name__)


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
def index(request: Request):
    response = FileResponse(FRONTEND_DIR / "index.html")
    try:
        UUID(request.cookies.get("browser_id", ""))
    except ValueError:
        response.set_cookie(
            key="browser_id",
            value=str(uuid4()),
            httponly=True,
            samesite="lax",
            path="/",
            secure=False,
        )
    return response


# 서버 상태 확인
@app.get("/health")
def health():
    return {"status": "ok"}


# 실습 환경 할당 또는 생성
@app.post("/labs", status_code=201)
def create_lab(request: Request):
    try:
        browser_id = UUID(request.cookies.get("browser_id", ""))
    except ValueError:
        raise HTTPException(status_code=400, detail="Missing or invalid browser_id")

    try:
        reserved = session_manager.reserve_session(browser_id)
    except Exception:
        logger.exception("Failed to reserve lab session")
        raise HTTPException(status_code=500, detail="Failed to reserve lab session")

    if not reserved:
        raise HTTPException(status_code=409, detail="Browser already has a lab session")

    # 예약에 성공한 요청만 실패 시 세션을 정리한다.
    activated = False
    uid = None
    try:
        manager, lab = _allocate_lab()
        namespace = lab["namespace"]
        uid = lab.pop("namespace_uid")
        if not uid:
            raise HTTPException(status_code=500, detail="Missing namespace UID")
        activated = session_manager.activate_session(browser_id, namespace, uid)
        if not activated:
            raise HTTPException(status_code=500, detail="Failed to activate lab session")
        # 기존 프론트엔드가 이 값을 WebSocket과 DELETE 경로에 그대로 전달한다.
        if warm_pool.WARM_POOL_ENABLED:
            lab["namespace"] = f"{namespace}.{uid}"
        return lab
    except HTTPException:
        raise
    except Exception:
        logger.exception("Failed to activate lab session")
        raise HTTPException(status_code=500, detail="Failed to activate lab session")
    finally:
        if not activated:
            if uid:
                try:
                    manager.delete_lab(namespace, uid=uid)
                except Exception:
                    logger.exception("Failed to roll back allocated lab %s", namespace)
            try:
                if not session_manager.release_session(browser_id):
                    logger.warning("No lab session found to release")
            except Exception:
                logger.exception("Failed to release lab session")


def _allocate_lab():
    try:
        manager = LabManager(trust_new_hosts=True)
        if warm_pool.WARM_POOL_ENABLED:
            lab = manager.allocate_lab()
            if lab is None:
                raise HTTPException(status_code=503, detail="No ready lab available")
            return manager, lab

        # 사용자별 VM을 구분하여 관리하기 위한 Namespace 이름 자동 생성
        namespace = f"lab-{uuid4()}"
        return manager, manager.create_lab(namespace)

    except HTTPException:
        raise

    except ValueError as e:
        raise HTTPException(status_code=400, detail=str(e))

    except ApiException as e:
        if e.status == 409:
            raise HTTPException(status_code=409, detail="Lab already exists")
        raise HTTPException(status_code=500, detail="Kubernetes API error")

    except Exception:
        logger.exception("Failed to create lab")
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

    namespace, _, uid = namespace.partition(".")
    metadata = manager.get_lab_metadata(namespace)
    if not metadata or (uid and uid != metadata.uid) or not manager.lab_phase_from_metadata(metadata):
        raise HTTPException(status_code=404, detail="Lab not found")

    return manager.get_lab_status(namespace)


# 실습 환경 삭제
@app.delete("/labs/{namespace}", status_code=202)
async def delete_lab(namespace: str, request: Request):
    manager = await asyncio.to_thread(LabManager, trust_new_hosts=True)

    key = await asyncio.to_thread(owned_lab, manager, namespace, request.cookies)
    if not key:
        raise HTTPException(status_code=404, detail="Lab not found")

    await request_lab_deletion(manager, key[0], uid=key[1])
    return {"namespace": namespace, "status": "deleting"}


if __name__ == "__main__":
    import uvicorn

    # 10초마다 Ping을 보내고 60초 동안 Pong이 오지 않으면 연결 종료
    uvicorn.run(app, ws_ping_interval=10, ws_ping_timeout=60)
