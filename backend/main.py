from fastapi import FastAPI, HTTPException
from kubernetes.client.exceptions import ApiException

from lab_manager import LabManager
from terminal import router as terminal_router

from pathlib import Path
from uuid import uuid4
from fastapi.staticfiles import StaticFiles
from fastapi.responses import FileResponse


app = FastAPI(title="K8s Playground")
app.include_router(terminal_router)

# 프론트엔드 디렉터리 경로
FRONTEND_DIR = Path(__file__).resolve().parent.parent / "frontend"

# 브라우저가 정적 파일을 요청하고 가져갈 수 있도록 설정
app.mount("/static", StaticFiles(directory=FRONTEND_DIR), name="static")


# 루트 경로(/) 접속 시 메인 페이지 반환
@app.get("/")
def index():
    return FileResponse(FRONTEND_DIR / "index.html")


# 서버 상태 확인
@app.get("/health")
def health():
    return {"status": "ok"}


# 실습 환경 생성
@app.post("/labs", status_code=201)
def create_lab():
    manager = LabManager(trust_new_hosts=True)
    # 사용자별 VM을 구분하여 관리하기 위한 Namespace 이름 자동 생성
    namespace = f"lab-{uuid4()}"

    try:
        return manager.create_lab(namespace)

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
def delete_lab(namespace: str):
    manager = LabManager(trust_new_hosts=True)

    if namespace not in manager.list_namespaces():
        raise HTTPException(status_code=404, detail="Lab not found")

    manager.delete_lab(namespace)

    return {"namespace": namespace, "status": "deleting"}
