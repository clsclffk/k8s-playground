"""
FastAPI 실행 중 실습 환경이 없으면 1세트 사전 생성
"""

import asyncio
import logging
import os

from lab_manager import LabManager, warm_pool_health


logger = logging.getLogger(__name__)

WARM_POOL_ENABLED = os.getenv("WARM_POOL_ENABLED", "false").strip().lower() == "true"
# 여러 서버가 동시에 시작해도 하나의 Namespace만 생성되도록 이름 고정
WARM_POOL_NAMESPACE = "lab-warm-pool"
CHECK_INTERVAL = 10
HEALTH_TIMEOUT = 10
FAILURE_LIMIT = 3


async def check_ready_lab(manager, metadata):
    if (
        manager.lab_phase_from_metadata(metadata) != "ready"
        or not metadata.uid
        or not metadata.resource_version
    ):
        warm_pool_health.reset()
        return

    status = await asyncio.to_thread(manager.get_lab_status, metadata.name)
    matches = manager.check_vmi_uids(metadata, status)
    if matches is None:
        # 관리 클러스터 조회 실패는 실습 클러스터 장애로 집계하지 않음
        warm_pool_health.reset()
        return

    if matches:
        key = manager.health_key(metadata, status)
        master_ip = manager._running_vm_ip(status["master"])
        worker_ip = manager._running_vm_ip(status["worker"])
        healthy = False
        if master_ip and worker_ip:
            try:
                healthy = await asyncio.wait_for(
                    asyncio.to_thread(manager.check_cluster_health, master_ip),
                    timeout=HEALTH_TIMEOUT,
                )
            except Exception as exc:
                logger.warning("Warm pool health check error: %s", type(exc).__name__)

        failures = warm_pool_health.record(key, healthy)
        if healthy:
            return
        logger.warning("Warm pool health check failed (%s/%s)", failures, FAILURE_LIMIT)
        if failures < FAILURE_LIMIT:
            return

    # UID 불일치는 기존대로 즉시 교체하고, 상태 검사 실패는 3회 연속일 때 교체
    warm_pool_health.reset()
    await asyncio.to_thread(
        manager.delete_lab,
        metadata.name,
        uid=metadata.uid,
        resource_version=metadata.resource_version,
    )


async def prepare_warm_pool(stop: asyncio.Event | None = None):
    try:
        manager = await asyncio.to_thread(LabManager, trust_new_hosts=True)

        # 삭제 중인 Namespace도 VM 등 하위 리소스가 정리될 때까지 목록에 남음
        labs = await asyncio.to_thread(manager.list_lab_metadata)

        # 목록 조회 도중 서버 종료 요청이 들어오면 새 환경을 생성하지 않음
        if stop is not None and stop.is_set():
            return

        for metadata in labs:
            if metadata.name == WARM_POOL_NAMESPACE:
                await check_ready_lab(manager, metadata)
                return

        warm_pool_health.reset()
        if labs:
            return

        logger.info("Starting warm pool replenishment: %s", WARM_POOL_NAMESPACE)
        await asyncio.to_thread(manager.create_lab, WARM_POOL_NAMESPACE, prewarm=True)
        logger.info("Warm pool lab ready: %s", WARM_POOL_NAMESPACE)
    except Exception:
        warm_pool_health.reset()
        # 생성 도중 실패한 환경은 create_lab에서 정리하고 다음 검사 때 재시도
        logger.exception("Failed to replenish warm pool lab %s", WARM_POOL_NAMESPACE)


async def warm_pool_loop(stop: asyncio.Event):
    """서버 시작 시 즉시 검사하고 이후 10초마다 실습 환경 보충"""
    warm_pool_health.reset()
    while not stop.is_set():
        # 이전 생성 및 실패 정리가 끝난 후에만 다음 검사 진행
        await prepare_warm_pool(stop)
        try:
            await asyncio.wait_for(stop.wait(), timeout=CHECK_INTERVAL)
        except asyncio.TimeoutError:
            continue

    warm_pool_health.reset()
