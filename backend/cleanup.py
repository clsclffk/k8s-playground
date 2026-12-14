"""
실습 환경 자동 회수

- 생성 시작 후 10분이 지나도 준비되지 않은 환경
- 사용자 할당 후 10분 동안 최초 연결이 없는 환경
- 실습 시간(60분)이 끝난 환경

삭제 실패 시 다음 검사 때 재시도
"""

import asyncio
import logging
from datetime import datetime, timezone

from lab_manager import LabManager
from terminal import request_lab_deletion


logger = logging.getLogger(__name__)
CHECK_INTERVAL = 10  # 실습 환경 만료 검사 주기(초)


def _deadline_passed(value, now):
    """현재 시각이 Namespace Annotation에 기록된 만료 시각을 지났는지 확인"""
    if not value:
        return False

    # UTC 시간 문자열을 datetime 객체로 변환
    timestamp = value[:-1] + "+00:00" if value.endswith("Z") else value
    deadline = datetime.fromisoformat(timestamp)

    if deadline.tzinfo is None:
        raise ValueError("Missing time zone")

    return deadline <= now


async def cleanup_expired_labs(manager: LabManager):
    """회수 대상 실습 환경 확인 및 삭제"""

    # 다른 요청이 막히지 않도록 별도 스레드에서 Namespace 목록 조회
    namespaces = await asyncio.to_thread(manager.list_lab_metadata)
    now = datetime.now(timezone.utc)

    for metadata in namespaces:
        # 생성 중이거나 사용자에게 할당된 환경만 시간 제한 검사
        phase = manager.lab_phase_from_metadata(metadata)
        if phase not in ("creating", "active"):
            continue

        annotations = metadata.annotations or {}

        try:
            # 실습 환경이 생성 중이면 생성 제한 시간(10분) 확인
            if phase == "creating":
                created = metadata.creation_timestamp

                # 생성 시각이 없거나 10분이 지나지 않았다면 삭제하지 않음
                if not created or now < created + manager.CREATION_TIMEOUT:
                    continue
                require_idle = True

            # 실습 시간(60분)이 지나면 WebSocket 연결 여부와 관계없이 삭제
            elif _deadline_passed(annotations.get(manager.EXPIRY_ANNOTATION), now):
                require_idle = False

            # 사용자 할당 후 10분 동안 WebSocket 연결이 없으면 삭제 대상
            elif _deadline_passed(annotations.get(manager.CONNECT_BY_ANNOTATION), now):
                require_idle = True

            else:
                continue

        except (ValueError, TypeError, OverflowError):
            # 시간 정보가 잘못되어 있으면 로그를 남기고 다음 Namespace 검사
            logger.warning("Invalid lab deadline for %s", metadata.name)
            continue

        try:
            # 조회 후 상태가 바뀐 Namespace 삭제 방지
            await request_lab_deletion(
                manager,
                metadata.name,
                resource_version=metadata.resource_version,
                require_idle=require_idle,
            )
        except Exception:
            # 삭제 실패 시 로그를 남기고 다음 Namespace 검사
            logger.exception("Failed to delete expired lab %s", metadata.name)


async def cleanup_loop():
    """FastAPI 실행 중 10초마다 실습 환경의 만료 여부를 확인"""
    loop = asyncio.get_running_loop()
    manager = None

    while True:
        started = loop.time()

        try:
            # 별도 스레드에서 LabManager 생성
            if manager is None:
                manager = await asyncio.to_thread(LabManager)

            await cleanup_expired_labs(manager)

        except Exception:
            # 검사 실패 시 다음 검사 때 LabManager 다시 생성
            logger.exception("Failed to scan lab namespaces")
            manager = None

        # 검사에 걸린 시간을 빼고 나머지 시간만 대기
        await asyncio.sleep(max(0, started + CHECK_INTERVAL - loop.time()))
