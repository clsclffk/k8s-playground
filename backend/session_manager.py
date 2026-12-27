from uuid import UUID

from db import get_connection


def reserve_session(browser_id: UUID) -> bool:
    """실습 환경 할당 전 브라우저의 중복 요청 방지"""

    with get_connection() as conn:
        with conn.cursor() as cur:
            cur.execute(
                """
                INSERT INTO lab_sessions (browser_id, status)
                VALUES (%s, 'ALLOCATING')
                ON CONFLICT (browser_id) DO NOTHING
                RETURNING browser_id
                """,
                (browser_id,),
            )

            return cur.fetchone() is not None


def activate_session(browser_id: UUID, namespace: str, uid: str) -> bool:
    """실습 환경 할당 완료 후 사용 상태로 변경"""

    with get_connection() as conn:
        with conn.cursor() as cur:
            cur.execute(
                """
                UPDATE lab_sessions
                SET namespace = %s, namespace_uid = %s, status = 'ACTIVE'
                WHERE browser_id = %s
                  AND status = 'ALLOCATING'
                """,
                (namespace, uid, browser_id),
            )

            return cur.rowcount == 1


def release_session(browser_id: UUID) -> bool:
    """활성화되지 않은 예약만 삭제"""

    with get_connection() as conn:
        with conn.cursor() as cur:
            cur.execute(
                """
                DELETE FROM lab_sessions
                WHERE browser_id = %s AND status = 'ALLOCATING'
                """,
                (browser_id,),
            )

            return cur.rowcount == 1


def owns_session(browser_id: UUID, namespace: str, uid: str) -> bool:
    with get_connection() as conn:
        with conn.cursor() as cur:
            cur.execute(
                """
                SELECT 1 FROM lab_sessions
                WHERE browser_id = %s AND namespace = %s
                  AND namespace_uid = %s AND status = 'ACTIVE'
                """,
                (browser_id, namespace, uid),
            )
            return cur.fetchone() is not None


def release_session_by_namespace(namespace: str, uid: str | None) -> bool:
    """이전 실습의 지연된 삭제가 같은 이름의 새 실습에 영향을 주지 않도록 한다."""
    with get_connection() as conn:
        with conn.cursor() as cur:
            cur.execute(
                """
                DELETE FROM lab_sessions
                WHERE namespace = %s AND status = 'ACTIVE'
                  AND namespace_uid IS NOT DISTINCT FROM %s
                """,
                (namespace, uid),
            )
            return cur.rowcount == 1


def active_sessions():
    with get_connection() as conn:
        with conn.cursor() as cur:
            cur.execute(
                "SELECT namespace, namespace_uid FROM lab_sessions "
                "WHERE status = 'ACTIVE'"
            )
            return [(row["namespace"], row["namespace_uid"]) for row in cur]
