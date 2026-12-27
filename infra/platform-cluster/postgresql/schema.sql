CREATE TABLE IF NOT EXISTS lab_sessions (
    browser_id UUID PRIMARY KEY,
    namespace TEXT UNIQUE,
    status TEXT NOT NULL
        CHECK (status IN ('ALLOCATING', 'ACTIVE')),
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

-- 기존 테이블에도 적용. 재생성된 동일 이름의 Namespace를 구분한다.
ALTER TABLE lab_sessions ADD COLUMN IF NOT EXISTS namespace_uid TEXT;
