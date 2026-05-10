-- urls: the source of truth for short_code -> long_url mappings.
-- short_code is the PK because every redirect lookup hits it.
CREATE TABLE IF NOT EXISTS urls (
    short_code   VARCHAR(7)  PRIMARY KEY,
    long_url     TEXT        NOT NULL,
    created_at   TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    expires_at   TIMESTAMPTZ NULL,
    user_id      BIGINT      NULL,
    click_count  BIGINT      NOT NULL DEFAULT 0
);

CREATE INDEX IF NOT EXISTS idx_urls_expires_at
    ON urls(expires_at)
    WHERE expires_at IS NOT NULL;

CREATE INDEX IF NOT EXISTS idx_urls_user_id
    ON urls(user_id)
    WHERE user_id IS NOT NULL;

-- available_keys: pre-generated unused short codes.
-- KGS inserts here; app servers DELETE...RETURNING to claim a batch atomically.
-- Delete (rather than mark claimed) keeps the table small and removes the need
-- for a sweeper. If a claiming app server crashes before persisting to urls,
-- the batch leaks. Keyspace is 62^7 = 3.5T so the leak is acceptable.
CREATE TABLE IF NOT EXISTS available_keys (
    short_code VARCHAR(7) PRIMARY KEY
);
