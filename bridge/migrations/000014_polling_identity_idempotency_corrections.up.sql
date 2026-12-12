-- Migration 000014: Polling event feed, identity/origin metadata, message
-- edit/revocation tracking, and durable idempotent outbound send intents.
-- Purely additive on existing tables; safe for pre-000014 rows.

-- 1. Additive columns on messages.
ALTER TABLE messages
    ADD COLUMN IF NOT EXISTS account_jid         TEXT        NOT NULL DEFAULT '',
    ADD COLUMN IF NOT EXISTS chat_alt_jid        TEXT,
    ADD COLUMN IF NOT EXISTS sender_alt_jid      TEXT,
    ADD COLUMN IF NOT EXISTS mentioned_jids      TEXT[],
    ADD COLUMN IF NOT EXISTS mentions_known      BOOLEAN     NOT NULL DEFAULT FALSE,
    ADD COLUMN IF NOT EXISTS is_forwarded        BOOLEAN     NOT NULL DEFAULT FALSE,
    ADD COLUMN IF NOT EXISTS origin_kind         TEXT        NOT NULL DEFAULT 'unknown'
        CHECK (origin_kind IN ('external', 'manual_self', 'bridge_api', 'unknown')),
    ADD COLUMN IF NOT EXISTS origin_caller       TEXT,
    ADD COLUMN IF NOT EXISTS outbound_intent_key TEXT,
    ADD COLUMN IF NOT EXISTS capture_source      TEXT        NOT NULL DEFAULT 'legacy'
        CHECK (capture_source IN ('live', 'history_sync', 'outbound_api', 'legacy')),
    ADD COLUMN IF NOT EXISTS captured_at         TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
    ADD COLUMN IF NOT EXISTS revision            INT         NOT NULL DEFAULT 1
        CHECK (revision >= 1),
    ADD COLUMN IF NOT EXISTS last_edit_ts_ms     BIGINT,
    ADD COLUMN IF NOT EXISTS edited_at           TIMESTAMPTZ,
    ADD COLUMN IF NOT EXISTS is_revoked          BOOLEAN     NOT NULL DEFAULT FALSE,
    ADD COLUMN IF NOT EXISTS revoked_at          TIMESTAMPTZ,
    ADD COLUMN IF NOT EXISTS revoked_by          TEXT
        CHECK (revoked_by IS NULL OR revoked_by IN ('sender', 'admin', 'unknown')),
    ADD COLUMN IF NOT EXISTS revoked_actor_jid   TEXT;

-- One-time backfill on existing pre-000014 rows.
-- Deliberately leaves mentions_known = FALSE and mentioned_jids = NULL on
-- legacy rows so known empty mentions (mentions_known = TRUE, '{}'::text[])
-- remain strictly distinguishable from legacy unknown metadata.
UPDATE messages
SET origin_kind = CASE
    WHEN is_bridge_origin THEN 'bridge_api'
    WHEN NOT is_from_me THEN 'external'
    ELSE 'unknown'
END
WHERE capture_source = 'legacy';

CREATE INDEX IF NOT EXISTS idx_messages_chat_alt_jid
    ON messages (chat_alt_jid)
    WHERE chat_alt_jid IS NOT NULL;

CREATE INDEX IF NOT EXISTS idx_messages_sender_alt_jid
    ON messages (sender_alt_jid)
    WHERE sender_alt_jid IS NOT NULL;

CREATE INDEX IF NOT EXISTS idx_messages_not_revoked_chat_ts
    ON messages (chat_jid, timestamp DESC, id DESC)
    WHERE NOT is_revoked;

-- 2. Commit-ordered append-only event feed.
CREATE TABLE IF NOT EXISTS event_feed_head (
    id                SMALLINT    PRIMARY KEY CHECK (id = 1),
    last_seq          BIGINT      NOT NULL DEFAULT 0 CHECK (last_seq >= 0),
    min_available_seq BIGINT      NOT NULL DEFAULT 1 CHECK (min_available_seq >= 1),
    cursor_secret     TEXT        NOT NULL DEFAULT '',
    updated_at        TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp()
);

INSERT INTO event_feed_head (id, last_seq, min_available_seq)
VALUES (1, 0, 1)
ON CONFLICT (id) DO NOTHING;

CREATE TABLE IF NOT EXISTS bridge_events (
    event_seq         BIGINT      PRIMARY KEY,
    event_id          TEXT        NOT NULL UNIQUE,
    dedup_key         TEXT        NOT NULL UNIQUE,
    event_kind        TEXT        NOT NULL CHECK (
        event_kind IN (
            'message.live',
            'message.outbound',
            'message.history_sync',
            'message.edited',
            'message.revoked',
            'enrichment.transcription'
        )
    ),
    account_jid       TEXT        NOT NULL DEFAULT '',
    chat_jid          TEXT        NOT NULL,
    chat_alt_jid      TEXT,
    message_id        TEXT        NOT NULL,
    message_revision  INT         NOT NULL DEFAULT 1 CHECK (message_revision >= 1),
    message_timestamp TIMESTAMPTZ,
    captured_at       TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
    is_from_me        BOOLEAN     NOT NULL DEFAULT FALSE,
    origin_kind       TEXT        NOT NULL DEFAULT 'unknown' CHECK (
        origin_kind IN ('external', 'manual_self', 'bridge_api', 'unknown')
    ),
    origin_caller     TEXT,
    payload_json      JSONB
);

CREATE INDEX IF NOT EXISTS idx_bridge_events_chat_seq
    ON bridge_events (chat_jid, event_seq);

CREATE INDEX IF NOT EXISTS idx_bridge_events_chat_alt_seq
    ON bridge_events (chat_alt_jid, event_seq)
    WHERE chat_alt_jid IS NOT NULL;

CREATE INDEX IF NOT EXISTS idx_bridge_events_account_seq
    ON bridge_events (account_jid, event_seq);

CREATE INDEX IF NOT EXISTS idx_bridge_events_kind_seq
    ON bridge_events (event_kind, event_seq);

CREATE INDEX IF NOT EXISTS idx_bridge_events_captured_seq
    ON bridge_events (captured_at, event_seq);

-- Atomically allocates the next commit-ordered event_seq and inserts a
-- bridge_events row if p_dedup_key has not been recorded yet. Returns the new
-- event_seq (> 0), or 0 when deduplicated without advancing last_seq.
--
-- Holding FOR UPDATE on event_feed_head (id = 1) until transaction commit
-- serializes sequence allocation with commit order across all writers (bridge
-- and external enrichment workers), preventing sequence holes and commit-order
-- inversions.
CREATE OR REPLACE FUNCTION append_bridge_event(
    p_dedup_key         TEXT,
    p_event_kind        TEXT,
    p_account_jid       TEXT,
    p_chat_jid          TEXT,
    p_chat_alt_jid      TEXT,
    p_message_id        TEXT,
    p_message_revision  INT,
    p_message_timestamp TIMESTAMPTZ,
    p_is_from_me        BOOLEAN,
    p_origin_kind       TEXT,
    p_origin_caller     TEXT,
    p_payload_json      JSONB
) RETURNS BIGINT
LANGUAGE plpgsql
AS $fn$
DECLARE
    v_seq          BIGINT;
    v_existing_seq BIGINT;
    v_event_id     TEXT;
    v_now          TIMESTAMPTZ;
BEGIN
    IF p_dedup_key IS NULL OR p_dedup_key = '' THEN
        RAISE EXCEPTION 'append_bridge_event: dedup_key must not be empty';
    END IF;

    PERFORM 1 FROM event_feed_head WHERE id = 1 FOR UPDATE;

    SELECT event_seq INTO v_existing_seq
      FROM bridge_events
     WHERE dedup_key = p_dedup_key;

    IF FOUND THEN
        RETURN 0;
    END IF;

    v_now := clock_timestamp();

    UPDATE event_feed_head
       SET last_seq   = last_seq + 1,
           updated_at = v_now
     WHERE id = 1
    RETURNING last_seq INTO v_seq;

    v_event_id := 'evt_' || v_seq::text || '_' || substr(md5(p_dedup_key), 1, 12);

    INSERT INTO bridge_events (
        event_seq,
        event_id,
        dedup_key,
        event_kind,
        account_jid,
        chat_jid,
        chat_alt_jid,
        message_id,
        message_revision,
        message_timestamp,
        captured_at,
        is_from_me,
        origin_kind,
        origin_caller,
        payload_json
    ) VALUES (
        v_seq,
        v_event_id,
        p_dedup_key,
        p_event_kind,
        COALESCE(p_account_jid, ''),
        p_chat_jid,
        NULLIF(p_chat_alt_jid, ''),
        p_message_id,
        GREATEST(COALESCE(p_message_revision, 1), 1),
        p_message_timestamp,
        v_now,
        COALESCE(p_is_from_me, FALSE),
        COALESCE(NULLIF(p_origin_kind, ''), 'unknown'),
        NULLIF(p_origin_caller, ''),
        p_payload_json
    );

    RETURN v_seq;
END;
$fn$;

-- Discard late transcription writes before the enrichment event trigger runs.
CREATE OR REPLACE FUNCTION guard_revoked_message_transcription()
RETURNS trigger
LANGUAGE plpgsql
AS $fn$
DECLARE
    v_revoked BOOLEAN;
BEGIN
    IF NEW.transcription IS NOT NULL OR NEW.transcription_lang IS NOT NULL OR NEW.transcribed_at IS NOT NULL THEN
        SELECT is_revoked INTO v_revoked
          FROM messages
         WHERE id = NEW.message_id AND chat_jid = NEW.chat_jid
           FOR SHARE;

        IF FOUND AND v_revoked THEN
            NEW.transcription := NULL;
            NEW.transcription_lang := NULL;
            NEW.transcribed_at := NULL;
        END IF;
    END IF;
    RETURN NEW;
END;
$fn$;

DROP TRIGGER IF EXISTS trg_messages_media_guard_revoked_transcription ON messages_media;
-- Download-only updates must not lock messages after locking messages_media.
CREATE TRIGGER trg_messages_media_guard_revoked_transcription
    BEFORE INSERT OR UPDATE OF message_id, chat_jid, transcription, transcription_lang, transcribed_at ON messages_media
    FOR EACH ROW
    EXECUTE FUNCTION guard_revoked_message_transcription();

-- Emit commit-ordered enrichment.transcription events whenever a non-empty
-- transcription is written or changed on a non-revoked message, whether via
-- the Go store or an external transcriber worker.
CREATE OR REPLACE FUNCTION emit_messages_media_transcription_event()
RETURNS trigger
LANGUAGE plpgsql
AS $fn$
DECLARE
    v_msg RECORD;
BEGIN
    IF NEW.transcription IS NULL OR NEW.transcription = '' THEN
        RETURN NEW;
    END IF;

    IF TG_OP = 'UPDATE' AND NEW.transcription IS NOT DISTINCT FROM OLD.transcription THEN
        RETURN NEW;
    END IF;

    SELECT account_jid, chat_alt_jid, revision, timestamp, is_from_me, origin_kind, origin_caller, is_revoked
      INTO v_msg
      FROM messages
     WHERE id = NEW.message_id AND chat_jid = NEW.chat_jid;

    IF NOT FOUND OR v_msg.is_revoked THEN
        RETURN NEW;
    END IF;

    PERFORM append_bridge_event(
        'enrichment:transcription:' || COALESCE(v_msg.account_jid, '') || ':' || NEW.chat_jid || ':' || NEW.message_id || ':' || md5(NEW.transcription),
        'enrichment.transcription',
        COALESCE(v_msg.account_jid, ''),
        NEW.chat_jid,
        v_msg.chat_alt_jid,
        NEW.message_id,
        v_msg.revision,
        v_msg.timestamp,
        v_msg.is_from_me,
        v_msg.origin_kind,
        v_msg.origin_caller,
        jsonb_build_object(
            'transcription_lang', NULLIF(NEW.transcription_lang, ''),
            'media_type', NEW.media_type
        )
    );

    RETURN NEW;
END;
$fn$;

DROP TRIGGER IF EXISTS trg_messages_media_transcription_event ON messages_media;
CREATE TRIGGER trg_messages_media_transcription_event
    AFTER INSERT OR UPDATE ON messages_media
    FOR EACH ROW
    EXECUTE FUNCTION emit_messages_media_transcription_event();

-- 3. Durable outbound send intents for idempotent send & crash reconciliation.
CREATE TABLE IF NOT EXISTS outbound_send_intents (
    account_jid          TEXT        NOT NULL,
    caller_id            TEXT        NOT NULL CHECK (caller_id <> ''),
    idempotency_key      TEXT        NOT NULL CHECK (length(idempotency_key) BETWEEN 1 AND 128),
    request_fingerprint  TEXT        NOT NULL CHECK (request_fingerprint <> ''),
    chat_jid             TEXT        NOT NULL CHECK (chat_jid <> ''),
    chat_alt_jid         TEXT,
    text_content         TEXT        NOT NULL,
    quoted_message_id    TEXT,
    quoted_participant   TEXT,
    mentioned_jids       TEXT[]      NOT NULL DEFAULT '{}',
    reserved_message_id  TEXT        NOT NULL CHECK (reserved_message_id <> ''),
    confirmed_message_id TEXT,
    status               TEXT        NOT NULL CHECK (status IN ('pending', 'confirmed', 'failed', 'unknown')),
    error_code           TEXT,
    retry_safe           BOOLEAN     NOT NULL DEFAULT FALSE,
    reconciled_via       TEXT        CHECK (
        reconciled_via IS NULL OR reconciled_via IN ('send_ack', 'message_event', 'receipt_event', 'history_sync')
    ),
    sent_at              TIMESTAMPTZ,
    created_at           TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
    updated_at           TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
    PRIMARY KEY (account_jid, caller_id, idempotency_key),
    UNIQUE (account_jid, reserved_message_id)
);

CREATE INDEX IF NOT EXISTS idx_outbound_send_intents_status
    ON outbound_send_intents (status, updated_at)
    WHERE status IN ('pending', 'unknown');

CREATE INDEX IF NOT EXISTS idx_outbound_send_intents_reserved_msg
    ON outbound_send_intents (reserved_message_id);
