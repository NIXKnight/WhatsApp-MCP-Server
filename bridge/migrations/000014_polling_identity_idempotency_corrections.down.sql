-- Rollback migration 000014: remove transcription trigger, event feed,
-- outbound send intents, and additive messages columns/indexes.

DROP TRIGGER IF EXISTS trg_messages_media_guard_revoked_transcription ON messages_media;
DROP FUNCTION IF EXISTS guard_revoked_message_transcription();
DROP TRIGGER IF EXISTS trg_messages_media_transcription_event ON messages_media;
DROP FUNCTION IF EXISTS emit_messages_media_transcription_event();
DROP FUNCTION IF EXISTS append_bridge_event(
    TEXT, TEXT, TEXT, TEXT, TEXT, TEXT, INT, TIMESTAMPTZ, BOOLEAN, TEXT, TEXT, JSONB
);

DROP TABLE IF EXISTS outbound_send_intents;
DROP TABLE IF EXISTS bridge_events;
DROP TABLE IF EXISTS event_feed_head;

DROP INDEX IF EXISTS idx_messages_not_revoked_chat_ts;
DROP INDEX IF EXISTS idx_messages_sender_alt_jid;
DROP INDEX IF EXISTS idx_messages_chat_alt_jid;

ALTER TABLE messages
    DROP COLUMN IF EXISTS revoked_actor_jid,
    DROP COLUMN IF EXISTS revoked_by,
    DROP COLUMN IF EXISTS revoked_at,
    DROP COLUMN IF EXISTS is_revoked,
    DROP COLUMN IF EXISTS edited_at,
    DROP COLUMN IF EXISTS last_edit_ts_ms,
    DROP COLUMN IF EXISTS revision,
    DROP COLUMN IF EXISTS captured_at,
    DROP COLUMN IF EXISTS capture_source,
    DROP COLUMN IF EXISTS outbound_intent_key,
    DROP COLUMN IF EXISTS origin_caller,
    DROP COLUMN IF EXISTS origin_kind,
    DROP COLUMN IF EXISTS is_forwarded,
    DROP COLUMN IF EXISTS mentions_known,
    DROP COLUMN IF EXISTS mentioned_jids,
    DROP COLUMN IF EXISTS sender_alt_jid,
    DROP COLUMN IF EXISTS chat_alt_jid,
    DROP COLUMN IF EXISTS account_jid;
