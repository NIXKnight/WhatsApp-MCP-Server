package store

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"regexp"
	"strings"
	"time"
)

// Outbound send intent status values stored in outbound_send_intents.status.
const (
	SendStatusPending   = "pending"
	SendStatusConfirmed = "confirmed"
	SendStatusFailed    = "failed"
	SendStatusUnknown   = "unknown"
)

// Reconciliation source values stored in outbound_send_intents.reconciled_via.
const (
	ReconciledViaSendAck      = "send_ack"
	ReconciledViaMessageEvent = "message_event"
	ReconciledViaReceiptEvent = "receipt_event"
	ReconciledViaHistorySync  = "history_sync"
)

var (
	// ErrIdempotencyConflict is returned when an existing (account_jid,
	// caller_id, idempotency_key) is reused with a different request fingerprint.
	ErrIdempotencyConflict = errors.New("idempotency key conflict: request payload differs")
	// ErrSendInProgress indicates a matching send intent is currently pending.
	ErrSendInProgress = errors.New("outbound send is already in progress")
	// ErrSendOutcomeUnknown indicates a matching send intent ended with
	// ambiguous transport delivery and must be reconciled rather than retried.
	ErrSendOutcomeUnknown = errors.New("outbound send outcome is unknown")
	// ErrSendIntentNotFound indicates no intent exists for the requested key.
	ErrSendIntentNotFound = errors.New("outbound send intent not found")
)

// Matches migration 000013 bridge_outbound_origins.chat_jid CHECK constraint.
var bridgeOutboundOriginJIDRe = regexp.MustCompile(`^\d+@(s\.whatsapp\.net|g\.us|lid)$`)

// OutboundSendIntent represents one row in outbound_send_intents.
type OutboundSendIntent struct {
	AccountJID         string
	CallerID           string
	IdempotencyKey     string
	RequestFingerprint string
	ChatJID            string
	ChatAltJID         string
	TextContent        string
	QuotedMessageID    string
	QuotedParticipant  string
	MentionedJIDs      []string
	ReservedMessageID  string
	ConfirmedMessageID string
	Status             string
	ErrorCode          string
	RetrySafe          bool
	ReconciledVia      string
	SentAt             *time.Time
	CreatedAt          time.Time
	UpdatedAt          time.Time
}

// BeginSendIntentParams defines the parameters for reserving a durable
// idempotent outbound send before invoking WhatsApp transport.
type BeginSendIntentParams struct {
	AccountJID         string
	CallerID           string
	IdempotencyKey     string
	RequestFingerprint string
	ChatJID            string
	ChatAltJID         string
	TextContent        string
	QuotedMessageID    string
	QuotedParticipant  string
	MentionedJIDs      []string
	ReservedMessageID  string
}

// BeginSendIntentResult reports whether the intent was newly reserved or an
// existing intent with a matching fingerprint was found.
type BeginSendIntentResult struct {
	Intent   *OutboundSendIntent
	Existing bool
}

// ConfirmSendParams defines the parameters for completing a confirmed outbound
// send (keyed or unkeyed) atomically with message storage and event emission.
type ConfirmSendParams struct {
	AccountJID        string
	CallerID          string
	IdempotencyKey    string // empty for unkeyed legacy sends
	MessageID         string
	ChatJID           string
	ChatAltJID        string
	SenderJID         string
	SenderAltJID      string
	SenderName        string
	TextContent       string
	QuotedMessageID   string
	QuotedParticipant string
	MentionedJIDs     []string
	SentAt            time.Time
}

// ReconcileSendParams defines the parameters for promoting a pending or unknown
// outbound send intent to confirmed upon observing a matching message echo,
// receipt, or history sync item.
type ReconcileSendParams struct {
	AccountJID          string // required; never reconcile across accounts
	MessageID           string
	Via                 string // "send_ack" | "message_event" | "receipt_event" | "history_sync"
	ObservedAt          time.Time
	ChatJID             string   // optional observed chat JID
	ChatAltJID          string   // optional verified alternate of the observed chat
	VerifiedChatAliases []string // verified expansion of the observed destination
	SenderJID           string
	SenderAltJID        string
	SenderName          string
}

const outboundIntentCols = `account_jid, caller_id, idempotency_key, request_fingerprint,
	chat_jid, COALESCE(chat_alt_jid, ''), text_content,
	COALESCE(quoted_message_id, ''), COALESCE(quoted_participant, ''),
	mentioned_jids, reserved_message_id, COALESCE(confirmed_message_id, ''),
	status, COALESCE(error_code, ''), retry_safe,
	COALESCE(reconciled_via, ''), sent_at, created_at, updated_at`

func scanOutboundIntent(scanner interface{ Scan(...any) error }) (*OutboundSendIntent, error) {
	var intent OutboundSendIntent
	var mentions pgTextArray
	var sentAt sql.NullTime
	if err := scanner.Scan(
		&intent.AccountJID, &intent.CallerID, &intent.IdempotencyKey, &intent.RequestFingerprint,
		&intent.ChatJID, &intent.ChatAltJID, &intent.TextContent,
		&intent.QuotedMessageID, &intent.QuotedParticipant,
		&mentions, &intent.ReservedMessageID, &intent.ConfirmedMessageID,
		&intent.Status, &intent.ErrorCode, &intent.RetrySafe,
		&intent.ReconciledVia, &sentAt, &intent.CreatedAt, &intent.UpdatedAt,
	); err != nil {
		return nil, err
	}
	if mentions == nil {
		intent.MentionedJIDs = []string{}
	} else {
		intent.MentionedJIDs = []string(mentions)
	}
	if sentAt.Valid {
		t := sentAt.Time
		intent.SentAt = &t
	}
	return &intent, nil
}

// BeginOutboundSendIntent atomically looks up or reserves an outbound send
// intent keyed by (account_jid, caller_id, idempotency_key).
//
// If an intent already exists:
//   - returns ErrIdempotencyConflict when RequestFingerprint differs;
//   - otherwise returns Existing=true with the persisted intent so the caller
//     can inspect Status (confirmed/pending/unknown/failed).
//
// If no intent exists, inserts a 'pending' row with ReservedMessageID and
// registers bridge_outbound_origins markers in the same transaction.
func (s *Store) BeginOutboundSendIntent(ctx context.Context, params BeginSendIntentParams) (*BeginSendIntentResult, error) {
	if params.CallerID == "" {
		return nil, errors.New("caller_id is required")
	}
	if len(params.IdempotencyKey) < 1 || len(params.IdempotencyKey) > 128 {
		return nil, errors.New("idempotency_key must be between 1 and 128 characters")
	}
	if params.RequestFingerprint == "" {
		return nil, errors.New("request_fingerprint is required")
	}
	if params.ChatJID == "" {
		return nil, errors.New("chat_jid is required")
	}
	if params.ReservedMessageID == "" {
		return nil, errors.New("reserved_message_id is required")
	}

	mentioned := cloneNonNilStrings(params.MentionedJIDs)
	chatAlt := params.ChatAltJID
	if chatAlt == params.ChatJID {
		chatAlt = ""
	}

	var result *BeginSendIntentResult
	err := s.submitContext(ctx, func(tx *sql.Tx) error {
		existing, err := scanOutboundIntent(tx.QueryRowContext(
			ctx,
			`SELECT `+outboundIntentCols+`
			   FROM outbound_send_intents
			  WHERE account_jid = $1 AND caller_id = $2 AND idempotency_key = $3
			  FOR UPDATE`,
			params.AccountJID, params.CallerID, params.IdempotencyKey,
		))
		if err == nil {
			if existing.RequestFingerprint != params.RequestFingerprint {
				return ErrIdempotencyConflict
			}
			result = &BeginSendIntentResult{Intent: existing, Existing: true}
			return nil
		}
		if !errors.Is(err, sql.ErrNoRows) {
			return fmt.Errorf("lookup outbound send intent: %w", err)
		}

		created, err := scanOutboundIntent(tx.QueryRowContext(
			ctx,
			`INSERT INTO outbound_send_intents (
				account_jid, caller_id, idempotency_key, request_fingerprint,
				chat_jid, chat_alt_jid, text_content,
				quoted_message_id, quoted_participant, mentioned_jids,
				reserved_message_id, status, retry_safe
			) VALUES (
				$1, $2, $3, $4,
				$5, NULLIF($6, ''), $7,
				NULLIF($8, ''), NULLIF($9, ''), $10,
				$11, 'pending', FALSE
			)
			RETURNING `+outboundIntentCols,
			params.AccountJID, params.CallerID, params.IdempotencyKey, params.RequestFingerprint,
			params.ChatJID, chatAlt, params.TextContent,
			params.QuotedMessageID, params.QuotedParticipant, pgTextArray(mentioned),
			params.ReservedMessageID,
		))
		if err != nil {
			return fmt.Errorf("insert outbound send intent: %w", err)
		}

		if err := upsertBridgeOutboundOriginTx(ctx, tx, params.ReservedMessageID, params.ChatJID, chatAlt); err != nil {
			return err
		}

		result = &BeginSendIntentResult{Intent: created, Existing: false}
		return nil
	})
	if err != nil {
		return nil, err
	}
	return result, nil
}

// RecordUnkeyedOutboundOrigin persists durable bridge_outbound_origins markers
// before a legacy unkeyed send so echoed messages and history sync always
// classify the message as bridge-originated.
func (s *Store) RecordUnkeyedOutboundOrigin(ctx context.Context, messageID, chatJID, chatAltJID string) error {
	if messageID == "" {
		return errors.New("message_id is required")
	}
	return s.submitContext(ctx, func(tx *sql.Tx) error {
		return upsertBridgeOutboundOriginTx(ctx, tx, messageID, chatJID, chatAltJID)
	})
}

// CompleteConfirmedOutboundSend atomically commits a confirmed outbound send:
//  1. Updates outbound_send_intents to status='confirmed' (when keyed).
//  2. Registers any newly acknowledged chat alias and marks origins observed.
//  3. Ensures the parent chat exists without clobbering unread_count or name.
//  4. Upserts the messages row with origin_kind='bridge_api',
//     capture_source='outbound_api', and mentions_known=TRUE.
//  5. Appends a commit-ordered message.outbound event with dedup_key
//     "msg:<account>:<chat>:<message_id>:r1".
func (s *Store) CompleteConfirmedOutboundSend(ctx context.Context, params ConfirmSendParams) (*OutboundSendIntent, error) {
	if params.MessageID == "" || params.ChatJID == "" {
		return nil, errors.New("message_id and chat_jid are required")
	}

	sentAt := params.SentAt
	if sentAt.IsZero() {
		sentAt = time.Now().UTC()
	}
	mentioned := cloneNonNilStrings(params.MentionedJIDs)
	chatAlt := params.ChatAltJID
	if chatAlt == params.ChatJID {
		chatAlt = ""
	}

	var confirmedIntent *OutboundSendIntent
	err := s.submitContext(ctx, func(tx *sql.Tx) error {
		if params.IdempotencyKey != "" {
			intent, err := scanOutboundIntent(tx.QueryRowContext(
				ctx,
				`UPDATE outbound_send_intents
				    SET status               = 'confirmed',
				        confirmed_message_id = $4,
				        sent_at              = COALESCE(sent_at, $5),
				        reconciled_via       = COALESCE(reconciled_via, 'send_ack'),
				        chat_alt_jid         = COALESCE(NULLIF($6, ''), chat_alt_jid),
				        error_code           = NULL,
				        retry_safe           = FALSE,
				        updated_at           = clock_timestamp()
				  WHERE account_jid = $1 AND caller_id = $2 AND idempotency_key = $3
				  RETURNING `+outboundIntentCols,
				params.AccountJID, params.CallerID, params.IdempotencyKey,
				params.MessageID, sentAt, chatAlt,
			))
			if errors.Is(err, sql.ErrNoRows) {
				return ErrSendIntentNotFound
			}
			if err != nil {
				return fmt.Errorf("confirm outbound send intent: %w", err)
			}
			confirmedIntent = intent
			chatAlt = intent.ChatAltJID
		}

		// The ack may be the first verified PN/LID mapping for this send.
		if err := upsertBridgeOutboundOriginTx(ctx, tx, params.MessageID, params.ChatJID, chatAlt); err != nil {
			return err
		}
		if err := markBridgeOutboundOriginObservedTx(ctx, tx, params.MessageID); err != nil {
			return err
		}

		if err := upsertConfirmedOutboundMessageTx(ctx, tx, outboundMessageSpec{
			AccountJID:        params.AccountJID,
			MessageID:         params.MessageID,
			ChatJID:           params.ChatJID,
			ChatAltJID:        chatAlt,
			SenderJID:         params.SenderJID,
			SenderAltJID:      params.SenderAltJID,
			SenderName:        params.SenderName,
			TextContent:       params.TextContent,
			QuotedMessageID:   params.QuotedMessageID,
			QuotedParticipant: params.QuotedParticipant,
			MentionedJIDs:     mentioned,
			CallerID:          params.CallerID,
			IdempotencyKey:    params.IdempotencyKey,
			SentAt:            sentAt,
		}); err != nil {
			return err
		}

		return nil
	})
	if err != nil {
		return nil, err
	}
	return confirmedIntent, nil
}

// MarkOutboundSendFailed marks a pending outbound send intent as 'failed'.
// Only transitions rows still in status='pending' so a racing confirmation is
// never overwritten.
func (s *Store) MarkOutboundSendFailed(ctx context.Context, accountJID, callerID, key, errorCode string, retrySafe bool) (bool, error) {
	return s.markPendingOutboundSend(ctx, accountJID, callerID, key, SendStatusFailed, errorCode, retrySafe)
}

// MarkOutboundSendUnknown marks a pending outbound send intent as 'unknown'
// with retry_safe=FALSE. Only transitions rows still in status='pending' so a
// racing confirmation is never overwritten.
func (s *Store) MarkOutboundSendUnknown(ctx context.Context, accountJID, callerID, key, errorCode string) (bool, error) {
	return s.markPendingOutboundSend(ctx, accountJID, callerID, key, SendStatusUnknown, errorCode, false)
}

func (s *Store) markPendingOutboundSend(ctx context.Context, accountJID, callerID, key, status, errorCode string, retrySafe bool) (bool, error) {
	var transitioned bool
	err := s.submitContext(ctx, func(tx *sql.Tx) error {
		res, err := tx.ExecContext(ctx,
			`UPDATE outbound_send_intents
			    SET status     = $4,
			        error_code = NULLIF($5, ''),
			        retry_safe = $6,
			        updated_at = clock_timestamp()
			  WHERE account_jid = $1
			    AND caller_id = $2
			    AND idempotency_key = $3
			    AND status = 'pending'`,
			accountJID, callerID, key, status, errorCode, retrySafe,
		)
		if err != nil {
			return fmt.Errorf("mark outbound send %s: %w", status, err)
		}
		n, err := res.RowsAffected()
		if err != nil {
			return fmt.Errorf("count outbound send transitions: %w", err)
		}
		transitioned = n > 0
		return nil
	})
	if err != nil {
		return false, err
	}
	return transitioned, nil
}

// QuarantineStalePendingSends transitions any leftover status='pending' intents
// from an interrupted prior process to status='unknown' with
// error_code='PROCESS_INTERRUPTED' and retry_safe=FALSE.
func (s *Store) QuarantineStalePendingSends(ctx context.Context) (int64, error) {
	var count int64
	err := s.submitContext(ctx, func(tx *sql.Tx) error {
		res, err := tx.ExecContext(
			ctx,
			`UPDATE outbound_send_intents
			    SET status     = 'unknown',
			        error_code = 'PROCESS_INTERRUPTED',
			        retry_safe = FALSE,
			        updated_at = clock_timestamp()
			  WHERE status = 'pending'`,
		)
		if err != nil {
			return fmt.Errorf("quarantine stale pending sends: %w", err)
		}
		n, err := res.RowsAffected()
		if err != nil {
			return fmt.Errorf("count quarantined pending sends: %w", err)
		}
		count = n
		return nil
	})
	if err != nil {
		return 0, err
	}
	return count, nil
}

// matchReconciliationChat checks destination identity separately from alias
// selection. A different observed ChatJID is not by itself proof of an alias.
func matchReconciliationChat(intent *OutboundSendIntent, params ReconcileSendParams) (string, bool) {
	verified := make(map[string]bool, len(params.VerifiedChatAliases)+2)
	for _, jid := range params.VerifiedChatAliases {
		if jid != "" {
			verified[jid] = true
		}
	}
	if params.ChatJID != "" {
		verified[params.ChatJID] = true
	}
	if params.ChatAltJID != "" {
		verified[params.ChatAltJID] = true
	}
	if !verified[intent.ChatJID] && !verified[intent.ChatAltJID] {
		return "", false
	}
	if intent.ChatAltJID != "" && intent.ChatAltJID != intent.ChatJID {
		return intent.ChatAltJID, true
	}
	for _, alias := range params.VerifiedChatAliases {
		if alias != "" && alias != intent.ChatJID {
			return alias, true
		}
	}
	if params.ChatJID == intent.ChatJID && params.ChatAltJID != intent.ChatJID {
		return params.ChatAltJID, true
	}
	return "", true
}

// ReconcileOutboundByMessageID checks for an outbound send intent matching
// the account, verified destination and reserved message ID. In 'pending' or
// 'unknown', it atomically promotes the intent to 'confirmed', ensures the
// chat, message row (bridge_api), and message.outbound event exist, and marks
// bridge_outbound_origins.observed_at.
func (s *Store) ReconcileOutboundByMessageID(ctx context.Context, params ReconcileSendParams) (*OutboundSendIntent, bool, error) {
	if params.AccountJID == "" || params.MessageID == "" {
		return nil, false, nil
	}

	via := normalizeReconciledVia(params.Via)
	observedAt := params.ObservedAt
	if observedAt.IsZero() {
		observedAt = time.Now().UTC()
	}

	var (
		reconciled *OutboundSendIntent
		found      bool
	)
	err := s.submitContext(ctx, func(tx *sql.Tx) error {
		intent, err := scanOutboundIntent(tx.QueryRowContext(
			ctx,
			`SELECT `+outboundIntentCols+`
			   FROM outbound_send_intents
			  WHERE reserved_message_id = $1
			    AND account_jid = $2
			  LIMIT 1
			  FOR UPDATE`,
			params.MessageID, params.AccountJID,
		))
		if errors.Is(err, sql.ErrNoRows) {
			found = false
			return nil
		}
		if err != nil {
			return fmt.Errorf("lookup outbound intent by message id: %w", err)
		}

		if intent.AccountJID != params.AccountJID {
			return nil
		}
		resolvedAlt, matched := matchReconciliationChat(intent, params)
		if !matched {
			return nil
		}
		found = true

		if intent.Status == SendStatusPending || intent.Status == SendStatusUnknown {
			promoted, err := scanOutboundIntent(tx.QueryRowContext(
				ctx,
				`UPDATE outbound_send_intents
				    SET status               = 'confirmed',
				        confirmed_message_id = reserved_message_id,
				        reconciled_via       = $4,
				        sent_at              = COALESCE(sent_at, $5),
				        chat_alt_jid         = COALESCE(NULLIF($6, ''), chat_alt_jid),
				        error_code           = NULL,
				        retry_safe           = FALSE,
				        updated_at           = clock_timestamp()
				  WHERE account_jid = $1 AND caller_id = $2 AND idempotency_key = $3
				  RETURNING `+outboundIntentCols,
				intent.AccountJID, intent.CallerID, intent.IdempotencyKey,
				via, observedAt, resolvedAlt,
			))
			if err != nil {
				return fmt.Errorf("promote outbound send intent: %w", err)
			}

			if err := upsertBridgeOutboundOriginTx(ctx, tx, promoted.ReservedMessageID, promoted.ChatJID, promoted.ChatAltJID); err != nil {
				return err
			}
			if err := markBridgeOutboundOriginObservedTx(ctx, tx, promoted.ReservedMessageID); err != nil {
				return err
			}

			sentAt := observedAt
			if promoted.SentAt != nil {
				sentAt = *promoted.SentAt
			}
			if err := upsertConfirmedOutboundMessageTx(ctx, tx, outboundMessageSpec{
				AccountJID:        promoted.AccountJID,
				MessageID:         promoted.ReservedMessageID,
				ChatJID:           promoted.ChatJID,
				ChatAltJID:        promoted.ChatAltJID,
				SenderJID:         params.SenderJID,
				SenderAltJID:      params.SenderAltJID,
				SenderName:        params.SenderName,
				TextContent:       promoted.TextContent,
				QuotedMessageID:   promoted.QuotedMessageID,
				QuotedParticipant: promoted.QuotedParticipant,
				MentionedJIDs:     promoted.MentionedJIDs,
				CallerID:          promoted.CallerID,
				IdempotencyKey:    promoted.IdempotencyKey,
				SentAt:            sentAt,
			}); err != nil {
				return err
			}

			reconciled = promoted
			return nil
		}

		if intent.Status == SendStatusConfirmed {
			if intent.ChatAltJID == "" && resolvedAlt != "" {
				// Backfill metadata only; do not re-emit the outbound event or
				// overwrite any subsequent edits or revocation.
				intent, err = scanOutboundIntent(tx.QueryRowContext(ctx,
					`UPDATE outbound_send_intents
					    SET chat_alt_jid = $3, updated_at = clock_timestamp()
					  WHERE account_jid = $1 AND reserved_message_id = $2
					  RETURNING `+outboundIntentCols,
					params.AccountJID, params.MessageID, resolvedAlt,
				))
				if err != nil {
					return fmt.Errorf("backfill outbound intent chat alias: %w", err)
				}
				messageID := firstNonEmpty(intent.ConfirmedMessageID, intent.ReservedMessageID)
				if _, err := tx.ExecContext(ctx,
					`UPDATE messages SET chat_alt_jid = $4
					  WHERE account_jid = $1 AND id = $2 AND chat_jid = $3
					    AND NULLIF(chat_alt_jid, '') IS NULL`,
					intent.AccountJID, messageID, intent.ChatJID, resolvedAlt,
				); err != nil {
					return fmt.Errorf("backfill outbound message chat alias: %w", err)
				}
				if err := upsertBridgeOutboundOriginTx(ctx, tx, intent.ReservedMessageID, intent.ChatJID, resolvedAlt); err != nil {
					return err
				}
			}
			if err := markBridgeOutboundOriginObservedTx(ctx, tx, intent.ReservedMessageID); err != nil {
				return err
			}
		}
		reconciled = intent
		return nil
	})
	if err != nil {
		return nil, false, err
	}
	return reconciled, found, nil
}

// LookupOutboundOrigin determines whether a message ID originated from the
// bridge send API. It checks outbound_send_intents first (returning callerID
// and idempotency key when present) and falls back to bridge_outbound_origins
// for unkeyed sends.
func (s *Store) LookupOutboundOrigin(ctx context.Context, accountJID, messageID string, chatCandidates []string) (found bool, callerID string, intentKey string, err error) {
	if messageID == "" {
		return false, "", "", nil
	}

	// A fallback lookup after an unmatched echo must not attach another
	// account's or chat's caller and idempotency key to the incoming row.
	err = s.db.QueryRowContext(
		ctx,
		`SELECT caller_id, idempotency_key
		   FROM outbound_send_intents
		  WHERE (reserved_message_id = $1 OR confirmed_message_id = $1)
		    AND account_jid = $2 AND account_jid <> ''
		    AND (chat_jid = ANY($3::text[]) OR chat_alt_jid = ANY($3::text[]))
		  LIMIT 1`,
		messageID, accountJID, pgTextArray(chatCandidates),
	).Scan(&callerID, &intentKey)
	if err == nil {
		return true, callerID, intentKey, nil
	}
	if !errors.Is(err, sql.ErrNoRows) {
		return false, "", "", fmt.Errorf("lookup outbound send intent origin: %w", err)
	}

	var marker int
	if len(chatCandidates) > 0 {
		err = s.db.QueryRowContext(
			ctx,
			`SELECT 1
			   FROM bridge_outbound_origins
			  WHERE message_id = $1 AND chat_jid = ANY($2::text[])
			  LIMIT 1`,
			messageID, pgTextArray(chatCandidates),
		).Scan(&marker)
	} else {
		err = s.db.QueryRowContext(
			ctx,
			`SELECT 1
			   FROM bridge_outbound_origins
			  WHERE message_id = $1
			  LIMIT 1`,
			messageID,
		).Scan(&marker)
	}
	if err == nil {
		return true, "", "", nil
	}
	if errors.Is(err, sql.ErrNoRows) {
		return false, "", "", nil
	}
	return false, "", "", fmt.Errorf("lookup bridge outbound origin: %w", err)
}

// GetOutboundSendStatus performs a strict (account_jid, caller_id,
// idempotency_key) lookup of an outbound send intent.
func (s *Store) GetOutboundSendStatus(ctx context.Context, accountJID, callerID, key string) (*OutboundSendIntent, error) {
	if callerID == "" || key == "" {
		return nil, ErrSendIntentNotFound
	}
	intent, err := scanOutboundIntent(s.db.QueryRowContext(
		ctx,
		`SELECT `+outboundIntentCols+`
		   FROM outbound_send_intents
		  WHERE account_jid = $1 AND caller_id = $2 AND idempotency_key = $3`,
		accountJID, callerID, key,
	))
	if errors.Is(err, sql.ErrNoRows) {
		return nil, ErrSendIntentNotFound
	}
	if err != nil {
		return nil, fmt.Errorf("get outbound send status: %w", err)
	}
	return intent, nil
}

// ---- Transaction helpers ------------------------------------------------

type outboundMessageSpec struct {
	AccountJID        string
	MessageID         string
	ChatJID           string
	ChatAltJID        string
	SenderJID         string
	SenderAltJID      string
	SenderName        string
	TextContent       string
	QuotedMessageID   string
	QuotedParticipant string
	MentionedJIDs     []string
	CallerID          string
	IdempotencyKey    string
	SentAt            time.Time
}

func upsertBridgeOutboundOriginTx(ctx context.Context, tx *sql.Tx, messageID, chatJID, chatAltJID string) error {
	for _, candidate := range dedupNonEmpty(chatJID, chatAltJID) {
		if !bridgeOutboundOriginJIDRe.MatchString(candidate) {
			continue
		}
		if _, err := tx.ExecContext(
			ctx,
			`INSERT INTO bridge_outbound_origins (message_id, chat_jid)
			 VALUES ($1, $2)
			 ON CONFLICT (message_id, chat_jid) DO NOTHING`,
			messageID, candidate,
		); err != nil {
			return fmt.Errorf("upsert bridge_outbound_origins: %w", err)
		}
	}
	return nil
}

func markBridgeOutboundOriginObservedTx(ctx context.Context, tx *sql.Tx, messageID string) error {
	_, err := tx.ExecContext(
		ctx,
		`UPDATE bridge_outbound_origins
		    SET observed_at = GREATEST(clock_timestamp(), created_at)
		  WHERE message_id = $1 AND observed_at IS NULL`,
		messageID,
	)
	if err != nil {
		return fmt.Errorf("mark bridge_outbound_origins observed: %w", err)
	}
	return nil
}

// upsertConfirmedOutboundMessageTx ensures the chat, messages row, and
// message.outbound event exist for a confirmed outbound send while preserving
// edit/revocation monotonicity and DM PN/LID identity convergence.
func upsertConfirmedOutboundMessageTx(ctx context.Context, tx *sql.Tx, spec outboundMessageSpec) error {
	var existing struct {
		chatJID    string
		accountJID string
		chatAltJID string
		isRevoked  bool
		revision   int
		editedAt   sql.NullTime
	}

	err := tx.QueryRowContext(
		ctx,
		`SELECT chat_jid, account_jid, COALESCE(chat_alt_jid, ''), is_revoked, revision, edited_at
		   FROM messages
		  WHERE id = $1
		    AND (
		        chat_jid = $2
		        OR ($3 <> '' AND (chat_jid = $3 OR chat_alt_jid = $3))
		        OR chat_alt_jid = $2
		    )
		  ORDER BY CASE WHEN chat_jid = $2 THEN 0 ELSE 1 END
		  LIMIT 1
		  FOR UPDATE`,
		spec.MessageID, spec.ChatJID, spec.ChatAltJID,
	).Scan(
		&existing.chatJID, &existing.accountJID, &existing.chatAltJID,
		&existing.isRevoked, &existing.revision, &existing.editedAt,
	)
	if err != nil && !errors.Is(err, sql.ErrNoRows) {
		return fmt.Errorf("lookup outbound message: %w", err)
	}

	mentioned := cloneNonNilStrings(spec.MentionedJIDs)

	if err == nil {
		if !accountsCompatible(existing.accountJID, spec.AccountJID) {
			return ErrMessageAccountConflict
		}
		resolvedAccount := firstNonEmpty(existing.accountJID, spec.AccountJID)
		// Prefer the acknowledged pair, oriented to the stored message's
		// primary JID. Never infer a new alias from a different chat alone.
		resolvedChatAlt := existing.chatAltJID
		if spec.ChatAltJID != "" && spec.ChatAltJID != spec.ChatJID {
			switch existing.chatJID {
			case spec.ChatJID:
				resolvedChatAlt = spec.ChatAltJID
			case spec.ChatAltJID:
				resolvedChatAlt = spec.ChatJID
			}
		}

		if existing.isRevoked || existing.revision > 1 || existing.editedAt.Valid {
			// Preserve redacted/edited body & revision; only stamp bridge origin.
			if _, err := tx.ExecContext(
				ctx,
				`UPDATE messages
				    SET is_from_me          = TRUE,
				        is_bridge_origin    = TRUE,
				        origin_kind         = 'bridge_api',
				        origin_caller       = COALESCE(NULLIF($3, ''), origin_caller),
				        outbound_intent_key = COALESCE(NULLIF($4, ''), outbound_intent_key),
				        capture_source      = 'outbound_api',
				        account_jid         = CASE WHEN account_jid = '' THEN $5 ELSE account_jid END,
				        chat_alt_jid        = NULLIF($6, ''),
				        sender_alt_jid      = COALESCE(NULLIF(sender_alt_jid, ''), NULLIF($7, ''))
				  WHERE id = $1 AND chat_jid = $2`,
				spec.MessageID, existing.chatJID, spec.CallerID, spec.IdempotencyKey,
				resolvedAccount, resolvedChatAlt, spec.SenderAltJID,
			); err != nil {
				return fmt.Errorf("stamp origin on existing edited/revoked outbound message: %w", err)
			}
		} else {
			if _, err := tx.ExecContext(
				ctx,
				`UPDATE messages
				    SET sender              = CASE WHEN $3 <> '' THEN $3 ELSE sender END,
				        sender_name         = CASE WHEN sender_name = '' AND $4 <> '' THEN $4 ELSE sender_name END,
				        content             = CASE WHEN $5 <> '' THEN $5 ELSE content END,
				        timestamp           = COALESCE(timestamp, $6),
				        is_from_me          = TRUE,
				        quoted_message_id   = CASE WHEN $7 <> '' THEN $7 ELSE quoted_message_id END,
				        quoted_participant  = CASE WHEN $8 <> '' THEN $8 ELSE quoted_participant END,
				        is_bridge_origin    = TRUE,
				        origin_kind         = 'bridge_api',
				        origin_caller       = COALESCE(NULLIF($9, ''), origin_caller),
				        outbound_intent_key = COALESCE(NULLIF($10, ''), outbound_intent_key),
				        capture_source      = 'outbound_api',
				        mentioned_jids      = $11,
				        mentions_known      = TRUE,
				        account_jid         = CASE WHEN account_jid = '' THEN $12 ELSE account_jid END,
				        chat_alt_jid        = NULLIF($13, ''),
				        sender_alt_jid      = COALESCE(NULLIF(sender_alt_jid, ''), NULLIF($14, ''))
				  WHERE id = $1 AND chat_jid = $2`,
				spec.MessageID, existing.chatJID, spec.SenderJID, spec.SenderName,
				spec.TextContent, nullTime(spec.SentAt), spec.QuotedMessageID,
				spec.QuotedParticipant, spec.CallerID, spec.IdempotencyKey,
				pgTextArray(mentioned), resolvedAccount, resolvedChatAlt, spec.SenderAltJID,
			); err != nil {
				return fmt.Errorf("update confirmed outbound message: %w", err)
			}
		}

		if !existing.isRevoked {
			dedupKey := fmt.Sprintf("msg:%s:%s:%s:r1", resolvedAccount, existing.chatJID, spec.MessageID)
			_, err = appendBridgeEventTx(
				ctx, tx, dedupKey, EventKindMessageOutbound, resolvedAccount,
				existing.chatJID, resolvedChatAlt, spec.MessageID, existing.revision,
				spec.SentAt, true, OriginBridgeAPI, spec.CallerID, nil,
			)
			return err
		}
		return nil
	}

	// Message does not exist yet: ensure chat row exists, insert message, and
	// emit message.outbound event.
	if err := ensureChatTx(
		ctx, tx, spec.ChatJID, "", strings.HasSuffix(spec.ChatJID, "@g.us"), spec.SentAt, spec.TextContent,
	); err != nil {
		return fmt.Errorf("ensure chat for outbound message: %w", err)
	}

	chatAlt := spec.ChatAltJID
	if chatAlt == spec.ChatJID {
		chatAlt = ""
	}

	if _, err := tx.ExecContext(
		ctx,
		`INSERT INTO messages (
			id, chat_jid, sender, sender_name, content, timestamp, is_from_me,
			quoted_message_id, quoted_participant,
			is_bridge_origin, account_jid, chat_alt_jid, sender_alt_jid,
			mentioned_jids, mentions_known,
			origin_kind, origin_caller, outbound_intent_key,
			capture_source, revision
		) VALUES (
			$1, $2, $3, $4, $5, $6, TRUE,
			$7, $8,
			TRUE, $9, NULLIF($10, ''), NULLIF($11, ''),
			$12, TRUE,
			'bridge_api', NULLIF($13, ''), NULLIF($14, ''),
			'outbound_api', 1
		)`,
		spec.MessageID, spec.ChatJID, spec.SenderJID, spec.SenderName,
		spec.TextContent, nullTime(spec.SentAt),
		spec.QuotedMessageID, spec.QuotedParticipant,
		spec.AccountJID, chatAlt, spec.SenderAltJID,
		pgTextArray(mentioned),
		spec.CallerID, spec.IdempotencyKey,
	); err != nil {
		return fmt.Errorf("insert confirmed outbound message: %w", err)
	}

	dedupKey := fmt.Sprintf("msg:%s:%s:%s:r1", spec.AccountJID, spec.ChatJID, spec.MessageID)
	_, err = appendBridgeEventTx(
		ctx, tx, dedupKey, EventKindMessageOutbound, spec.AccountJID,
		spec.ChatJID, chatAlt, spec.MessageID, 1,
		spec.SentAt, true, OriginBridgeAPI, spec.CallerID, nil,
	)
	return err
}

func normalizeReconciledVia(via string) string {
	switch via {
	case ReconciledViaSendAck, ReconciledViaMessageEvent, ReconciledViaReceiptEvent, ReconciledViaHistorySync:
		return via
	default:
		return ReconciledViaMessageEvent
	}
}
