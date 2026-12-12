package api

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"errors"
	"mime/multipart"
	"net/http"
	"path/filepath"
	"sort"
	"strings"
	"time"

	"go.mau.fi/whatsmeow"
	"go.mau.fi/whatsmeow/proto/waE2E"
	"go.mau.fi/whatsmeow/types"
	"google.golang.org/protobuf/proto"

	"github.com/NIXKnight/WhatsApp-MCP-Server/bridge/client"
	"github.com/NIXKnight/WhatsApp-MCP-Server/bridge/media"
	"github.com/NIXKnight/WhatsApp-MCP-Server/bridge/store"
)

type sendFingerprintInput struct {
	To                     string   `json:"to"`
	Text                   string   `json:"text"`
	QuotedMessageID        string   `json:"quoted_message_id"`
	QuotedParticipant      string   `json:"quoted_participant"`
	Mentions               []string `json:"mentions"`
	StrictQuote            bool     `json:"strict_quote"`
	ExpectedQuotedRevision int      `json:"expected_quoted_revision"`
}

func validateIdempotencyKey(key string) bool {
	if len(key) < 1 || len(key) > 128 {
		return false
	}
	for i := 0; i < len(key); i++ {
		if key[i] < 0x21 || key[i] > 0x7E {
			return false
		}
	}
	return true
}

func computeSendFingerprint(in sendFingerprintInput) string {
	mentions := make([]string, len(in.Mentions))
	copy(mentions, in.Mentions)
	sort.Strings(mentions)
	in.Mentions = mentions
	raw, _ := json.Marshal(in)
	sum := sha256.Sum256(raw)
	return hex.EncodeToString(sum[:])
}

func (h *Handler) isClientReadyToSend() bool {
	return h != nil && h.client != nil &&
		h.client.State() == client.StateConnected &&
		h.client.IsConnected() &&
		h.client.IsLoggedIn()
}

// classifySendError runs only after SendMessage. Only definite rejections
// can be retried, and only after committing the failed ledger transition.
func classifySendError(err error) (httpStatus int, code string, retrySafe bool, isUnknown bool) {
	switch {
	case errors.Is(err, whatsmeow.ErrNotConnected):
		// A disconnect can also occur while waiting for a post-dispatch ack.
		return http.StatusServiceUnavailable, "SEND_OUTCOME_UNKNOWN", false, true
	case errors.Is(err, whatsmeow.ErrNotLoggedIn):
		return http.StatusServiceUnavailable, "NOT_CONNECTED", true, false
	case errors.Is(err, whatsmeow.ErrRecipientNotOnWhatsApp):
		return http.StatusBadRequest, "RECIPIENT_NOT_ON_WHATSAPP", true, false
	case errors.Is(err, whatsmeow.ErrRecipientADJID):
		return http.StatusBadRequest, "INVALID_JID", true, false
	case errors.Is(err, whatsmeow.ErrServerReturnedError):
		return http.StatusBadGateway, "SEND_REJECTED", true, false
	case errors.Is(err, context.DeadlineExceeded),
		errors.Is(err, whatsmeow.ErrIQTimedOut),
		errors.Is(err, whatsmeow.ErrMessageTimedOut):
		return http.StatusGatewayTimeout, "SEND_TIMEOUT", false, true
	default:
		// Includes context.Canceled and any unclassifiable transport error.
		return http.StatusServiceUnavailable, "SEND_OUTCOME_UNKNOWN", false, true
	}
}

func writeSendError(w http.ResponseWriter, status int, msg, code string, retrySafe bool) {
	writeJSON(w, status, SendErrorResponse{
		Error:     msg,
		Code:      code,
		RetrySafe: retrySafe,
	})
}

// ---- POST /api/send -----------------------------------------------------

// SendMessage sends a plain text message to an individual or group JID.
// Supports optional idempotency_key, strict_quote anchor verification,
// expected_quoted_revision, scoped caller enforcement, and schema=v2 receipts
// while preserving exact v1 response compatibility for legacy callers.
func (h *Handler) SendMessage(w http.ResponseWriter, r *http.Request) {
	isV2, err := wantsSchemaV2(r)
	if err != nil {
		writeError(w, http.StatusBadRequest, "invalid schema version", "INVALID_REQUEST")
		return
	}

	p, ok := h.requireOperation(w, r, OpSendText)
	if !ok {
		return
	}

	self := h.selfIdentity()
	accountJID := self.AccountJID
	if !requireAccountScope(w, p, accountJID) {
		return
	}

	var req SendRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		writeError(w, http.StatusBadRequest, "invalid JSON body", "INVALID_JSON")
		return
	}

	if req.To == "" {
		writeError(w, http.StatusBadRequest, "to is required", "MISSING_FIELD")
		return
	}

	// Normalise bare phone numbers to JID form.
	toJID := normaliseJID(req.To)
	if !jidRe.MatchString(toJID) {
		writeError(w, http.StatusBadRequest, "invalid JID format", "INVALID_JID")
		return
	}
	if req.Text == "" {
		writeError(w, http.StatusBadRequest, "text is required", "MISSING_FIELD")
		return
	}

	destJID, err := types.ParseJID(toJID)
	if err != nil {
		writeError(w, http.StatusBadRequest, "cannot parse JID", "INVALID_JID")
		return
	}
	destJID = destJID.ToNonAD()
	canonicalChatJID := destJID.String()

	// Validate and normalize optional mentions.
	normalizedMentions := make([]string, 0, len(req.Mentions))
	seenMentions := make(map[string]struct{}, len(req.Mentions))
	for _, rawMention := range req.Mentions {
		mj := normaliseJID(strings.TrimSpace(rawMention))
		if !jidRe.MatchString(mj) {
			writeError(w, http.StatusBadRequest, "invalid mention JID format", "INVALID_JID")
			return
		}
		norm := normalizeNonADJID(mj)
		if norm == "" {
			writeError(w, http.StatusBadRequest, "invalid mention JID format", "INVALID_JID")
			return
		}
		if _, dup := seenMentions[norm]; dup {
			continue
		}
		seenMentions[norm] = struct{}{}
		normalizedMentions = append(normalizedMentions, norm)
	}

	// Validate idempotency key requirements.
	if !p.IsTrustedLegacy && p.RequireIdempotencyKey && req.IdempotencyKey == "" {
		writeError(w, http.StatusBadRequest, "idempotency_key is required for this caller", "IDEMPOTENCY_KEY_REQUIRED")
		return
	}
	if req.IdempotencyKey != "" && !validateIdempotencyKey(req.IdempotencyKey) {
		writeError(w, http.StatusBadRequest, "invalid idempotency_key format", "INVALID_IDEMPOTENCY_KEY")
		return
	}

	// Enforce destination chat authorization.
	_, allowedExpanded, scopeErr := resolveAuthorizedChats(r.Context(), p, []string{canonicalChatJID}, h.client)
	if scopeErr != "" {
		writeScopeViolation(w, scopeErr)
		return
	}

	strictQuote := req.StrictQuote || (!p.IsTrustedLegacy && p.RequireStrictQuote)
	quotedParticipant := strings.TrimSpace(req.QuotedParticipant)
	normalizedParticipant := normalizeNonADJID(normaliseJID(quotedParticipant))
	if normalizedParticipant != "" {
		quotedParticipant = normalizedParticipant
	}
	fingerprint := func(participant string) string {
		return computeSendFingerprint(sendFingerprintInput{
			To:                     canonicalChatJID,
			Text:                   req.Text,
			QuotedMessageID:        req.QuotedMessageID,
			QuotedParticipant:      participant,
			Mentions:               normalizedMentions,
			StrictQuote:            strictQuote,
			ExpectedQuotedRevision: req.ExpectedQuotedRevision,
		})
	}

	// Resolve a keyed replay before consulting mutable quote state. Hold the
	// lock through reservation and dispatch if this is a new request.
	if req.IdempotencyKey != "" {
		lockKey := accountJID + "\x00" + p.CallerID + "\x00" + req.IdempotencyKey
		release, lockErr := h.sendLocks.Acquire(r.Context(), lockKey)
		if lockErr != nil {
			writeSendError(w, http.StatusConflict, "outbound send with this idempotency key is already in progress", "SEND_IN_PROGRESS", false)
			return
		}
		defer release()

		existing, err := h.store.GetOutboundSendStatus(r.Context(), accountJID, p.CallerID, req.IdempotencyKey)
		if err == nil && existing != nil {
			if strictQuote && quotedParticipant == "" {
				quotedParticipant = existing.QuotedParticipant
			}
			if existing.RequestFingerprint != fingerprint(quotedParticipant) {
				writeError(w, http.StatusConflict, "idempotency_key already used with a different request payload", "IDEMPOTENCY_CONFLICT")
				return
			}
			h.writeExistingSend(w, isV2, existing)
			return
		}
		if !errors.Is(err, store.ErrSendIntentNotFound) {
			h.log.Error("lookup outbound send intent", "error_class", "DB_ERROR")
			writeError(w, http.StatusInternalServerError, "failed to get outbound send status", "DB_ERROR")
			return
		}
	}

	// Strict quote / anchor validation for new sends only.
	chatAliases := h.expandAliases(r.Context(), canonicalChatJID)
	if strictQuote {
		if req.QuotedMessageID == "" {
			writeError(w, http.StatusBadRequest, "quotedMessageId is required in strict_quote mode", "INVALID_REQUEST")
			return
		}
		anchor, err := h.store.GetMessageByIDScoped(req.QuotedMessageID, canonicalChatJID, chatAliases)
		if err != nil {
			if errors.Is(err, sql.ErrNoRows) {
				writeError(w, http.StatusNotFound, "quoted message not found in target chat", "QUOTE_NOT_FOUND")
				return
			}
			h.log.Error("strict quote lookup", "error_class", "DB_ERROR")
			writeError(w, http.StatusInternalServerError, "failed to verify quoted message", "DB_ERROR")
			return
		}
		if code := verifyRecordScope(p, allowedExpanded, anchor.AccountJID, anchor.ChatJID, anchor.ChatAltJID); code != "" {
			writeScopeViolation(w, code)
			return
		}
		if anchor.IsRevoked {
			writeError(w, http.StatusConflict, "quoted message has been revoked", "QUOTE_REVOKED")
			return
		}
		if req.ExpectedQuotedRevision > 0 && anchor.Revision != req.ExpectedQuotedRevision {
			writeError(w, http.StatusConflict, "quoted message revision does not match expected_quoted_revision", "QUOTE_REVISION_MISMATCH")
			return
		}

		anchorSender := normalizeNonADJID(anchor.Sender)
		if anchorSender == "" {
			anchorSender = anchor.Sender
		}
		if quotedParticipant != "" {
			allowedSenders := make(map[string]bool)
			if anchorSender != "" {
				allowedSenders[anchorSender] = true
				for _, alias := range h.expandAliases(r.Context(), anchorSender) {
					allowedSenders[alias] = true
				}
			}
			if anchor.SenderAltJID != "" {
				allowedSenders[anchor.SenderAltJID] = true
				for _, alias := range h.expandAliases(r.Context(), anchor.SenderAltJID) {
					allowedSenders[alias] = true
				}
			}
			if normalizedParticipant == "" || !allowedSenders[quotedParticipant] {
				writeError(w, http.StatusConflict, "quotedParticipant does not match stored message sender", "QUOTE_PARTICIPANT_MISMATCH")
				return
			}
		} else {
			quotedParticipant = anchorSender
		}
	} else if req.QuotedMessageID != "" {
		if req.ExpectedQuotedRevision > 0 {
			anchor, err := h.store.GetMessageByIDScoped(req.QuotedMessageID, canonicalChatJID, chatAliases)
			if err != nil {
				if errors.Is(err, sql.ErrNoRows) {
					writeError(w, http.StatusNotFound, "quoted message not found in target chat", "QUOTE_NOT_FOUND")
					return
				}
				h.log.Error("quote revision lookup", "error_class", "DB_ERROR")
				writeError(w, http.StatusInternalServerError, "failed to verify quoted message", "DB_ERROR")
				return
			}
			if code := verifyRecordScope(p, allowedExpanded, anchor.AccountJID, anchor.ChatJID, anchor.ChatAltJID); code != "" {
				writeScopeViolation(w, code)
				return
			}
			if anchor.IsRevoked {
				writeError(w, http.StatusConflict, "quoted message has been revoked", "QUOTE_REVOKED")
				return
			}
			if anchor.Revision != req.ExpectedQuotedRevision {
				writeError(w, http.StatusConflict, "quoted message revision does not match expected_quoted_revision", "QUOTE_REVISION_MISMATCH")
				return
			}
		}
	}

	chatAltJID := ""
	if h.client != nil {
		chatAltJID = h.client.ResolveAltJIDString(r.Context(), canonicalChatJID)
	}
	senderAltJID := ""
	if self.LIDJID != "" && self.LIDJID != accountJID {
		senderAltJID = self.LIDJID
	}

	// ---- Keyed idempotent send flow -------------------------------------
	if req.IdempotencyKey != "" {
		reservedID := h.client.GenerateMessageID()
		beginRes, err := h.store.BeginOutboundSendIntent(r.Context(), store.BeginSendIntentParams{
			AccountJID:         accountJID,
			CallerID:           p.CallerID,
			IdempotencyKey:     req.IdempotencyKey,
			RequestFingerprint: fingerprint(quotedParticipant),
			ChatJID:            canonicalChatJID,
			ChatAltJID:         chatAltJID,
			TextContent:        req.Text,
			QuotedMessageID:    req.QuotedMessageID,
			QuotedParticipant:  quotedParticipant,
			MentionedJIDs:      normalizedMentions,
			ReservedMessageID:  reservedID,
		})
		if err != nil {
			if errors.Is(err, store.ErrIdempotencyConflict) {
				writeError(w, http.StatusConflict, "idempotency_key already used with a different request payload", "IDEMPOTENCY_CONFLICT")
				return
			}
			h.log.Error("begin outbound send intent", "error_class", "DB_ERROR")
			writeError(w, http.StatusInternalServerError, "failed to reserve outbound send intent", "DB_ERROR")
			return
		}

		if beginRes.Existing {
			// Another writer may have reserved the key after the initial lookup.
			h.writeExistingSend(w, isV2, beginRes.Intent)
			return
		}

		// New pending intent reserved; now check live connection state.
		if !h.isClientReadyToSend() {
			h.finishKeyedSendError(w, isV2, beginRes.Intent, http.StatusServiceUnavailable, "not connected to WhatsApp", "NOT_CONNECTED", true)
			return
		}

		ephemeral := h.getEphemeralExpiry(r.Context(), destJID)
		waMsg := buildTextMessage(req.Text, req.QuotedMessageID, quotedParticipant, normalizedMentions, ephemeral)

		resp, sendErr := h.client.SendMessage(r.Context(), destJID, waMsg, whatsmeow.SendRequestExtra{ID: reservedID})
		if sendErr != nil {
			httpStatus, code, retrySafe, isUnknown := classifySendError(sendErr)
			h.log.Warn("keyed send failed", "code", code, "unknown", isUnknown)
			h.finishKeyedSendError(w, isV2, beginRes.Intent, httpStatus, "send failed", code, retrySafe)
			return
		}

		if respChat := normalizeNonADJID(resp.Chat.String()); store.IsPNLIDCounterpart(canonicalChatJID, respChat) {
			chatAltJID = respChat
		}
		confirmedID := resp.ID
		if confirmedID == "" {
			confirmedID = reservedID
		}
		sentAt := resp.Timestamp
		if sentAt.IsZero() {
			sentAt = time.Now().UTC()
		}

		// Commit confirmation on a detached context so HTTP client disconnect
		// does not abort persisting an already-dispatched message.
		commitCtx, cancelCommit := context.WithTimeout(context.Background(), 10*time.Second)
		confirmedIntent, commitErr := h.store.CompleteConfirmedOutboundSend(commitCtx, store.ConfirmSendParams{
			AccountJID:        accountJID,
			CallerID:          p.CallerID,
			IdempotencyKey:    req.IdempotencyKey,
			MessageID:         confirmedID,
			ChatJID:           canonicalChatJID,
			ChatAltJID:        chatAltJID,
			SenderJID:         accountJID,
			SenderAltJID:      senderAltJID,
			TextContent:       req.Text,
			QuotedMessageID:   req.QuotedMessageID,
			QuotedParticipant: quotedParticipant,
			MentionedJIDs:     normalizedMentions,
			SentAt:            sentAt,
		})
		cancelCommit()

		if commitErr != nil {
			h.log.Error("post-send persistence failed", "error_class", "DB_ERROR")
			h.finishKeyedSendError(w, isV2, beginRes.Intent, http.StatusServiceUnavailable, "send dispatched but local confirmation failed; query /api/send/status", "POST_SEND_PERSIST_FAILED", false)
			return
		}

		h.writeConfirmedSend(w, isV2, confirmedIntent, false)
		return
	}

	// ---- Unkeyed legacy send flow ---------------------------------------
	if !h.isClientReadyToSend() {
		writeError(w, http.StatusServiceUnavailable, "not connected to WhatsApp", "NOT_CONNECTED")
		return
	}

	reservedID := h.client.GenerateMessageID()
	if h.store != nil {
		if err := h.store.RecordUnkeyedOutboundOrigin(r.Context(), reservedID, canonicalChatJID, chatAltJID); err != nil {
			h.log.Warn("record unkeyed outbound origin failed", "jid", canonicalChatJID, "error_class", "DB_ERROR")
		}
	}

	ephemeral := h.getEphemeralExpiry(r.Context(), destJID)
	waMsg := buildTextMessage(req.Text, req.QuotedMessageID, quotedParticipant, normalizedMentions, ephemeral)

	resp, err := h.client.SendMessage(r.Context(), destJID, waMsg, whatsmeow.SendRequestExtra{ID: reservedID})
	if err != nil {
		h.log.Error("send message", "jid", canonicalChatJID, "error_class", "SEND_ERROR")
		writeError(w, http.StatusInternalServerError, "send failed", "SEND_ERROR")
		return
	}

	if respChat := normalizeNonADJID(resp.Chat.String()); store.IsPNLIDCounterpart(canonicalChatJID, respChat) {
		chatAltJID = respChat
	}
	confirmedID := resp.ID
	if confirmedID == "" {
		confirmedID = reservedID
	}
	sentAt := resp.Timestamp
	if sentAt.IsZero() {
		sentAt = time.Now().UTC()
	}

	if h.store != nil {
		commitCtx, cancelCommit := context.WithTimeout(context.Background(), 10*time.Second)
		if _, err := h.store.CompleteConfirmedOutboundSend(commitCtx, store.ConfirmSendParams{
			AccountJID:        accountJID,
			CallerID:          p.CallerID,
			MessageID:         confirmedID,
			ChatJID:           canonicalChatJID,
			ChatAltJID:        chatAltJID,
			SenderJID:         accountJID,
			SenderAltJID:      senderAltJID,
			TextContent:       req.Text,
			QuotedMessageID:   req.QuotedMessageID,
			QuotedParticipant: quotedParticipant,
			MentionedJIDs:     normalizedMentions,
			SentAt:            sentAt,
		}); err != nil {
			h.log.Warn("persist unkeyed outbound send failed", "jid", canonicalChatJID, "error_class", "DB_ERROR")
		}
		cancelCommit()
	}

	h.writeSendReceipt(w, isV2, SendResponseV2{
		SchemaVersion:     2,
		Success:           true,
		Status:            store.SendStatusConfirmed,
		MessageID:         confirmedID,
		Replayed:          false,
		AccountJID:        accountJID,
		ChatJID:           canonicalChatJID,
		OriginKind:        store.OriginBridgeAPI,
		OriginCaller:      p.CallerID,
		QuotedMessageID:   req.QuotedMessageID,
		QuotedParticipant: quotedParticipant,
		ReconciledVia:     store.ReconciledViaSendAck,
		Timestamp:         sentAt,
	})
}

func (h *Handler) writeSendReceipt(w http.ResponseWriter, isV2 bool, v2 SendResponseV2) {
	if isV2 {
		writeJSON(w, http.StatusOK, v2)
		return
	}
	writeJSON(w, http.StatusOK, SendResponse{
		Success:   v2.Success,
		MessageID: v2.MessageID,
	})
}

func (h *Handler) writeExistingSend(w http.ResponseWriter, isV2 bool, intent *store.OutboundSendIntent) {
	switch intent.Status {
	case store.SendStatusConfirmed:
		h.writeConfirmedSend(w, isV2, intent, true)
	case store.SendStatusPending:
		writeSendError(w, http.StatusConflict, "outbound send with this idempotency key is already in progress", "SEND_IN_PROGRESS", false)
	case store.SendStatusUnknown:
		writeSendError(w, http.StatusConflict, "outbound send outcome is unknown; query /api/send/status before retrying", "SEND_OUTCOME_UNKNOWN", false)
	case store.SendStatusFailed:
		errCode := intent.ErrorCode
		if errCode == "" {
			errCode = "SEND_FAILED"
		}
		status := http.StatusBadGateway
		if errCode == "NOT_CONNECTED" {
			status = http.StatusServiceUnavailable
		}
		writeSendError(w, status, "prior send attempt for this idempotency key failed", errCode, intent.RetrySafe)
	default:
		writeSendError(w, http.StatusConflict, "outbound send outcome is unknown", "SEND_OUTCOME_UNKNOWN", false)
	}
}

func (h *Handler) writeConfirmedSend(w http.ResponseWriter, isV2 bool, intent *store.OutboundSendIntent, replayed bool) {
	ts := intent.UpdatedAt
	if intent.SentAt != nil {
		ts = *intent.SentAt
	}
	h.writeSendReceipt(w, isV2, SendResponseV2{
		SchemaVersion:     2,
		Success:           true,
		Status:            store.SendStatusConfirmed,
		MessageID:         intent.ConfirmedMessageID,
		IdempotencyKey:    intent.IdempotencyKey,
		Replayed:          replayed,
		AccountJID:        intent.AccountJID,
		ChatJID:           intent.ChatJID,
		OriginKind:        store.OriginBridgeAPI,
		OriginCaller:      intent.CallerID,
		QuotedMessageID:   intent.QuotedMessageID,
		QuotedParticipant: intent.QuotedParticipant,
		ReconciledVia:     intent.ReconciledVia,
		Timestamp:         ts,
	})
}

// A send error is retry-safe only after the pending -> failed write commits.
// Persist and recheck independently of HTTP cancellation: an echo or receipt
// can win the transition even if the transport returned an error.
func (h *Handler) finishKeyedSendError(w http.ResponseWriter, isV2 bool, intent *store.OutboundSendIntent, status int, msg, code string, retrySafe bool) {
	markCtx, cancelMark := context.WithTimeout(context.Background(), 5*time.Second)
	var transitioned bool
	var markErr error
	if retrySafe {
		transitioned, markErr = h.store.MarkOutboundSendFailed(markCtx, intent.AccountJID, intent.CallerID, intent.IdempotencyKey, code, true)
	} else {
		transitioned, markErr = h.store.MarkOutboundSendUnknown(markCtx, intent.AccountJID, intent.CallerID, intent.IdempotencyKey, code)
	}
	cancelMark()
	if markErr != nil || !transitioned {
		readCtx, cancelRead := context.WithTimeout(context.Background(), 5*time.Second)
		current, err := h.store.GetOutboundSendStatus(readCtx, intent.AccountJID, intent.CallerID, intent.IdempotencyKey)
		cancelRead()
		if err == nil && current != nil && current.Status == store.SendStatusConfirmed {
			h.writeConfirmedSend(w, isV2, current, false)
			return
		}
		h.log.Warn("outbound send transition not verified", "code", code)
		writeSendError(w, http.StatusServiceUnavailable, "send outcome unknown; query /api/send/status", "SEND_OUTCOME_UNKNOWN", false)
		return
	}
	if code == "POST_SEND_PERSIST_FAILED" {
		code = "SEND_OUTCOME_UNKNOWN"
	}
	writeSendError(w, status, msg, code, retrySafe)
}

// ---- GET /api/send/status/{key} -----------------------------------------

// GetSendStatus returns the durable status of an idempotent outbound send
// intent scoped strictly to (currentAccountJID, callerID, key). MessageID is
// returned ONLY when status == "confirmed".
func (h *Handler) GetSendStatus(w http.ResponseWriter, r *http.Request) {
	p, ok := h.requireOperation(w, r, OpSendStatus)
	if !ok {
		return
	}

	accountJID := h.currentAccountJID()
	if !requireAccountScope(w, p, accountJID) {
		return
	}

	key, err := extractRouteParam(r, "key")
	if err != nil || !validateIdempotencyKey(key) {
		writeError(w, http.StatusBadRequest, "invalid idempotency_key format", "INVALID_IDEMPOTENCY_KEY")
		return
	}

	intent, err := h.store.GetOutboundSendStatus(r.Context(), accountJID, p.CallerID, key)
	if err != nil {
		if errors.Is(err, store.ErrSendIntentNotFound) {
			writeError(w, http.StatusNotFound, "outbound send intent not found", "SEND_INTENT_NOT_FOUND")
			return
		}
		h.log.Error("get send status", "error_class", "DB_ERROR")
		writeError(w, http.StatusInternalServerError, "failed to get outbound send status", "DB_ERROR")
		return
	}

	// Mandatory chat and account scope recheck before returning intent state.
	_, allowedExpanded, scopeErr := resolveAuthorizedChats(r.Context(), p, nil, h.client)
	if scopeErr != "" {
		writeScopeViolation(w, scopeErr)
		return
	}
	if code := verifyRecordScope(p, allowedExpanded, intent.AccountJID, intent.ChatJID, intent.ChatAltJID); code != "" {
		writeScopeViolation(w, code)
		return
	}

	msgID := ""
	if intent.Status == store.SendStatusConfirmed {
		msgID = intent.ConfirmedMessageID
	}

	writeJSON(w, http.StatusOK, SendStatusResponse{
		SchemaVersion:     2,
		IdempotencyKey:    intent.IdempotencyKey,
		Status:            intent.Status,
		AccountJID:        intent.AccountJID,
		ChatJID:           intent.ChatJID,
		OriginKind:        store.OriginBridgeAPI,
		OriginCaller:      intent.CallerID,
		MessageID:         msgID,
		QuotedMessageID:   intent.QuotedMessageID,
		QuotedParticipant: intent.QuotedParticipant,
		RetrySafe:         intent.RetrySafe,
		ReconciledVia:     intent.ReconciledVia,
		ErrorCode:         intent.ErrorCode,
		SentAt:            intent.SentAt,
		CreatedAt:         intent.CreatedAt,
		UpdatedAt:         intent.UpdatedAt,
	})
}

// ---- POST /api/send/media -----------------------------------------------

// SendMedia sends a media file (image, video, audio, document, or PTT voice note).
// Accepts multipart/form-data with fields: to, media_type, caption (optional),
// ptt (optional, "true"), and file (the file upload). This matches what the
// Python MCP client sends via post_multipart.
func (h *Handler) SendMedia(w http.ResponseWriter, r *http.Request) {
	if !h.isClientReadyToSend() {
		writeError(w, http.StatusServiceUnavailable, "not connected to WhatsApp", "NOT_CONNECTED")
		return
	}

	// Parse multipart form (max 100 MB).
	if err := r.ParseMultipartForm(100 << 20); err != nil {
		writeError(w, http.StatusBadRequest, "expected multipart/form-data", "INVALID_FORM")
		return
	}

	toRaw := r.FormValue("to")
	if toRaw == "" {
		writeError(w, http.StatusBadRequest, "to is required", "MISSING_FIELD")
		return
	}
	toJID := normaliseJID(toRaw)
	if !jidRe.MatchString(toJID) {
		writeError(w, http.StatusBadRequest, "invalid JID format", "INVALID_JID")
		return
	}

	jid, err := types.ParseJID(toJID)
	if err != nil {
		writeError(w, http.StatusBadRequest, "cannot parse JID", "INVALID_JID")
		return
	}

	caption := r.FormValue("caption")
	mediaType := r.FormValue("media_type")
	ptt := strings.ToLower(r.FormValue("ptt")) == "true"

	// Retrieve the uploaded file.
	var (
		fileHeader *multipart.FileHeader
	)
	if r.MultipartForm != nil && r.MultipartForm.File != nil {
		if fhs := r.MultipartForm.File["file"]; len(fhs) > 0 {
			fileHeader = fhs[0]
		}
	}
	if fileHeader == nil {
		writeError(w, http.StatusBadRequest, "file upload is required", "MISSING_FIELD")
		return
	}

	// Save the uploaded file to a temp path in the data directory so the
	// media.Upload helper can read it from disk.
	tmpPath, cleanup, err := media.SaveUploadedFile(fileHeader, h.client.DataDir())
	if err != nil {
		h.log.Error("save uploaded file", "name", fileHeader.Filename, "err", err)
		writeError(w, http.StatusInternalServerError, "failed to save uploaded file", "UPLOAD_ERROR")
		return
	}
	defer cleanup()

	// Use the original filename for type detection if media_type was omitted.
	if mediaType == "" {
		mediaType = media.DetectTypeFromFilename(filepath.Base(fileHeader.Filename))
	}

	result, err := media.Upload(r.Context(), h.client.WA, tmpPath, caption, mediaType, ptt)
	if err != nil {
		h.log.Error("upload media", "media_type", mediaType, "err", err)
		writeError(w, http.StatusInternalServerError, "upload failed", "UPLOAD_ERROR")
		return
	}

	ephemeral := h.getEphemeralExpiry(r.Context(), jid)
	if ephemeral > 0 {
		injectEphemeralExpiry(result.Message, ephemeral)
	}

	reservedID := h.client.GenerateMessageID()
	if h.store != nil {
		chatAlt := h.client.ResolveAltJIDString(r.Context(), toJID)
		_ = h.store.RecordUnkeyedOutboundOrigin(r.Context(), reservedID, toJID, chatAlt)
	}

	resp, err := h.client.SendMessage(r.Context(), jid, result.Message, whatsmeow.SendRequestExtra{ID: reservedID})
	if err != nil {
		h.log.Error("send media message", "jid", toJID, "error_class", "SEND_ERROR")
		writeError(w, http.StatusInternalServerError, "send failed", "SEND_ERROR")
		return
	}

	writeJSON(w, http.StatusOK, SendMediaResponse{
		Success:   true,
		MessageID: resp.ID,
	})
}

// getEphemeralExpiry returns the disappearing message timer (in seconds) for a
// group JID, or 0 if the JID is not a group or ephemeral messaging is not
// enabled.
func (h *Handler) getEphemeralExpiry(ctx context.Context, jid types.JID) uint32 {
	if jid.Server != types.GroupServer || h.client == nil {
		return 0
	}
	info, err := h.client.GetGroupInfo(ctx, jid)
	if err != nil || info == nil || !info.IsEphemeral {
		return 0
	}
	return info.DisappearingTimer
}

// buildTextMessage constructs the waE2E.Message proto for a text send,
// optionally with a quoted message context and/or mentions.
func buildTextMessage(text, quotedID, quotedParticipant string, mentions []string, ephemeralExpiry uint32) *waE2E.Message {
	needsExtended := quotedID != "" || len(mentions) > 0 || ephemeralExpiry > 0

	if !needsExtended {
		return &waE2E.Message{
			Conversation: proto.String(text),
		}
	}

	ext := &waE2E.ExtendedTextMessage{
		Text: proto.String(text),
	}

	if quotedID != "" || len(mentions) > 0 || ephemeralExpiry > 0 {
		ci := &waE2E.ContextInfo{}
		if quotedID != "" {
			ci.StanzaID = proto.String(quotedID)
			ci.Participant = proto.String(quotedParticipant)
		}
		if len(mentions) > 0 {
			ci.MentionedJID = mentions
		}
		if ephemeralExpiry > 0 {
			ci.Expiration = proto.Uint32(ephemeralExpiry)
		}
		ext.ContextInfo = ci
	}

	return &waE2E.Message{ExtendedTextMessage: ext}
}

// ---- POST /api/send/reaction --------------------------------------------

// SendReaction reacts to a target message with an emoji. An empty emoji removes
// a previously sent reaction. The request body mirrors the MCP client contract:
// chat_jid, message_id, emoji, and optional sender (the author of the target
// message; omit for one's own message).
func (h *Handler) SendReaction(w http.ResponseWriter, r *http.Request) {
	if !h.isClientReadyToSend() {
		writeError(w, http.StatusServiceUnavailable, "not connected to WhatsApp", "NOT_CONNECTED")
		return
	}

	var req ReactRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		writeError(w, http.StatusBadRequest, "invalid JSON body", "INVALID_JSON")
		return
	}
	if req.ChatJID == "" || req.MessageID == "" {
		writeError(w, http.StatusBadRequest, "chat_jid and message_id are required", "MISSING_FIELD")
		return
	}

	chatJID := normaliseJID(req.ChatJID)
	if !jidRe.MatchString(chatJID) {
		writeError(w, http.StatusBadRequest, "invalid chat_jid format", "INVALID_JID")
		return
	}
	chat, err := types.ParseJID(chatJID)
	if err != nil {
		writeError(w, http.StatusBadRequest, "cannot parse chat_jid", "INVALID_JID")
		return
	}

	sender := types.EmptyJID
	if req.Sender != "" {
		senderJID := normaliseJID(req.Sender)
		if !jidRe.MatchString(senderJID) {
			writeError(w, http.StatusBadRequest, "invalid sender format", "INVALID_JID")
			return
		}
		sender, err = types.ParseJID(senderJID)
		if err != nil {
			writeError(w, http.StatusBadRequest, "cannot parse sender", "INVALID_JID")
			return
		}
	}

	resp, err := h.client.React(r.Context(), chat, sender, req.MessageID, req.Emoji)
	if err != nil {
		h.log.Error("send reaction", "chat", chatJID, "target", req.MessageID, "error_class", "SEND_ERROR")
		writeError(w, http.StatusInternalServerError, "send failed", "SEND_ERROR")
		return
	}

	writeJSON(w, http.StatusOK, SendResponse{Success: true, MessageID: resp.ID})
}

// ---- POST /api/send/edit ------------------------------------------------

// EditMessage edits a previously sent message, replacing its text. Only
// messages sent by this account can be edited. After WhatsApp accepts the edit,
// the change is persisted immediately in PostgreSQL and emits message.edited.
func (h *Handler) EditMessage(w http.ResponseWriter, r *http.Request) {
	if !h.isClientReadyToSend() {
		writeError(w, http.StatusServiceUnavailable, "not connected to WhatsApp", "NOT_CONNECTED")
		return
	}

	p, ok := h.resolvePrincipal(w, r)
	if !ok {
		return
	}

	var req EditRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		writeError(w, http.StatusBadRequest, "invalid JSON body", "INVALID_JSON")
		return
	}
	if req.ChatJID == "" || req.MessageID == "" || req.NewText == "" {
		writeError(w, http.StatusBadRequest, "chat_jid, message_id, and new_text are required", "MISSING_FIELD")
		return
	}

	chatJID := normaliseJID(req.ChatJID)
	if !jidRe.MatchString(chatJID) {
		writeError(w, http.StatusBadRequest, "invalid chat_jid format", "INVALID_JID")
		return
	}
	chat, err := types.ParseJID(chatJID)
	if err != nil {
		writeError(w, http.StatusBadRequest, "cannot parse chat_jid", "INVALID_JID")
		return
	}

	resp, err := h.client.Edit(r.Context(), chat, req.MessageID, req.NewText)
	if err != nil {
		h.log.Error("edit message", "chat", chatJID, "target", req.MessageID, "error_class", "SEND_ERROR")
		writeError(w, http.StatusInternalServerError, "send failed", "SEND_ERROR")
		return
	}

	if h.store != nil {
		self := h.selfIdentity()
		senderAlt := ""
		if self.LIDJID != "" && self.LIDJID != self.AccountJID {
			senderAlt = self.LIDJID
		}
		chatAlt := h.client.ResolveAltJIDString(r.Context(), chatJID)
		editedAt := resp.Timestamp
		if editedAt.IsZero() {
			editedAt = time.Now().UTC()
		}
		commitCtx, cancelCommit := context.WithTimeout(context.Background(), 10*time.Second)
		if _, err := h.store.ApplyMessageEdit(commitCtx, store.MessageEditParams{
			AccountJID:      self.AccountJID,
			TargetMessageID: req.MessageID,
			EditMessageID:   resp.ID,
			ChatJID:         chatJID,
			ChatAltJID:      chatAlt,
			Sender:          self.AccountJID,
			SenderAltJID:    senderAlt,
			IsFromMe:        true,
			OriginKind:      store.OriginBridgeAPI,
			OriginCaller:    p.CallerID,
			CaptureSource:   store.CaptureSourceOutboundAPI,
			NewContent:      req.NewText,
			MentionedJIDs:   []string{},
			MentionsKnown:   true,
			EditTimestampMS: editedAt.UnixMilli(),
			EditedAt:        editedAt,
		}); err != nil {
			h.log.Warn("local persistence of bridge edit failed", "chat", chatJID, "error_class", "DB_ERROR")
		}
		cancelCommit()
	}

	writeJSON(w, http.StatusOK, SendResponse{Success: true, MessageID: resp.ID})
}

// ---- POST /api/send/revoke ----------------------------------------------

// RevokeMessage revokes (deletes for everyone) a target message. Omit sender to
// revoke one's own message; supply the original sender when a group admin
// revokes another member's message. After WhatsApp accepts the revocation, the
// change is persisted immediately in PostgreSQL and emits message.revoked.
func (h *Handler) RevokeMessage(w http.ResponseWriter, r *http.Request) {
	if !h.isClientReadyToSend() {
		writeError(w, http.StatusServiceUnavailable, "not connected to WhatsApp", "NOT_CONNECTED")
		return
	}

	p, ok := h.resolvePrincipal(w, r)
	if !ok {
		return
	}

	var req RevokeRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		writeError(w, http.StatusBadRequest, "invalid JSON body", "INVALID_JSON")
		return
	}
	if req.ChatJID == "" || req.MessageID == "" {
		writeError(w, http.StatusBadRequest, "chat_jid and message_id are required", "MISSING_FIELD")
		return
	}

	chatJID := normaliseJID(req.ChatJID)
	if !jidRe.MatchString(chatJID) {
		writeError(w, http.StatusBadRequest, "invalid chat_jid format", "INVALID_JID")
		return
	}
	chat, err := types.ParseJID(chatJID)
	if err != nil {
		writeError(w, http.StatusBadRequest, "cannot parse chat_jid", "INVALID_JID")
		return
	}

	sender := types.EmptyJID
	if req.Sender != "" {
		senderJID := normaliseJID(req.Sender)
		if !jidRe.MatchString(senderJID) {
			writeError(w, http.StatusBadRequest, "invalid sender format", "INVALID_JID")
			return
		}
		sender, err = types.ParseJID(senderJID)
		if err != nil {
			writeError(w, http.StatusBadRequest, "cannot parse sender", "INVALID_JID")
			return
		}
	}

	resp, err := h.client.Revoke(r.Context(), chat, sender, req.MessageID)
	if err != nil {
		h.log.Error("revoke message", "chat", chatJID, "target", req.MessageID, "error_class", "SEND_ERROR")
		writeError(w, http.StatusInternalServerError, "send failed", "SEND_ERROR")
		return
	}

	if h.store != nil {
		self := h.selfIdentity()
		chatAlt := h.client.ResolveAltJIDString(r.Context(), chatJID)
		revokedAt := resp.Timestamp
		if revokedAt.IsZero() {
			revokedAt = time.Now().UTC()
		}
		revokedBy := store.RevokedBySender
		targetSender := self.AccountJID
		isFromMe := true
		if !sender.IsEmpty() {
			normSender := sender.ToNonAD().String()
			if normSender != self.AccountJID && normSender != self.LIDJID {
				revokedBy = store.RevokedByAdmin
				targetSender = normSender
				isFromMe = false
			}
		}
		commitCtx, cancelCommit := context.WithTimeout(context.Background(), 10*time.Second)
		if _, err := h.store.ApplyMessageRevoke(commitCtx, store.MessageRevokeParams{
			AccountJID:      self.AccountJID,
			TargetMessageID: req.MessageID,
			ChatJID:         chatJID,
			ChatAltJID:      chatAlt,
			Sender:          targetSender,
			IsFromMe:        isFromMe,
			OriginKind:      store.OriginBridgeAPI,
			OriginCaller:    p.CallerID,
			CaptureSource:   store.CaptureSourceOutboundAPI,
			RevokedAt:       revokedAt,
			RevokedBy:       revokedBy,
			RevokedActorJID: self.AccountJID,
		}); err != nil {
			h.log.Warn("local persistence of bridge revoke failed", "chat", chatJID, "error_class", "DB_ERROR")
		}
		cancelCommit()
	}

	writeJSON(w, http.StatusOK, SendResponse{Success: true, MessageID: resp.ID})
}

// injectEphemeralExpiry sets ContextInfo.Expiration on the inner media message
// proto so that the message participates in the chat's disappearing timer.
func injectEphemeralExpiry(msg *waE2E.Message, expiry uint32) {
	setExpiry := func(ci **waE2E.ContextInfo) {
		if *ci == nil {
			*ci = &waE2E.ContextInfo{}
		}
		(*ci).Expiration = proto.Uint32(expiry)
	}
	switch {
	case msg.ImageMessage != nil:
		setExpiry(&msg.ImageMessage.ContextInfo)
	case msg.AudioMessage != nil:
		setExpiry(&msg.AudioMessage.ContextInfo)
	case msg.VideoMessage != nil:
		setExpiry(&msg.VideoMessage.ContextInfo)
	case msg.DocumentMessage != nil:
		setExpiry(&msg.DocumentMessage.ContextInfo)
	case msg.StickerMessage != nil:
		setExpiry(&msg.StickerMessage.ContextInfo)
	}
}
