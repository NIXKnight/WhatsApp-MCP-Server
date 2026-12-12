package api

import (
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"strings"
	"time"

	"github.com/go-chi/chi/v5"

	"github.com/NIXKnight/WhatsApp-MCP-Server/bridge/store"
)

func extractRouteParam(r *http.Request, name string) (string, error) {
	val := chi.URLParam(r, name)
	// chi routes against RawPath when it is present, so the captured parameter
	// is still escaped in that case. When RawPath is empty, net/url has already
	// decoded the canonical path and a second PathUnescape would corrupt values
	// containing a literal percent escape such as "%2F".
	if r.URL.RawPath != "" {
		decoded, err := url.PathUnescape(val)
		if err != nil {
			return "", err
		}
		val = decoded
	}
	return val, nil
}

// ---- GET /api/messages --------------------------------------------------

// ListMessages returns messages with optional filters: chat_jid, sender,
// after (Unix ms), before (Unix ms), query, search_mode, limit, page.
func (h *Handler) ListMessages(w http.ResponseWriter, r *http.Request) {
	isV2, err := wantsSchemaV2(r)
	if err != nil {
		writeError(w, http.StatusBadRequest, "invalid schema version", "INVALID_REQUEST")
		return
	}

	p, ok := h.requireOperation(w, r, OpMessagesRead)
	if !ok {
		return
	}
	if !requireAccountScope(w, p, h.currentAccountJID()) {
		return
	}

	q := r.URL.Query()
	limit := intParam(q.Get("limit"), 50, 1, 500)
	page := intParam(q.Get("page"), 0, 0, 10000)
	offset := page * limit

	var after, before time.Time
	if v := q.Get("after"); v != "" {
		after = parseTimestamp(v)
	}
	if v := q.Get("before"); v != "" {
		before = parseTimestamp(v)
	}

	chatJID := q.Get("chat_jid")
	if chatJID != "" && !jidRe.MatchString(chatJID) {
		writeError(w, http.StatusBadRequest, "invalid chat_jid format", "INVALID_JID")
		return
	}

	excludeRevoked, err := parseStrictBoolQuery(q.Get("exclude_revoked"))
	if err != nil {
		writeError(w, http.StatusBadRequest, "exclude_revoked must be true or false", "INVALID_REQUEST")
		return
	}

	var requested []string
	if chatJID != "" {
		requested = []string{chatJID}
	}
	effectiveFilter, allowedExpanded, scopeErr := resolveAuthorizedChats(r.Context(), p, requested, h.client)
	if scopeErr != "" {
		writeScopeViolation(w, scopeErr)
		return
	}

	sender := q.Get("sender")
	searchMode := q.Get("search_mode")
	if searchMode == "" {
		searchMode = "ilike"
	}

	params := store.QueryMessagesParams{
		ChatJID:        chatJID,
		ChatAliases:    h.expandAliases(r.Context(), chatJID),
		Sender:         sender,
		SenderAliases:  h.expandAliases(r.Context(), sender),
		After:          after,
		Before:         before,
		Query:          q.Get("query"),
		SearchMode:     searchMode,
		ExcludeRevoked: excludeRevoked,
		Limit:          limit,
		Offset:         offset,
	}
	if !p.IsTrustedLegacy {
		params.AccountJID = p.AllowedAccountJID
		params.AllowedChats = sortedBoolMapKeys(allowedExpanded)
		if chatJID != "" {
			params.ChatAliases = effectiveFilter
		}
	}

	msgs, err := h.store.ListMessages(params)
	if err != nil {
		h.log.Error("list messages", "error_class", "DB_ERROR")
		writeError(w, http.StatusInternalServerError, "failed to query messages", "DB_ERROR")
		return
	}

	for _, m := range msgs {
		if code := verifyRecordScope(p, allowedExpanded, m.AccountJID, m.ChatJID, m.ChatAltJID); code != "" {
			writeScopeViolation(w, code)
			return
		}
	}

	if q.Get("compact") == "true" {
		compact := make([]CompactMessageResponse, len(msgs))
		for i, m := range msgs {
			compact[i] = CompactMessageResponse{
				ID:            m.ID,
				SenderName:    m.SenderName,
				Content:       m.Content,
				Timestamp:     m.Timestamp.Format(time.RFC3339),
				QuotedMsgID:   m.QuotedMessageID,
				QuotedBy:      m.QuotedParticipant,
				Transcription: m.Transcription,
			}
		}
		writeJSON(w, http.StatusOK, compact)
		return
	}

	if isV2 {
		writeJSON(w, http.StatusOK, MessagesResponseV2{
			SchemaVersion: 2,
			Messages:      h.toMessageResponsesV2(r.Context(), msgs),
			Total:         len(msgs),
			Limit:         limit,
			Offset:        offset,
		})
		return
	}

	writeJSON(w, http.StatusOK, MessagesResponse{
		Messages: toMessageResponses(msgs),
		Total:    len(msgs),
		Limit:    limit,
		Offset:   offset,
	})
}

// ---- GET /api/messages/{id} ---------------------------------------------

// GetMessage returns one message identified by its message ID and actual chat JID.
func (h *Handler) GetMessage(w http.ResponseWriter, r *http.Request) {
	isV2, err := wantsSchemaV2(r)
	if err != nil {
		writeError(w, http.StatusBadRequest, "invalid schema version", "INVALID_REQUEST")
		return
	}

	p, ok := h.requireOperation(w, r, OpMessagesRead)
	if !ok {
		return
	}
	if !requireAccountScope(w, p, h.currentAccountJID()) {
		return
	}

	messageID, err := extractRouteParam(r, "id")
	if err != nil || messageID == "" {
		writeError(w, http.StatusBadRequest, "invalid message ID", "INVALID_MESSAGE_ID")
		return
	}

	chatJID := r.URL.Query().Get("chat_jid")
	if chatJID == "" {
		writeError(w, http.StatusBadRequest, "chat_jid query parameter required", "MISSING_PARAM")
		return
	}
	if !jidRe.MatchString(chatJID) {
		writeError(w, http.StatusBadRequest, "invalid chat_jid format", "INVALID_JID")
		return
	}

	effectiveFilter, allowedExpanded, scopeErr := resolveAuthorizedChats(r.Context(), p, []string{chatJID}, h.client)
	if scopeErr != "" {
		writeScopeViolation(w, scopeErr)
		return
	}

	message, err := h.store.GetMessageByIDScoped(messageID, chatJID, effectiveFilter)
	if err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			writeError(w, http.StatusNotFound, "message not found", "NOT_FOUND")
			return
		}
		h.log.Error("get message", "error_class", "DB_ERROR")
		writeError(w, http.StatusInternalServerError, "failed to get message", "DB_ERROR")
		return
	}

	if code := verifyRecordScope(p, allowedExpanded, message.AccountJID, message.ChatJID, message.ChatAltJID); code != "" {
		writeScopeViolation(w, code)
		return
	}

	if isV2 {
		writeJSON(w, http.StatusOK, MessageResponseV2Envelope{
			SchemaVersion: 2,
			Message:       h.toMessageResponseV2(r.Context(), *message),
		})
		return
	}

	writeJSON(w, http.StatusOK, MessageResponseEnvelope{
		Message: toMessageResponse(*message),
	})
}

// ---- GET /api/messages/{id}/context -------------------------------------

// MessageContext returns messages surrounding the specified message.
func (h *Handler) MessageContext(w http.ResponseWriter, r *http.Request) {
	isV2, err := wantsSchemaV2(r)
	if err != nil {
		writeError(w, http.StatusBadRequest, "invalid schema version", "INVALID_REQUEST")
		return
	}

	p, ok := h.requireOperation(w, r, OpMessagesRead)
	if !ok {
		return
	}
	if !requireAccountScope(w, p, h.currentAccountJID()) {
		return
	}

	id, err := extractRouteParam(r, "id")
	if err != nil || id == "" {
		writeError(w, http.StatusBadRequest, "invalid message ID", "INVALID_MESSAGE_ID")
		return
	}

	chatJID := r.URL.Query().Get("chat_jid")
	if chatJID == "" {
		writeError(w, http.StatusBadRequest, "chat_jid query parameter required", "MISSING_PARAM")
		return
	}
	if !jidRe.MatchString(chatJID) {
		writeError(w, http.StatusBadRequest, "invalid chat_jid format", "INVALID_JID")
		return
	}

	effectiveFilter, allowedExpanded, scopeErr := resolveAuthorizedChats(r.Context(), p, []string{chatJID}, h.client)
	if scopeErr != "" {
		writeScopeViolation(w, scopeErr)
		return
	}

	contextSize := intParam(r.URL.Query().Get("context"), 5, 1, 50)

	msgs, err := h.store.GetMessageContextScoped(id, chatJID, effectiveFilter, contextSize)
	if err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			writeError(w, http.StatusNotFound, "message not found", "NOT_FOUND")
			return
		}
		h.log.Error("message context", "error_class", "DB_ERROR")
		writeError(w, http.StatusInternalServerError, "failed to get message context", "DB_ERROR")
		return
	}

	for _, m := range msgs {
		if code := verifyRecordScope(p, allowedExpanded, m.AccountJID, m.ChatJID, m.ChatAltJID); code != "" {
			writeScopeViolation(w, code)
			return
		}
	}

	if isV2 {
		writeJSON(w, http.StatusOK, MessagesResponseV2{
			SchemaVersion: 2,
			Messages:      h.toMessageResponsesV2(r.Context(), msgs),
			Total:         len(msgs),
			Limit:         contextSize * 2,
			Offset:        0,
		})
		return
	}

	writeJSON(w, http.StatusOK, MessagesResponse{
		Messages: toMessageResponses(msgs),
		Total:    len(msgs),
		Limit:    contextSize * 2,
		Offset:   0,
	})
}

// ---- GET /api/messages/{id}/similar -------------------------------------

// SimilarMessages returns messages with embeddings closest to the specified message.
func (h *Handler) SimilarMessages(w http.ResponseWriter, r *http.Request) {
	id := chi.URLParam(r, "id")
	chatJID := r.URL.Query().Get("chat_jid")
	if chatJID == "" {
		writeError(w, http.StatusBadRequest, "chat_jid query parameter required", "MISSING_PARAM")
		return
	}
	if !jidRe.MatchString(chatJID) {
		writeError(w, http.StatusBadRequest, "invalid chat_jid format", "INVALID_JID")
		return
	}

	limit := intParam(r.URL.Query().Get("limit"), 10, 1, 100)

	results, err := h.store.FindSimilarMessages(id, chatJID, limit)
	if err != nil {
		h.log.Error("similar messages", "error_class", "DB_ERROR")
		writeError(w, http.StatusInternalServerError, "failed to find similar messages", "DB_ERROR")
		return
	}

	out := make([]MessageWithScoreResponse, len(results))
	for i, r := range results {
		out[i] = MessageWithScoreResponse{
			ID:         r.ID,
			ChatJID:    r.ChatJID,
			Content:    r.Content,
			Timestamp:  r.Timestamp,
			SenderName: r.SenderName,
			Distance:   r.Distance,
		}
	}

	writeJSON(w, http.StatusOK, SimilarMessagesResponse{
		Results: out,
		Total:   len(out),
	})
}

// ---- GET /api/check -----------------------------------------------------

// CheckNewMessages returns all messages stored after the given Unix milliseconds
// timestamp (since query param). Supports optional jid query param to restrict
// results to a single chat (used by the Python check_new_messages tool).
func (h *Handler) CheckNewMessages(w http.ResponseWriter, r *http.Request) {
	q := r.URL.Query()
	sinceParam := q.Get("since")
	var since time.Time
	if sinceParam != "" {
		since = parseTimestamp(sinceParam)
	}
	limit := intParam(q.Get("limit"), 100, 1, 500)

	chatJID := q.Get("jid")
	if chatJID != "" && !jidRe.MatchString(chatJID) {
		writeError(w, http.StatusBadRequest, "invalid jid format", "INVALID_JID")
		return
	}

	var msgs []store.MessageRow
	var err error

	jidsParam := q.Get("jids")
	if jidsParam != "" {
		jids := strings.Split(jidsParam, ",")
		msgs, err = h.store.ListMessagesSinceMultiChat(since, jids, limit)
	} else {
		msgs, err = h.store.ListMessagesSince(since, chatJID, limit)
	}
	if err != nil {
		h.log.Error("check new messages", "error_class", "DB_ERROR")
		writeError(w, http.StatusInternalServerError, "failed to query messages", "DB_ERROR")
		return
	}

	writeJSON(w, http.StatusOK, CheckResponse{
		Messages:  toMessageResponses(msgs),
		Count:     len(msgs),
		Since:     since,
		Timestamp: time.Now().UTC(),
	})
}

// ---- POST /api/check/triggers -------------------------------------------

// CheckTriggers performs a batch trigger check across multiple chats. For each
// JID it returns the inbound messages received since that chat's server-side
// watermark, optionally filtered by sender and mention, then advances the
// watermark. When dry_run is true the watermarks are not advanced, so the same
// messages would be returned on a subsequent call.
func (h *Handler) CheckTriggers(w http.ResponseWriter, r *http.Request) {
	var req TriggerRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		writeError(w, http.StatusBadRequest, "invalid JSON body", "INVALID_JSON")
		return
	}
	if len(req.JIDs) == 0 {
		writeError(w, http.StatusBadRequest, "jids is required and must not be empty", "MISSING_FIELD")
		return
	}
	for _, jid := range req.JIDs {
		if !jidRe.MatchString(jid) {
			writeError(w, http.StatusBadRequest, "invalid jid: "+jid, "INVALID_JID")
			return
		}
	}

	limit := req.Limit
	if limit <= 0 {
		limit = 100
	}

	filters := store.TriggerFilters{
		MentionJID: req.Filters.MentionJID,
		SenderJIDs: req.Filters.SenderJIDs,
	}

	res, err := h.store.CheckTriggersMulti(req.JIDs, filters, limit, req.DryRun)
	if err != nil {
		h.log.Error("check triggers", "error_class", "DB_ERROR")
		writeError(w, http.StatusInternalServerError, "failed to check triggers", "DB_ERROR")
		return
	}

	groups := make(map[string]TriggerGroupResult, len(res.Groups))
	for jid, gr := range res.Groups {
		groups[jid] = TriggerGroupResult{
			Count:    gr.Count,
			Messages: toMessageResponses(gr.Messages),
		}
	}

	writeJSON(w, http.StatusOK, TriggerResponse{
		Total:  res.Total,
		Groups: groups,
	})
}

// ---- PUT /api/messages/{id}/embedding -----------------------------------

// UpsertEmbedding stores or replaces the vector embedding for a message.
// Accepts JSON body: {"chat_jid":"...","embedding":[...384 floats...]}
func (h *Handler) UpsertEmbedding(w http.ResponseWriter, r *http.Request) {
	messageID := chi.URLParam(r, "id")
	if messageID == "" {
		writeError(w, http.StatusBadRequest, "message ID required", "MISSING_ID")
		return
	}

	var req UpsertEmbeddingRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		writeError(w, http.StatusBadRequest, "invalid JSON body", "BAD_REQUEST")
		return
	}

	if req.ChatJID == "" {
		writeError(w, http.StatusBadRequest, "chat_jid required", "MISSING_CHAT_JID")
		return
	}
	if len(req.Embedding) != store.EmbeddingDim {
		writeError(w, http.StatusBadRequest, fmt.Sprintf("embedding must have %d dimensions", store.EmbeddingDim), "BAD_EMBEDDING")
		return
	}

	// Note: The store method for upserting embeddings will be added in a future PR.
	// For now, return 501 Not Implemented.
	writeError(w, http.StatusNotImplemented, "embedding storage not yet implemented", "NOT_IMPLEMENTED")
}
