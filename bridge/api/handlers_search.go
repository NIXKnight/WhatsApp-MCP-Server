package api

import (
	"encoding/json"
	"fmt"
	"net/http"

	"github.com/NIXKnight/WhatsApp-MCP-Server/bridge/store"
)

// ---- POST /api/search ---------------------------------------------------

// HybridSearch performs RRF over FTS and/or vector embeddings.
// Accepts JSON body: {"query":"...","embedding":[...],"chat_jid":"...","sender":"...","limit":20}
func (h *Handler) HybridSearch(w http.ResponseWriter, r *http.Request) {
	isV2, err := wantsSchemaV2(r)
	if err != nil {
		writeError(w, http.StatusBadRequest, "invalid schema version", "INVALID_REQUEST")
		return
	}

	p, ok := h.requireOperation(w, r, OpSearchRead)
	if !ok {
		return
	}
	if !requireAccountScope(w, p, h.currentAccountJID()) {
		return
	}

	var req HybridSearchRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		writeError(w, http.StatusBadRequest, "invalid JSON body", "INVALID_JSON")
		return
	}

	if req.Query == "" && len(req.Embedding) == 0 {
		writeError(w, http.StatusBadRequest, "at least one of query or embedding is required", "MISSING_FIELD")
		return
	}
	if len(req.Embedding) > 0 && len(req.Embedding) != store.EmbeddingDim {
		writeError(w, http.StatusBadRequest, fmt.Sprintf("embedding must have exactly %d dimensions", store.EmbeddingDim), "INVALID_EMBEDDING")
		return
	}
	if req.ChatJID != "" && !jidRe.MatchString(req.ChatJID) {
		writeError(w, http.StatusBadRequest, "invalid chat_jid format", "INVALID_JID")
		return
	}

	sender := ""
	if req.Sender != "" {
		sender = normaliseJID(req.Sender)
		if !jidRe.MatchString(sender) {
			writeError(w, http.StatusBadRequest, "invalid sender format", "INVALID_JID")
			return
		}
	}

	var requested []string
	if req.ChatJID != "" {
		requested = []string{req.ChatJID}
	}
	effectiveFilter, allowedExpanded, scopeErr := resolveAuthorizedChats(r.Context(), p, requested, h.client)
	if scopeErr != "" {
		writeScopeViolation(w, scopeErr)
		return
	}

	// When the caller supplies query text but no embedding, fetch one from the
	// L3 embedder so the existing hybrid (FTS + vector) path runs. On failure we
	// degrade gracefully: leave req.Embedding empty and let SearchHybrid fall
	// back to FTS-only rather than erroring the request.
	if h.embedder != nil && req.Query != "" && len(req.Embedding) == 0 {
		vec, err := h.embedder.Embed(r.Context(), req.Query)
		if err != nil {
			h.log.Warn("query embed failed; falling back to FTS-only", "err", err)
		} else {
			req.Embedding = vec
		}
	}

	limit := req.Limit
	if limit <= 0 {
		limit = 20
	}
	if limit > 100 {
		limit = 100
	}

	opts := store.SearchOptions{
		Query:         req.Query,
		Embedding:     req.Embedding,
		ChatJID:       req.ChatJID,
		ChatAliases:   h.expandAliases(r.Context(), req.ChatJID),
		Sender:        sender,
		SenderAliases: h.expandAliases(r.Context(), sender),
		Limit:         limit,
	}
	if !p.IsTrustedLegacy {
		opts.AccountJID = p.AllowedAccountJID
		opts.AllowedChats = sortedBoolMapKeys(allowedExpanded)
		if req.ChatJID != "" {
			opts.ChatAliases = effectiveFilter
		}
	}

	results, err := h.store.SearchHybridWithOptions(opts)
	if err != nil {
		h.log.Error("hybrid search", "error_class", "DB_ERROR")
		writeError(w, http.StatusInternalServerError, "search failed", "DB_ERROR")
		return
	}

	for _, sr := range results {
		if code := verifyRecordScope(p, allowedExpanded, sr.AccountJID, sr.ChatJID, sr.ChatAltJID); code != "" {
			writeScopeViolation(w, code)
			return
		}
	}

	if isV2 {
		out := make([]SearchResultResponseV2, len(results))
		for i, sr := range results {
			out[i] = SearchResultResponseV2{
				ID:           sr.ID,
				AccountJID:   sr.AccountJID,
				ChatJID:      sr.ChatJID,
				ChatAltJID:   sr.ChatAltJID,
				Sender:       sr.Sender,
				SenderAltJID: sr.SenderAltJID,
				Content:      sr.Content,
				Timestamp:    sr.Timestamp,
				SenderName:   sr.SenderName,
				IsFromMe:     sr.IsFromMe,
				Revision:     sr.Revision,
				IsRevoked:    sr.IsRevoked,
				OriginKind:   sr.OriginKind,
				OriginCaller: sr.OriginCaller,
				Score:        sr.Score,
				Snippet:      sr.Snippet,
				MatchType:    sr.MatchType,
			}
		}
		writeJSON(w, http.StatusOK, HybridSearchResponseV2{
			SchemaVersion: 2,
			Query:         req.Query,
			Results:       out,
			Total:         len(out),
		})
		return
	}

	out := make([]SearchResultResponse, len(results))
	for i, sr := range results {
		out[i] = SearchResultResponse{
			ID:         sr.ID,
			ChatJID:    sr.ChatJID,
			Content:    sr.Content,
			Timestamp:  sr.Timestamp,
			SenderName: sr.SenderName,
			Score:      sr.Score,
			Snippet:    sr.Snippet,
			MatchType:  sr.MatchType,
		}
	}

	writeJSON(w, http.StatusOK, HybridSearchResponse{
		Results: out,
		Total:   len(out),
	})
}

// ---- POST /api/chats/search ---------------------------------------------

// SearchChatsByTopic returns chats ranked by cosine similarity to the provided
// topic embedding. Accepts JSON body: {"embedding":[...],"limit":10}
func (h *Handler) SearchChatsByTopic(w http.ResponseWriter, r *http.Request) {
	var req ChatTopicSearchRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		writeError(w, http.StatusBadRequest, "invalid JSON body", "INVALID_JSON")
		return
	}

	if len(req.Embedding) == 0 {
		writeError(w, http.StatusBadRequest, "embedding is required", "MISSING_FIELD")
		return
	}
	if len(req.Embedding) != store.EmbeddingDim {
		writeError(w, http.StatusBadRequest, fmt.Sprintf("embedding must have exactly %d dimensions", store.EmbeddingDim), "INVALID_EMBEDDING")
		return
	}

	limit := req.Limit
	if limit <= 0 {
		limit = 10
	}
	if limit > 100 {
		limit = 100
	}

	results, err := h.store.SearchChatsByTopic(req.Embedding, limit)
	if err != nil {
		h.log.Error("chat topic search", "error_class", "DB_ERROR")
		writeError(w, http.StatusInternalServerError, "search failed", "DB_ERROR")
		return
	}

	out := make([]ChatWithScoreResponse, len(results))
	for i, cs := range results {
		out[i] = ChatWithScoreResponse{
			ChatResponse: toChatResponse(cs.ChatRow),
			Relevance:    cs.Relevance,
		}
	}

	writeJSON(w, http.StatusOK, ChatTopicSearchResponse{
		Results: out,
		Total:   len(out),
	})
}
