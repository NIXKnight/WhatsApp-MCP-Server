package store

import (
	"database/sql"
	"fmt"
	"strings"
	"time"

	pgvector "github.com/pgvector/pgvector-go"
)

// SearchResult is a single hit from a hybrid FTS + semantic search.
type SearchResult struct {
	ID           string
	AccountJID   string
	ChatJID      string
	ChatAltJID   string
	Sender       string
	SenderAltJID string
	Content      string
	Timestamp    time.Time
	SenderName   string
	IsFromMe     bool
	Revision     int
	IsRevoked    bool
	OriginKind   string
	OriginCaller string
	Score        float64
	Snippet      string
	MatchType    string // "fts", "semantic", or "both"
}

// SearchOptions configures hybrid, FTS-only, or vector-only search with
// server-enforced allowlist scoping and verified DM/sender alias matching.
type SearchOptions struct {
	AccountJID    string // restrict to this account when non-empty
	Query         string
	Embedding     []float32
	ChatJID       string
	ChatAliases   []string // optional verified aliases for ChatJID
	AllowedChats  []string // nil = unrestricted; non-nil empty = fail-closed (0 results); non-empty = allowlist
	Sender        string
	SenderAliases []string // optional verified aliases for Sender
	Limit         int
}

// MessageWithScore is a message paired with a similarity distance score.
type MessageWithScore struct {
	ID         string
	ChatJID    string
	Content    string
	Timestamp  time.Time
	SenderName string
	Distance   float64
}

// SearchHybrid performs Reciprocal Rank Fusion over FTS and/or vector results.
// At least one of query or embedding must be non-empty. When only one signal is
// provided the corresponding single-path SQL is used; when both are provided
// full RRF is applied.
func (s *Store) SearchHybrid(query string, embedding []float32, chatJID string, limit int) ([]SearchResult, error) {
	return s.SearchHybridWithOptions(SearchOptions{
		Query:     query,
		Embedding: embedding,
		ChatJID:   chatJID,
		Limit:     limit,
	})
}

// SearchHybridWithOptions performs hybrid RRF, FTS-only, or vector-only search
// while enforcing NOT m.is_revoked, optional server-side AllowedChats scoping,
// and verified chat/sender alias filters across all three paths.
func (s *Store) SearchHybridWithOptions(opts SearchOptions) ([]SearchResult, error) {
	hasQuery := opts.Query != ""
	hasEmbedding := len(opts.Embedding) > 0

	if !hasQuery && !hasEmbedding {
		return nil, fmt.Errorf("at least one of query or embedding must be provided")
	}

	if opts.AllowedChats != nil && len(opts.AllowedChats) == 0 {
		// Explicit empty allowlist fails closed.
		return []SearchResult{}, nil
	}

	if opts.Limit <= 0 {
		opts.Limit = 20
	}

	switch {
	case hasQuery && hasEmbedding:
		return s.searchHybridRRF(opts)
	case hasQuery:
		return s.searchFTSOnly(opts)
	default:
		return s.searchVectorOnly(opts)
	}
}

func buildSearchFilterClauses(al *argList, alias string, opts SearchOptions) string {
	var b strings.Builder
	b.WriteString(" AND NOT " + alias + ".is_revoked")
	if opts.AccountJID != "" {
		b.WriteString(" AND " + alias + ".account_jid = " + al.add(opts.AccountJID))
	}
	if len(opts.AllowedChats) > 0 {
		p := al.add(pgTextArray(opts.AllowedChats))
		b.WriteString(" AND (" + alias + ".chat_jid = ANY(" + p + "::text[]) OR " + alias + ".chat_alt_jid = ANY(" + p + "::text[]))")
	}
	if opts.ChatJID != "" {
		candidates := dedupNonEmpty(opts.ChatJID, opts.ChatAliases...)
		p := al.add(pgTextArray(candidates))
		b.WriteString(" AND (" + alias + ".chat_jid = ANY(" + p + "::text[]) OR " + alias + ".chat_alt_jid = ANY(" + p + "::text[]))")
	}
	if opts.Sender != "" {
		candidates := dedupNonEmpty(opts.Sender, opts.SenderAliases...)
		p := al.add(pgTextArray(candidates))
		b.WriteString(" AND (" + alias + ".sender = ANY(" + p + "::text[]) OR " + alias + ".sender_alt_jid = ANY(" + p + "::text[]))")
	}
	return b.String()
}

func (s *Store) searchHybridRRF(opts SearchOptions) ([]SearchResult, error) {
	al := &argList{}
	queryParam := al.add(opts.Query)
	vecParam := al.add(pgvector.NewVector(opts.Embedding))
	filters := buildSearchFilterClauses(al, "m", opts)
	limitParam := al.add(opts.Limit)

	q := `WITH fts_results AS (
    SELECT m.id, m.chat_jid,
           ROW_NUMBER() OVER (ORDER BY ts_rank(m.content_fts, plainto_tsquery('simple', ` + queryParam + `)) DESC) AS rn,
           ts_headline('simple', m.content, plainto_tsquery('simple', ` + queryParam + `), 'MaxWords=35,MinWords=15,MaxFragments=2') AS snippet
    FROM messages m
    WHERE m.content_fts @@ plainto_tsquery('simple', ` + queryParam + `)` + filters + `
    ORDER BY ts_rank(m.content_fts, plainto_tsquery('simple', ` + queryParam + `)) DESC
    LIMIT 100
),
vec_results AS (
    SELECT me.message_id AS id, me.chat_jid,
           ROW_NUMBER() OVER (ORDER BY me.embedding <=> ` + vecParam + ` ASC) AS rn
    FROM message_embeddings me
    JOIN messages m ON m.id = me.message_id AND m.chat_jid = me.chat_jid
    WHERE TRUE` + filters + `
    ORDER BY me.embedding <=> ` + vecParam + ` ASC
    LIMIT 100
),
combined AS (
    SELECT COALESCE(f.id, v.id) AS id, COALESCE(f.chat_jid, v.chat_jid) AS chat_jid,
           COALESCE(1.0/(60.0+f.rn), 0) + COALESCE(1.0/(60.0+v.rn), 0) AS score,
           CASE WHEN f.id IS NOT NULL AND v.id IS NOT NULL THEN 'both'
                WHEN f.id IS NOT NULL THEN 'fts' ELSE 'semantic' END AS match_type,
           COALESCE(f.snippet, '') AS snippet
    FROM fts_results f FULL OUTER JOIN vec_results v ON f.id = v.id AND f.chat_jid = v.chat_jid
)
SELECT c.id, m.account_jid, c.chat_jid, COALESCE(m.chat_alt_jid, ''), m.sender, COALESCE(m.sender_alt_jid, ''),
       m.content, m.timestamp, m.sender_name, m.is_from_me, m.revision, m.is_revoked,
       m.origin_kind, COALESCE(m.origin_caller, ''), c.score, c.snippet, c.match_type
FROM combined c
JOIN messages m ON m.id = c.id AND m.chat_jid = c.chat_jid
WHERE NOT m.is_revoked
ORDER BY c.score DESC LIMIT ` + limitParam

	rows, err := s.db.Query(q, al.args...)
	if err != nil {
		return nil, fmt.Errorf("hybrid search: %w", err)
	}
	defer rows.Close()
	return scanSearchResults(rows)
}

func (s *Store) searchFTSOnly(opts SearchOptions) ([]SearchResult, error) {
	al := &argList{}
	queryParam := al.add(opts.Query)
	filters := buildSearchFilterClauses(al, "m", opts)
	limitParam := al.add(opts.Limit)

	q := `SELECT m.id, m.account_jid, m.chat_jid, COALESCE(m.chat_alt_jid, ''), m.sender, COALESCE(m.sender_alt_jid, ''),
	             m.content, m.timestamp, m.sender_name, m.is_from_me, m.revision, m.is_revoked,
	             m.origin_kind, COALESCE(m.origin_caller, ''),
	             ts_rank(m.content_fts, plainto_tsquery('simple', ` + queryParam + `)) AS score,
	             ts_headline('simple', m.content, plainto_tsquery('simple', ` + queryParam + `), 'MaxWords=35,MinWords=15,MaxFragments=2') AS snippet,
	             'fts' AS match_type
	      FROM messages m
	      WHERE m.content_fts @@ plainto_tsquery('simple', ` + queryParam + `)` + filters + `
	      ORDER BY score DESC LIMIT ` + limitParam

	rows, err := s.db.Query(q, al.args...)
	if err != nil {
		return nil, fmt.Errorf("fts search: %w", err)
	}
	defer rows.Close()
	return scanSearchResults(rows)
}

func (s *Store) searchVectorOnly(opts SearchOptions) ([]SearchResult, error) {
	al := &argList{}
	vecParam := al.add(pgvector.NewVector(opts.Embedding))
	filters := buildSearchFilterClauses(al, "m", opts)
	limitParam := al.add(opts.Limit)

	q := `SELECT m.id, m.account_jid, m.chat_jid, COALESCE(m.chat_alt_jid, ''), m.sender, COALESCE(m.sender_alt_jid, ''),
	             m.content, m.timestamp, m.sender_name, m.is_from_me, m.revision, m.is_revoked,
	             m.origin_kind, COALESCE(m.origin_caller, ''),
	             1 - (me.embedding <=> ` + vecParam + `) AS score,
	             '' AS snippet, 'semantic' AS match_type
	      FROM message_embeddings me
	      JOIN messages m ON m.id = me.message_id AND m.chat_jid = me.chat_jid
	      WHERE TRUE` + filters + `
	      ORDER BY me.embedding <=> ` + vecParam + ` LIMIT ` + limitParam

	rows, err := s.db.Query(q, al.args...)
	if err != nil {
		return nil, fmt.Errorf("vector search: %w", err)
	}
	defer rows.Close()
	return scanSearchResults(rows)
}

func scanSearchResults(rows *sql.Rows) ([]SearchResult, error) {
	var results []SearchResult
	for rows.Next() {
		var r SearchResult
		var ts sql.NullTime
		if err := rows.Scan(
			&r.ID, &r.AccountJID, &r.ChatJID, &r.ChatAltJID, &r.Sender, &r.SenderAltJID,
			&r.Content, &ts, &r.SenderName, &r.IsFromMe, &r.Revision, &r.IsRevoked,
			&r.OriginKind, &r.OriginCaller, &r.Score, &r.Snippet, &r.MatchType,
		); err != nil {
			return nil, err
		}
		if ts.Valid {
			r.Timestamp = ts.Time
		}
		results = append(results, r)
	}
	return results, rows.Err()
}

// FindSimilarMessages returns messages whose embeddings are closest to the
// embedding of the specified (messageID, chatJID) message, excluding itself
// and any revoked messages.
func (s *Store) FindSimilarMessages(messageID, chatJID string, limit int) ([]MessageWithScore, error) {
	if limit <= 0 {
		limit = 10
	}
	rows, err := s.db.Query(
		`SELECT m.id, m.chat_jid, m.content, m.timestamp, m.sender_name,
		        me.embedding <=> (SELECT embedding FROM message_embeddings WHERE message_id = $1 AND chat_jid = $2) AS distance
		 FROM message_embeddings me
		 JOIN messages m ON m.id = me.message_id AND m.chat_jid = me.chat_jid
		 WHERE NOT (me.message_id = $1 AND me.chat_jid = $2)
		   AND NOT m.is_revoked
		 ORDER BY distance
		 LIMIT $3`,
		messageID, chatJID, limit,
	)
	if err != nil {
		return nil, fmt.Errorf("find similar messages: %w", err)
	}
	defer rows.Close()

	var results []MessageWithScore
	for rows.Next() {
		var ms MessageWithScore
		var ts sql.NullTime
		if err := rows.Scan(
			&ms.ID, &ms.ChatJID, &ms.Content, &ts, &ms.SenderName, &ms.Distance,
		); err != nil {
			return nil, err
		}
		if ts.Valid {
			ms.Timestamp = ts.Time
		}
		results = append(results, ms)
	}
	return results, rows.Err()
}
