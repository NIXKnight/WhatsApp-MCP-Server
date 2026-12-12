package api

import (
	"bytes"
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"reflect"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/go-chi/chi/v5"
	"github.com/golang-migrate/migrate/v4"
	_ "github.com/golang-migrate/migrate/v4/database/postgres"
	"github.com/golang-migrate/migrate/v4/source/iofs"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/stdlib"
	pgvector "github.com/pgvector/pgvector-go"
	"go.mau.fi/whatsmeow"
	"go.mau.fi/whatsmeow/proto/waCommon"
	"go.mau.fi/whatsmeow/proto/waE2E"
	"go.mau.fi/whatsmeow/proto/waHistorySync"
	"go.mau.fi/whatsmeow/proto/waWeb"
	"go.mau.fi/whatsmeow/types"
	"go.mau.fi/whatsmeow/types/events"
	"google.golang.org/protobuf/proto"

	"github.com/NIXKnight/WhatsApp-MCP-Server/bridge/client"
	"github.com/NIXKnight/WhatsApp-MCP-Server/bridge/config"
	"github.com/NIXKnight/WhatsApp-MCP-Server/bridge/migrations"
	"github.com/NIXKnight/WhatsApp-MCP-Server/bridge/store"
)

// ---- Fake WhatsApp Transport --------------------------------------------

type sentRecord struct {
	To      types.JID
	Message *waE2E.Message
	Extra   whatsmeow.SendRequestExtra
}

type fakeWhatsAppTransport struct {
	mu         sync.Mutex
	accountJID string
	phoneJID   string
	lidJID     string
	connected  bool
	loggedIn   bool
	state      client.ConnectionState
	aliases    map[string]string // symmetric verified PN<->LID
	groups     map[string]*types.GroupInfo
	contacts   map[string]string
	seq        atomic.Int64
	sent       []sentRecord
	sendHook   func(ctx context.Context, to types.JID, msg *waE2E.Message, extra whatsmeow.SendRequestExtra) (whatsmeow.SendResponse, error)
}

func newFakeTransport() *fakeWhatsAppTransport {
	return &fakeWhatsAppTransport{
		accountJID: "15550001111@s.whatsapp.net",
		phoneJID:   "15550001111@s.whatsapp.net",
		lidJID:     "900011112222@lid",
		connected:  true,
		loggedIn:   true,
		state:      client.StateConnected,
		aliases: map[string]string{
			"15550001111@s.whatsapp.net": "900011112222@lid",
			"900011112222@lid":           "15550001111@s.whatsapp.net",
			"15550002222@s.whatsapp.net": "900022223333@lid",
			"900022223333@lid":           "15550002222@s.whatsapp.net",
		},
		groups:   map[string]*types.GroupInfo{},
		contacts: map[string]string{},
	}
}

func (f *fakeWhatsAppTransport) setConnected(connected, loggedIn bool, state client.ConnectionState) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.connected = connected
	f.loggedIn = loggedIn
	f.state = state
}

func (f *fakeWhatsAppTransport) setSendHook(fn func(ctx context.Context, to types.JID, msg *waE2E.Message, extra whatsmeow.SendRequestExtra) (whatsmeow.SendResponse, error)) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.sendHook = fn
}

func (f *fakeWhatsAppTransport) sentCount() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return len(f.sent)
}

func (f *fakeWhatsAppTransport) lastSent() sentRecord {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.sent[len(f.sent)-1]
}

func (f *fakeWhatsAppTransport) SendMessage(ctx context.Context, to types.JID, message *waE2E.Message, extra ...whatsmeow.SendRequestExtra) (whatsmeow.SendResponse, error) {
	var ext whatsmeow.SendRequestExtra
	if len(extra) > 0 {
		ext = extra[0]
	}
	f.mu.Lock()
	f.sent = append(f.sent, sentRecord{To: to, Message: message, Extra: ext})
	hook := f.sendHook
	f.mu.Unlock()

	if hook != nil {
		return hook(ctx, to, message, ext)
	}
	id := ext.ID
	if id == "" {
		id = f.GenerateMessageID()
	}
	return whatsmeow.SendResponse{
		ID:        id,
		Timestamp: time.Now().UTC().Truncate(time.Microsecond),
	}, nil
}

func (f *fakeWhatsAppTransport) GenerateMessageID() types.MessageID {
	n := f.seq.Add(1)
	return fmt.Sprintf("FAKE_MSG_%06d", n)
}

func (f *fakeWhatsAppTransport) GetGroupInfo(_ context.Context, jid types.JID) (*types.GroupInfo, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if gi, ok := f.groups[jid.ToNonAD().String()]; ok {
		return gi, nil
	}
	return nil, errors.New("group not found")
}

func (f *fakeWhatsAppTransport) GetContactName(_ context.Context, jid types.JID) string {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.contacts[jid.ToNonAD().String()]
}

func (f *fakeWhatsAppTransport) IsConnected() bool {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.connected
}

func (f *fakeWhatsAppTransport) IsLoggedIn() bool {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.loggedIn
}

func (f *fakeWhatsAppTransport) State() client.ConnectionState {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.state
}

func (f *fakeWhatsAppTransport) SelfIdentity() client.SelfIdentity {
	f.mu.Lock()
	defer f.mu.Unlock()
	return client.SelfIdentity{
		AccountJID:  f.accountJID,
		PhoneJID:    f.phoneJID,
		LIDJID:      f.lidJID,
		Aliases:     []string{f.phoneJID, f.lidJID},
		IsConnected: f.connected && f.loggedIn,
		State:       f.state.String(),
	}
}

func (f *fakeWhatsAppTransport) ResolveAltJID(_ context.Context, jid types.JID) types.JID {
	f.mu.Lock()
	defer f.mu.Unlock()
	altStr, ok := f.aliases[jid.ToNonAD().String()]
	if !ok {
		return types.EmptyJID
	}
	parsed, err := types.ParseJID(altStr)
	if err != nil {
		return types.EmptyJID
	}
	return parsed.ToNonAD()
}

func (f *fakeWhatsAppTransport) BuildEdit(chat types.JID, id types.MessageID, newContent *waE2E.Message) *waE2E.Message {
	return &waE2E.Message{
		EditedMessage: &waE2E.FutureProofMessage{
			Message: &waE2E.Message{
				ProtocolMessage: &waE2E.ProtocolMessage{
					Key: &waCommon.MessageKey{
						FromMe:    proto.Bool(true),
						ID:        proto.String(id),
						RemoteJID: proto.String(chat.String()),
					},
					Type:          waE2E.ProtocolMessage_MESSAGE_EDIT.Enum(),
					EditedMessage: newContent,
					TimestampMS:   proto.Int64(time.Now().UnixMilli()),
				},
			},
		},
	}
}

func (f *fakeWhatsAppTransport) BuildRevoke(chat, sender types.JID, id types.MessageID) *waE2E.Message {
	key := &waCommon.MessageKey{
		FromMe:    proto.Bool(sender.IsEmpty()),
		ID:        proto.String(id),
		RemoteJID: proto.String(chat.String()),
	}
	if !sender.IsEmpty() {
		key.Participant = proto.String(sender.String())
	}
	return &waE2E.Message{
		ProtocolMessage: &waE2E.ProtocolMessage{
			Type: waE2E.ProtocolMessage_REVOKE.Enum(),
			Key:  key,
		},
	}
}

func (f *fakeWhatsAppTransport) BuildReaction(chat, sender types.JID, id types.MessageID, reaction string) *waE2E.Message {
	return &waE2E.Message{
		ReactionMessage: &waE2E.ReactionMessage{
			Key: &waCommon.MessageKey{
				FromMe:    proto.Bool(sender.IsEmpty()),
				ID:        proto.String(id),
				RemoteJID: proto.String(chat.String()),
			},
			Text: proto.String(reaction),
		},
	}
}

// ---- Pure Unit Tests (always run without PostgreSQL) --------------------

func TestEventCursorSigningVerificationAndTampering(t *testing.T) {
	secret := sha256.Sum256([]byte("TEST_UNIT_CURSOR_SECRET"))
	otherSecret := sha256.Sum256([]byte("TEST_OTHER_CURSOR_SECRET"))

	payload := eventCursorPayload{
		V:              1,
		Seq:            42,
		Account:        "15550001111@s.whatsapp.net",
		ChatsHash:      computeChatsHash([]string{"120363000000000001@g.us"}),
		AuthScopeHash:  computeAuthScopeHash(trustedLegacyPrincipal),
		IncludeHistory: false,
	}

	tok, err := signEventCursor(payload, secret[:])
	if err != nil {
		t.Fatalf("signEventCursor failed: %v", err)
	}
	if !strings.HasPrefix(tok, "ev1.") {
		t.Fatalf("cursor missing ev1 prefix: %q", tok)
	}

	parsed, err := parseEventCursor(tok, secret[:])
	if err != nil {
		t.Fatalf("parseEventCursor failed: %v", err)
	}
	if *parsed != payload {
		t.Fatalf("parsed = %+v, want %+v", *parsed, payload)
	}

	// Wrong secret fails.
	if _, err := parseEventCursor(tok, otherSecret[:]); err == nil {
		t.Fatal("accepted cursor signed with different secret")
	}
	// Tampered payload fails.
	parts := strings.Split(tok, ".")
	tampered := parts[0] + "." + parts[1] + "A." + parts[2]
	if _, err := parseEventCursor(tampered, secret[:]); err == nil {
		t.Fatal("accepted tampered payload")
	}
	// Unknown version fails.
	if _, err := parseEventCursor("ev2."+parts[1]+"."+parts[2], secret[:]); err == nil {
		t.Fatal("accepted unknown version prefix")
	}
	// Malformed strings fail.
	for _, bad := range []string{"", "ev1", "ev1.onlytwo", "not-a-cursor"} {
		if _, err := parseEventCursor(bad, secret[:]); err == nil {
			t.Fatalf("accepted malformed cursor %q", bad)
		}
	}
}

func TestKeyedLockerSerializationAndCancellation(t *testing.T) {
	locker := newKeyedLocker()

	release1, err := locker.Acquire(context.Background(), "key-1")
	if err != nil {
		t.Fatalf("first acquire failed: %v", err)
	}

	// Cancelled waiter returns immediately and cleans up its ref count.
	cancelCtx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := locker.Acquire(cancelCtx, "key-1"); !errors.Is(err, context.Canceled) {
		t.Fatalf("cancelled acquire = %v, want context.Canceled", err)
	}

	// Independent key does not block.
	release2, err := locker.Acquire(context.Background(), "key-2")
	if err != nil {
		t.Fatalf("independent key acquire failed: %v", err)
	}
	release2()

	// Concurrent waiter on same key waits until release1.
	acquired := make(chan struct{})
	go func() {
		rel, err := locker.Acquire(context.Background(), "key-1")
		if err != nil {
			t.Errorf("second acquire failed: %v", err)
			return
		}
		close(acquired)
		rel()
	}()

	select {
	case <-acquired:
		t.Fatal("second waiter acquired key before first released")
	case <-time.After(30 * time.Millisecond):
	}

	release1()

	select {
	case <-acquired:
	case <-time.After(time.Second):
		t.Fatal("second waiter did not acquire key after release")
	}

	// Map must be empty once all holders release (no memory leak).
	deadline := time.Now().Add(time.Second)
	for {
		locker.mu.Lock()
		n := len(locker.entries)
		locker.mu.Unlock()
		if n == 0 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("keyedLocker leaked %d entries", n)
		}
		time.Sleep(5 * time.Millisecond)
	}
}

func TestScopedRouterSurfaceExcludesBroadLegacyRoutes(t *testing.T) {
	logger := testAPILogger()
	h := NewHandler(nil, nil, nil, nil, 3, logger)
	r := NewScopedRouter(h, logger, true)

	mounted := make(map[string]bool)
	if err := chi.Walk(r, func(method, route string, _ http.Handler, _ ...func(http.Handler) http.Handler) error {
		mounted[method+" "+route] = true
		return nil
	}); err != nil {
		t.Fatal(err)
	}

	wantMounted := []string{
		"GET /api/status",
		"GET /api/identity",
		"GET /api/events/head",
		"GET /api/events",
		"GET /api/messages",
		"GET /api/messages/{id}",
		"GET /api/messages/{id}/context",
		"POST /api/search",
		"POST /api/send",
		"GET /api/send/status/{key}",
	}
	for _, route := range wantMounted {
		if !mounted[route] {
			t.Fatalf("scoped router missing required route %s", route)
		}
	}
	if len(mounted) != len(wantMounted) {
		t.Fatalf("scoped router mounted unexpected extra routes: got %d (%v), want %d", len(mounted), mounted, len(wantMounted))
	}
}

func TestAuthMiddlewareFailClosedAndRedaction(t *testing.T) {
	const secretToken = "TEST_BEARER_SECRET_NEVER_LOG_ME"
	const bogusToken = "TEST_INVALID_BEARER_SECRET_NEVER_LOG_ME"
	hash := sha256Hex(secretToken)

	authCfg, err := NewAuthConfig([]config.ScopedClientConfig{
		{
			CallerID:          "agent-readonly",
			TokenSHA256:       hash,
			AllowedAccountJID: "15550001111@s.whatsapp.net",
			AllowedChatJIDs:   []string{"120363000000000001@g.us"},
			AllowedOperations: []string{OpIdentityRead},
		},
	})
	if err != nil {
		t.Fatalf("NewAuthConfig failed: %v", err)
	}

	var logBuf bytes.Buffer
	logger := slog.New(slog.NewJSONHandler(&logBuf, nil))
	tr := newFakeTransport()
	waClient := client.NewClientWithTransport(tr, nil, t.TempDir(), logger)
	h := NewHandler(waClient, nil, nil, nil, 3, logger, WithAuthConfig(authCfg))

	primary := NewRouter(h, logger, true)
	scoped := NewScopedRouter(h, logger, true)

	// Missing auth on scoped router -> 401.
	rec := httptest.NewRecorder()
	scoped.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/api/identity", nil))
	if rec.Code != http.StatusUnauthorized {
		t.Fatalf("scoped without auth = %d, want 401", rec.Code)
	}

	// Only an absent header can fall back to trusted-local on the primary router.
	if r := doJSONReq(primary, http.MethodGet, "/api/identity", nil, nil); r.Code != http.StatusOK {
		t.Fatalf("primary without auth = %d, want 200", r.Code)
	}
	for _, tc := range []struct {
		name   string
		values []string
	}{
		{"invalid bearer", []string{"Bearer " + bogusToken}},
		{"empty authorization", []string{""}},
		{"duplicate authorization", []string{"", "Bearer " + secretToken}},
	} {
		for name, router := range map[string]http.Handler{"primary": primary, "scoped": scoped} {
			t.Run(name+"/"+tc.name, func(t *testing.T) {
				req := httptest.NewRequest(http.MethodGet, "/api/identity", nil)
				for _, value := range tc.values {
					req.Header.Add("Authorization", value)
				}
				r := httptest.NewRecorder()
				router.ServeHTTP(r, req)
				if failure := requireJSONStatus[ErrorResponse](t, r, http.StatusUnauthorized); failure.Code != "UNAUTHORIZED" {
					t.Fatal("auth error must be UNAUTHORIZED")
				}
			})
		}
	}

	// Valid bearer token on scoped router succeeds on allowed op.
	req := httptest.NewRequest(http.MethodGet, "/api/identity", nil)
	req.Header.Set("Authorization", "Bearer "+secretToken)
	rec = httptest.NewRecorder()
	scoped.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("scoped with valid bearer = %d, want 200", rec.Code)
	}

	// Verify logs and error responses never leaked bearer tokens or hashes.
	logs := logBuf.String()
	for _, secret := range []string{secretToken, bogusToken, hash} {
		if strings.Contains(logs, secret) {
			t.Fatalf("logs leaked sensitive token material")
		}
	}
}

// ---- Disposable PostgreSQL test harness ---------------------------------

func sha256Hex(raw string) string {
	sum := sha256.Sum256([]byte(raw))
	return hex.EncodeToString(sum[:])
}

func openIsolatedTestEnv(t *testing.T, opts ...HandlerOption) (
	st *store.Store,
	db *sql.DB,
	tr *fakeWhatsAppTransport,
	waClient *client.Client,
	h *Handler,
	primary http.Handler,
	scoped http.Handler,
	logBuf *bytes.Buffer,
) {
	t.Helper()
	databaseURL := os.Getenv("TEST_DATABASE_URL")
	if databaseURL == "" {
		t.Skip("TEST_DATABASE_URL is not set")
	}

	pgCfg, err := pgx.ParseConfig(databaseURL)
	if err != nil {
		t.Fatalf("TEST_DATABASE_URL invalid: %v", err)
	}
	if !strings.Contains(strings.ToLower(pgCfg.Database), "test") {
		t.Fatal("TEST_DATABASE_URL database name must contain 'test'")
	}

	db = stdlib.OpenDB(*pgCfg)
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	if err := db.PingContext(ctx); err != nil {
		_ = db.Close()
		t.Fatalf("ping disposable test db: %v", err)
	}
	if _, err := db.ExecContext(ctx, "CREATE EXTENSION IF NOT EXISTS vector"); err != nil {
		_ = db.Close()
		t.Fatalf("enable vector extension: %v", err)
	}

	logBuf = &bytes.Buffer{}
	logger := slog.New(slog.NewJSONHandler(logBuf, &slog.HandlerOptions{Level: slog.LevelDebug}))

	st, err = store.NewStore(databaseURL, logger)
	if err != nil {
		_ = db.Close()
		t.Fatalf("store.NewStore failed: %v", err)
	}

	resetTestDB(t, db)
	t.Cleanup(func() {
		resetTestDB(t, db)
		_ = st.Close()
		_ = db.Close()
	})

	tr = newFakeTransport()
	waClient = client.NewClientWithTransport(tr, st, t.TempDir(), logger)

	allOpts := append([]HandlerOption{
		WithRateLimiter(NewRateLimiter(1000, 1000, 0)),
	}, opts...)
	h = NewHandler(waClient, st, nil, nil, 3, logger, allOpts...)
	primary = NewRouter(h, logger, true)
	scoped = NewScopedRouter(h, logger, true)
	return
}

func resetTestDB(t *testing.T, db *sql.DB) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	_, err := db.ExecContext(ctx, `
		TRUNCATE TABLE
			bridge_events,
			outbound_send_intents,
			bridge_outbound_origins,
			message_embeddings,
			messages_media,
			links,
			watermarks,
			messages,
			chats,
			contacts
		RESTART IDENTITY CASCADE;
		UPDATE event_feed_head
		   SET last_seq = 0,
		       min_available_seq = 1,
		       cursor_secret = '',
		       updated_at = clock_timestamp()
		 WHERE id = 1;
	`)
	if err != nil {
		t.Fatalf("reset test db failed: %v", err)
	}
}

func doJSONReq(handler http.Handler, method, target string, body any, headers map[string]string) *httptest.ResponseRecorder {
	var rdr io.Reader
	if body != nil {
		b, _ := json.Marshal(body)
		rdr = bytes.NewReader(b)
	}
	req := httptest.NewRequest(method, target, rdr)
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	for k, v := range headers {
		req.Header.Set(k, v)
	}
	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, req)
	return rec
}

// Check status and response shape without printing potentially sensitive bodies.
func requireJSONStatus[T any](t *testing.T, r *httptest.ResponseRecorder, want int) T {
	t.Helper()
	if r.Code != want {
		t.Fatalf("HTTP status = %d, want %d", r.Code, want)
	}
	var result T
	if err := json.Unmarshal(r.Body.Bytes(), &result); err != nil {
		t.Fatalf("could not decode response as %T", result)
	}
	return result
}

func mustParseJID(t *testing.T, s string) types.JID {
	t.Helper()
	j, err := types.ParseJID(s)
	if err != nil {
		t.Fatalf("parse JID %q: %v", s, err)
	}
	return j
}

// ---- Migration 000014 up -> down -> up test -----------------------------

func TestMigration000014UpDownUpPostgres(t *testing.T) {
	databaseURL := os.Getenv("TEST_DATABASE_URL")
	if databaseURL == "" {
		t.Skip("TEST_DATABASE_URL is not set")
	}
	pgCfg, err := pgx.ParseConfig(databaseURL)
	if err != nil || !strings.Contains(strings.ToLower(pgCfg.Database), "test") {
		t.Fatal("TEST_DATABASE_URL must target a disposable test database")
	}

	db := stdlib.OpenDB(*pgCfg)
	defer db.Close()
	if _, err := db.Exec("CREATE EXTENSION IF NOT EXISTS vector"); err != nil {
		t.Fatalf("create vector extension: %v", err)
	}

	src, err := iofs.New(migrations.FS, ".")
	if err != nil {
		t.Fatalf("iofs.New: %v", err)
	}
	m, err := migrate.NewWithSourceInstance("iofs", src, databaseURL)
	if err != nil {
		t.Fatalf("migrate.New: %v", err)
	}
	defer m.Close()

	if err := m.Up(); err != nil && !errors.Is(err, migrate.ErrNoChange) {
		t.Fatalf("migrate Up (1): %v", err)
	}
	ver, dirty, err := m.Version()
	if err != nil || dirty || ver != 14 {
		t.Fatalf("after Up(1): version=%d dirty=%v err=%v", ver, dirty, err)
	}

	// Step down 1 migration (000014 down -> 000013).
	if err := m.Steps(-1); err != nil {
		t.Fatalf("migrate Steps(-1) (000014 down): %v", err)
	}
	ver, dirty, err = m.Version()
	if err != nil || dirty || ver != 13 {
		t.Fatalf("after Down(000014): version=%d dirty=%v err=%v", ver, dirty, err)
	}

	var removed bool
	if err := db.QueryRow(`
		SELECT to_regclass('public.bridge_events') IS NULL
		   AND to_regclass('public.outbound_send_intents') IS NULL
		   AND to_regclass('public.event_feed_head') IS NULL
	`).Scan(&removed); err != nil {
		t.Fatal(err)
	}
	if !removed {
		t.Fatal("migration 000014 down left event feed or outbound intent tables behind")
	}

	// Step back up to 000014.
	if err := m.Up(); err != nil {
		t.Fatalf("migrate Up (2): %v", err)
	}
	ver, dirty, err = m.Version()
	if err != nil || dirty || ver != 14 {
		t.Fatalf("after Up(2): version=%d dirty=%v err=%v", ver, dirty, err)
	}
}

// ---- Phase 1: Identity, Mentions, Captions, Aliases & v1/v2 Schemas -----

func TestPhase1IdentityMentionsCaptionsAndSchemasPostgres(t *testing.T) {
	_, db, _, waClient, _, primary, _, _ := openIsolatedTestEnv(t)

	groupJID := "120363000000000001@g.us"
	alicePN := "15550002222@s.whatsapp.net"
	aliceLID := "900022223333@lid"
	unknownPN := "15559997777@s.whatsapp.net"
	baseTS := time.Date(2026, 4, 1, 10, 0, 0, 0, time.UTC)

	// 1. GET /api/identity returns exact verified self identity without secrets.
	rec := doJSONReq(primary, http.MethodGet, "/api/identity", nil, nil)
	if rec.Code != http.StatusOK {
		t.Fatalf("GET /api/identity = %d", rec.Code)
	}
	var idResp IdentityResponse
	if err := json.Unmarshal(rec.Body.Bytes(), &idResp); err != nil {
		t.Fatal(err)
	}
	if idResp.AccountJID != "15550001111@s.whatsapp.net" ||
		idResp.PhoneJID != "15550001111@s.whatsapp.net" ||
		idResp.LIDJID != "900011112222@lid" ||
		!idResp.IsConnected || idResp.State != client.StateConnected.String() ||
		!reflect.DeepEqual(idResp.Aliases, []string{"15550001111@s.whatsapp.net", "900011112222@lid"}) {
		t.Fatalf("unexpected identity response: %+v", idResp)
	}

	// 2. Seed pre-000014 legacy row (mentions_known=false, mentioned_jids=NULL).
	_, err := db.Exec(`INSERT INTO chats (jid, name, is_group) VALUES ($1, 'Group One', TRUE)`, groupJID)
	if err != nil {
		t.Fatal(err)
	}
	_, err = db.Exec(`
		INSERT INTO messages (id, chat_jid, sender, sender_name, content, timestamp, is_from_me, capture_source, mentions_known, mentioned_jids)
		VALUES ('LEGACY_1', $1, $2, 'Alice', 'legacy message', $3, FALSE, 'legacy', FALSE, NULL)
	`, groupJID, alicePN, baseTS)
	if err != nil {
		t.Fatal(err)
	}

	// MCP clients percent-encode the @ in contact and group paths.
	if _, err := db.Exec(`INSERT INTO contacts (jid, name) VALUES ($1, 'Alice')`, alicePN); err != nil {
		t.Fatal(err)
	}
	type jidResponse struct {
		JID string `json:"jid"`
	}
	for _, tc := range []struct{ path, jid string }{
		{"/api/contacts/15550002222%40s.whatsapp.net", alicePN},
		{"/api/groups/120363000000000001%40g.us", groupJID},
	} {
		r := doJSONReq(primary, http.MethodGet, tc.path, nil, nil)
		if result := requireJSONStatus[jidResponse](t, r, http.StatusOK); result.JID != tc.jid {
			t.Fatalf("GET %s did not return the decoded JID", tc.path)
		}

		// NewRequest rejects malformed escapes before routing, so inject the raw path afterwards.
		req := httptest.NewRequest(http.MethodGet, tc.path, nil)
		req.URL.RawPath = strings.Replace(tc.path, "%40", "%ZZ", 1)
		req.RequestURI = req.URL.RawPath
		bad := httptest.NewRecorder()
		primary.ServeHTTP(bad, req)
		if failure := requireJSONStatus[ErrorResponse](t, bad, http.StatusBadRequest); failure.Code != "INVALID_JID" {
			t.Fatalf("invalid escape on %s must return INVALID_JID", tc.path)
		}
	}

	// 3. Fire synthetic live events covering mentions, quotes, forwards, and captions.
	// 3a. Native mention (with :device AD-JID) + unknown mention JID.
	waClient.HandleEvent(&events.Message{
		Info: types.MessageInfo{
			MessageSource: types.MessageSource{
				Chat:      mustParseJID(t, groupJID),
				Sender:    types.JID{User: "15550002222", Device: 4, Server: types.DefaultUserServer},
				SenderAlt: mustParseJID(t, aliceLID),
				IsGroup:   true,
			},
			ID:        "MSG_NATIVE_MENTION",
			PushName:  "Alice",
			Timestamp: baseTS.Add(1 * time.Second),
		},
		Message: &waE2E.Message{
			ExtendedTextMessage: &waE2E.ExtendedTextMessage{
				Text: proto.String("hey @bot and @unknown"),
				ContextInfo: &waE2E.ContextInfo{
					MentionedJID: []string{
						"15550001111:3@s.whatsapp.net",
						unknownPN,
					},
					StanzaID:    proto.String("LEGACY_1"),
					Participant: proto.String("900022223333:9@lid"),
				},
			},
		},
	})

	// 3b. Plain text with "@15550001111" MUST NOT become a native mention.
	waClient.HandleEvent(&events.Message{
		Info: types.MessageInfo{
			MessageSource: types.MessageSource{
				Chat:    mustParseJID(t, groupJID),
				Sender:  mustParseJID(t, alicePN),
				IsGroup: true,
			},
			ID:        "MSG_TEXT_AT_ONLY",
			PushName:  "Alice",
			Timestamp: baseTS.Add(2 * time.Second),
		},
		Message: &waE2E.Message{Conversation: proto.String("hello @15550001111 in plain text")},
	})

	// 3c. Quoted message with inner MentionedJID MUST NOT bleed into outer mentions.
	waClient.HandleEvent(&events.Message{
		Info: types.MessageInfo{
			MessageSource: types.MessageSource{
				Chat:    mustParseJID(t, groupJID),
				Sender:  mustParseJID(t, alicePN),
				IsGroup: true,
			},
			ID:        "MSG_QUOTED_INNER_MENTION",
			PushName:  "Alice",
			Timestamp: baseTS.Add(3 * time.Second),
		},
		Message: &waE2E.Message{
			ExtendedTextMessage: &waE2E.ExtendedTextMessage{
				Text: proto.String("replying cleanly"),
				ContextInfo: &waE2E.ContextInfo{
					StanzaID:    proto.String("MSG_NATIVE_MENTION"),
					Participant: proto.String(alicePN),
					QuotedMessage: &waE2E.Message{
						ExtendedTextMessage: &waE2E.ExtendedTextMessage{
							Text: proto.String("quoted @bot"),
							ContextInfo: &waE2E.ContextInfo{
								MentionedJID: []string{"15550001111@s.whatsapp.net"},
							},
						},
					},
				},
			},
		},
	})

	// 3d. Forwarded message with historical MentionedJID MUST be suppressed (is_forwarded=true, mentioned_jids=[]).
	waClient.HandleEvent(&events.Message{
		Info: types.MessageInfo{
			MessageSource: types.MessageSource{
				Chat:    mustParseJID(t, groupJID),
				Sender:  mustParseJID(t, alicePN),
				IsGroup: true,
			},
			ID:        "MSG_FORWARDED_MENTION",
			PushName:  "Alice",
			Timestamp: baseTS.Add(4 * time.Second),
		},
		Message: &waE2E.Message{
			ExtendedTextMessage: &waE2E.ExtendedTextMessage{
				Text: proto.String("forwarded @bot"),
				ContextInfo: &waE2E.ContextInfo{
					IsForwarded:     proto.Bool(true),
					ForwardingScore: proto.Uint32(1),
					MentionedJID:    []string{"15550001111@s.whatsapp.net"},
				},
			},
		},
	})

	// 3e. Image, video, and DocumentWithCaptionMessage captions.
	waClient.HandleEvent(&events.Message{
		Info: types.MessageInfo{
			MessageSource: types.MessageSource{
				Chat:    mustParseJID(t, groupJID),
				Sender:  mustParseJID(t, alicePN),
				IsGroup: true,
			},
			ID:        "MSG_IMG_CAPTION",
			PushName:  "Alice",
			Timestamp: baseTS.Add(5 * time.Second),
		},
		Message: &waE2E.Message{
			ImageMessage: &waE2E.ImageMessage{
				Caption:  proto.String("sunset photo caption"),
				Mimetype: proto.String("image/jpeg"),
				ContextInfo: &waE2E.ContextInfo{
					MentionedJID: []string{"15550001111@s.whatsapp.net"},
				},
			},
		},
	})
	waClient.HandleEvent(&events.Message{
		Info: types.MessageInfo{
			MessageSource: types.MessageSource{
				Chat:    mustParseJID(t, groupJID),
				Sender:  mustParseJID(t, alicePN),
				IsGroup: true,
			},
			ID:        "MSG_DOC_CAPTION",
			PushName:  "Alice",
			Timestamp: baseTS.Add(6 * time.Second),
		},
		Message: &waE2E.Message{
			DocumentWithCaptionMessage: &waE2E.FutureProofMessage{
				Message: &waE2E.Message{
					DocumentMessage: &waE2E.DocumentMessage{
						Caption:  proto.String("attached spec document"),
						FileName: proto.String("spec.pdf"),
					},
				},
			},
		},
	})

	// 3f. DM message stored under LID with verified PN alt JID.
	waClient.HandleEvent(&events.Message{
		Info: types.MessageInfo{
			MessageSource: types.MessageSource{
				Chat:      mustParseJID(t, aliceLID),
				Sender:    mustParseJID(t, aliceLID),
				SenderAlt: mustParseJID(t, alicePN),
				IsGroup:   false,
			},
			ID:        "MSG_DM_LID",
			PushName:  "Alice",
			Timestamp: baseTS.Add(7 * time.Second),
		},
		Message: &waE2E.Message{Conversation: proto.String("direct message over LID")},
	})

	// Verify v2 exact lookup for native mention message.
	rec = doJSONReq(primary, http.MethodGet, "/api/messages/MSG_NATIVE_MENTION?chat_jid="+url.QueryEscape(groupJID)+"&schema=v2", nil, nil)
	if rec.Code != http.StatusOK {
		t.Fatalf("GET v2 native mention = %d: %s", rec.Code, rec.Body.String())
	}
	var envV2 MessageResponseV2Envelope
	if err := json.Unmarshal(rec.Body.Bytes(), &envV2); err != nil {
		t.Fatal(err)
	}
	m := envV2.Message
	if m.SchemaVersion != 2 || m.AccountJID != "15550001111@s.whatsapp.net" ||
		m.Sender != alicePN || m.SenderAltJID != aliceLID ||
		m.QuotedMessageID != "LEGACY_1" || m.QuotedParticipant != aliceLID ||
		!m.MentionsKnown || m.IsForwarded || m.OriginKind != store.OriginExternal ||
		m.CaptureSource != store.CaptureSourceLive || m.Revision != 1 {
		t.Fatalf("unexpected v2 native mention message: %+v", m)
	}
	wantMentions := []string{"15550001111@s.whatsapp.net", unknownPN}
	if m.MentionedJIDs == nil || !reflect.DeepEqual(*m.MentionedJIDs, wantMentions) {
		t.Fatalf("mentioned_jids = %#v, want %#v", m.MentionedJIDs, wantMentions)
	}
	// Verified alias present for self PN; unknownPN MUST NOT have a guessed alias!
	if m.MentionAliases["15550001111@s.whatsapp.net"] != "900011112222@lid" {
		t.Fatalf("missing verified mention alias: %#v", m.MentionAliases)
	}
	if _, leaked := m.MentionAliases[unknownPN]; leaked {
		t.Fatalf("unknown JID unexpectedly got mention alias: %#v", m.MentionAliases)
	}

	// Verify legacy row serializes `mentions_known: false` and `mentioned_jids: null`,
	// whereas inspected-empty row serializes `mentions_known: true` and `mentioned_jids: []`.
	recLegacy := doJSONReq(primary, http.MethodGet, "/api/messages/LEGACY_1?chat_jid="+url.QueryEscape(groupJID), nil, map[string]string{"X-Bridge-Schema": "v2"})
	if !strings.Contains(recLegacy.Body.String(), `"mentions_known":false`) || !strings.Contains(recLegacy.Body.String(), `"mentioned_jids":null`) {
		t.Fatalf("legacy row did not serialize null unknown mentions: %s", recLegacy.Body.String())
	}
	for _, emptyID := range []string{"MSG_TEXT_AT_ONLY", "MSG_QUOTED_INNER_MENTION", "MSG_FORWARDED_MENTION"} {
		recEmpty := doJSONReq(primary, http.MethodGet, "/api/messages/"+emptyID+"?chat_jid="+url.QueryEscape(groupJID)+"&schema=v2", nil, nil)
		body := recEmpty.Body.String()
		if !strings.Contains(body, `"mentions_known":true`) || !strings.Contains(body, `"mentioned_jids":[]`) {
			t.Fatalf("%s did not serialize known empty mentions []: %s", emptyID, body)
		}
		if emptyID == "MSG_FORWARDED_MENTION" && !strings.Contains(body, `"is_forwarded":true`) {
			t.Fatalf("forwarded message missing is_forwarded=true: %s", body)
		}
	}

	// Verify captions persisted on image and wrapped document messages.
	for id, wantContent := range map[string]string{
		"MSG_IMG_CAPTION": "sunset photo caption",
		"MSG_DOC_CAPTION": "attached spec document",
	} {
		rCap := doJSONReq(primary, http.MethodGet, "/api/messages/"+id+"?chat_jid="+url.QueryEscape(groupJID)+"&schema=v2", nil, nil)
		var env MessageResponseV2Envelope
		if err := json.Unmarshal(rCap.Body.Bytes(), &env); err != nil {
			t.Fatal(err)
		}
		if env.Message.Content != wantContent {
			t.Fatalf("%s content = %q, want %q", id, env.Message.Content, wantContent)
		}
	}

	// Verify DM lookup via verified PN alias retrieves message stored under LID.
	rDM := doJSONReq(primary, http.MethodGet, "/api/messages/MSG_DM_LID?chat_jid="+url.QueryEscape(alicePN)+"&schema=v2", nil, nil)
	if rDM.Code != http.StatusOK {
		t.Fatalf("DM PN alias lookup = %d: %s", rDM.Code, rDM.Body.String())
	}

	// Verify v1 compatibility: ZERO new keys added to v1 MessageResponseEnvelope.
	rV1 := doJSONReq(primary, http.MethodGet, "/api/messages/MSG_NATIVE_MENTION?chat_jid="+url.QueryEscape(groupJID), nil, nil)
	if rV1.Code != http.StatusOK {
		t.Fatalf("GET v1 message = %d", rV1.Code)
	}
	var rawEnv map[string]json.RawMessage
	if err := json.Unmarshal(rV1.Body.Bytes(), &rawEnv); err != nil {
		t.Fatal(err)
	}
	if len(rawEnv) != 1 || rawEnv["message"] == nil {
		t.Fatalf("v1 envelope gained unexpected keys: %v", rawEnv)
	}
	var rawMsg map[string]any
	if err := json.Unmarshal(rawEnv["message"], &rawMsg); err != nil {
		t.Fatal(err)
	}
	for _, forbiddenV2Key := range []string{"schema_version", "mentions_known", "mentioned_jids", "origin_kind", "revision", "is_revoked"} {
		if _, exists := rawMsg[forbiddenV2Key]; exists {
			t.Fatalf("v1 MessageResponse leaked v2 key %q", forbiddenV2Key)
		}
	}

	// Invalid schema version returns 400 INVALID_REQUEST.
	rBadSchema := doJSONReq(primary, http.MethodGet, "/api/messages?schema=v99", nil, nil)
	if rBadSchema.Code != http.StatusBadRequest {
		t.Fatalf("invalid schema status = %d, want 400", rBadSchema.Code)
	}
}

// ---- Phase 2: Event Feed, Pagination, Concurrency, Restart & Recovery ---

func TestPhase2EventFeedPaginationConcurrencyAndRecoveryPostgres(t *testing.T) {
	st, db, tr, waClient, _, primary, _, _ := openIsolatedTestEnv(t)

	chat1 := "120363000000000010@g.us"
	chat2 := "120363000000000020@g.us"
	alicePN := "15550002222@s.whatsapp.net"
	aliceLID := "900022223333@lid"
	sameTS := time.Date(2026, 4, 2, 12, 0, 0, 0, time.UTC)

	// Missing cursor MUST fail with 400 INVALID_CURSOR (never silently bootstrap).
	rec := doJSONReq(primary, http.MethodGet, "/api/events", nil, nil)
	if rec.Code != http.StatusBadRequest || !strings.Contains(rec.Body.String(), `"INVALID_CURSOR"`) {
		t.Fatalf("missing cursor = %d %s, want 400 INVALID_CURSOR", rec.Code, rec.Body.String())
	}

	// Bootstrap head before ingesting events.
	headRec := doJSONReq(primary, http.MethodGet, "/api/events/head", nil, nil)
	if headRec.Code != http.StatusOK {
		t.Fatalf("events/head = %d %s", headRec.Code, headRec.Body.String())
	}
	var headResp EventsResponse
	if err := json.Unmarshal(headRec.Body.Bytes(), &headResp); err != nil {
		t.Fatal(err)
	}
	if headResp.HeadSeq != 0 || headResp.HasMore || len(headResp.Events) != 0 {
		t.Fatalf("unexpected initial head: %+v", headResp)
	}

	// Empty page when caught up.
	emptyRec := doJSONReq(primary, http.MethodGet, "/api/events?cursor="+url.QueryEscape(headResp.Cursor), nil, nil)
	if emptyRec.Code != http.StatusOK {
		t.Fatalf("empty poll = %d", emptyRec.Code)
	}
	var emptyResp EventsResponse
	_ = json.Unmarshal(emptyRec.Body.Bytes(), &emptyResp)
	if len(emptyResp.Events) != 0 || emptyResp.HasMore {
		t.Fatalf("expected empty page, got %+v", emptyResp)
	}

	// 1. Same-timestamp messages across small page limits (limit=2) + late capture with OLDER timestamp.
	for i := 1; i <= 4; i++ {
		waClient.HandleEvent(&events.Message{
			Info: types.MessageInfo{
				MessageSource: types.MessageSource{Chat: mustParseJID(t, chat1), Sender: mustParseJID(t, alicePN), IsGroup: true},
				ID:            fmt.Sprintf("SAME_TS_%d", i),
				Timestamp:     sameTS,
			},
			Message: &waE2E.Message{Conversation: proto.String(fmt.Sprintf("msg %d", i))},
		})
	}
	// Late-arriving message with an OLDER timestamp (1 hour earlier!).
	waClient.HandleEvent(&events.Message{
		Info: types.MessageInfo{
			MessageSource: types.MessageSource{Chat: mustParseJID(t, chat1), Sender: mustParseJID(t, alicePN), IsGroup: true},
			ID:            "LATE_OLDER_TS",
			Timestamp:     sameTS.Add(-1 * time.Hour),
		},
		Message: &waE2E.Message{Conversation: proto.String("arrived late with old ts")},
	})

	// Duplicate live re-delivery + duplicate HistorySync for SAME_TS_1 -> zero duplicate events!
	waClient.HandleEvent(&events.Message{
		Info: types.MessageInfo{
			MessageSource: types.MessageSource{Chat: mustParseJID(t, chat1), Sender: mustParseJID(t, alicePN), IsGroup: true},
			ID:            "SAME_TS_1",
			Timestamp:     sameTS,
		},
		Message: &waE2E.Message{Conversation: proto.String("msg 1")},
	})
	waClient.HandleEvent(&events.HistorySync{
		Data: &waHistorySync.HistorySync{
			Conversations: []*waHistorySync.Conversation{
				{
					ID: proto.String(chat1),
					Messages: []*waHistorySync.HistorySyncMsg{
						{
							Message: &waWeb.WebMessageInfo{
								Key:              &waCommon.MessageKey{ID: proto.String("SAME_TS_1"), RemoteJID: proto.String(chat1), FromMe: proto.Bool(false), Participant: proto.String(alicePN)},
								MessageTimestamp: proto.Uint64(uint64(sameTS.Unix())),
								Message:          &waE2E.Message{Conversation: proto.String("msg 1")},
							},
						},
						{
							Message: &waWeb.WebMessageInfo{
								Key:              &waCommon.MessageKey{ID: proto.String("HIST_ONLY_1"), RemoteJID: proto.String(chat1), FromMe: proto.Bool(false), Participant: proto.String(alicePN)},
								MessageTimestamp: proto.Uint64(uint64(sameTS.Add(-2 * time.Hour).Unix())),
								Message:          &waE2E.Message{Conversation: proto.String("historical message")},
							},
						},
					},
				},
			},
		},
	})

	// Poll with limit=2 and include_history=false: should get 5 live events (SAME_TS_1..4 + LATE_OLDER_TS), NO HIST_ONLY_1, NO duplicates!
	cursor := headResp.Cursor
	var seenIDs []string
	var lastSeq int64
	pages := 0
	for {
		pages++
		r := doJSONReq(primary, http.MethodGet, "/api/events?limit=2&cursor="+url.QueryEscape(cursor), nil, nil)
		if r.Code != http.StatusOK {
			t.Fatalf("page %d status = %d: %s", pages, r.Code, r.Body.String())
		}
		var page EventsResponse
		if err := json.Unmarshal(r.Body.Bytes(), &page); err != nil {
			t.Fatal(err)
		}
		for _, ev := range page.Events {
			if ev.EventSeq <= lastSeq {
				t.Fatalf("event_seq not strictly increasing: %d <= %d", ev.EventSeq, lastSeq)
			}
			lastSeq = ev.EventSeq
			if ev.EventKind != store.EventKindMessageLive {
				t.Fatalf("unexpected event_kind with include_history=false: %s", ev.EventKind)
			}
			seenIDs = append(seenIDs, ev.MessageID)
		}
		cursor = page.Cursor
		if !page.HasMore {
			break
		}
	}
	wantIDs := []string{"SAME_TS_1", "SAME_TS_2", "SAME_TS_3", "SAME_TS_4", "LATE_OLDER_TS"}
	if !reflect.DeepEqual(seenIDs, wantIDs) {
		t.Fatalf("live paginated IDs = %v, want %v", seenIDs, wantIDs)
	}
	if pages < 3 {
		t.Fatalf("expected >=3 pages with limit=2 across 5 events, got %d", pages)
	}

	// Verify include_history=true sees HIST_ONLY_1 with event_kind=message.history_sync!
	hCur, err := signEventCursor(eventCursorPayload{
		V: 1, Seq: 0, Account: tr.SelfIdentity().AccountJID,
		AuthScopeHash: computeAuthScopeHash(trustedLegacyPrincipal), IncludeHistory: true,
	}, mustGetSecret(t, st))
	if err != nil {
		t.Fatal(err)
	}
	rHist := doJSONReq(primary, http.MethodGet, "/api/events?include_history=true&limit=50&cursor="+url.QueryEscape(hCur), nil, nil)
	if rHist.Code != http.StatusOK {
		t.Fatalf("history poll = %d: %s", rHist.Code, rHist.Body.String())
	}
	var histPage EventsResponse
	_ = json.Unmarshal(rHist.Body.Bytes(), &histPage)
	foundHist := false
	for _, ev := range histPage.Events {
		if ev.MessageID == "HIST_ONLY_1" && ev.EventKind == store.EventKindMessageHistorySync {
			foundHist = true
		}
	}
	if !foundHist {
		t.Fatalf("HIST_ONLY_1 not found with include_history=true: %+v", histPage.Events)
	}

	// A history-first message must still reach a default poller when it arrives live.
	assertCaptureSource := func(want string) {
		t.Helper()
		msg, err := st.GetMessageByID("HIST_ONLY_1", chat1)
		if err != nil {
			t.Fatal(err)
		}
		if msg.CaptureSource != want {
			t.Fatalf("HIST_ONLY_1 capture_source = %q, want %q", msg.CaptureSource, want)
		}
	}
	assertCaptureSource(store.CaptureSourceHistorySync)
	waClient.HandleEvent(&events.Message{
		Info: types.MessageInfo{
			MessageSource: types.MessageSource{Chat: mustParseJID(t, chat1), Sender: mustParseJID(t, alicePN), IsGroup: true},
			ID:            "HIST_ONLY_1",
			Timestamp:     sameTS.Add(-2 * time.Hour),
		},
		Message: &waE2E.Message{Conversation: proto.String("historical message")},
	})
	assertCaptureSource(store.CaptureSourceLive)
	rLive := doJSONReq(primary, http.MethodGet, "/api/events?cursor="+url.QueryEscape(cursor), nil, nil)
	livePage := requireJSONStatus[EventsResponse](t, rLive, http.StatusOK)
	if livePage.IncludeHistory || len(livePage.Events) != 1 || livePage.Events[0].MessageID != "HIST_ONLY_1" || livePage.Events[0].EventKind != store.EventKindMessageLive {
		t.Fatal("default poll after history promotion must return one message.live for HIST_ONLY_1")
	}
	cursor = livePage.Cursor

	// 2. Cursor scope mismatch checks (chat_jids changed, include_history changed).
	rMismatch1 := doJSONReq(primary, http.MethodGet, "/api/events?include_history=true&cursor="+url.QueryEscape(cursor), nil, nil)
	if rMismatch1.Code != http.StatusConflict || !strings.Contains(rMismatch1.Body.String(), `"CURSOR_SCOPE_MISMATCH"`) {
		t.Fatalf("include_history mismatch = %d %s, want 409 CURSOR_SCOPE_MISMATCH", rMismatch1.Code, rMismatch1.Body.String())
	}
	rMismatch2 := doJSONReq(primary, http.MethodGet, "/api/events?chat_jids="+url.QueryEscape(chat1)+"&cursor="+url.QueryEscape(cursor), nil, nil)
	if rMismatch2.Code != http.StatusConflict || !strings.Contains(rMismatch2.Body.String(), `"CURSOR_SCOPE_MISMATCH"`) {
		t.Fatalf("chat_jids mismatch = %d %s, want 409 CURSOR_SCOPE_MISMATCH", rMismatch2.Code, rMismatch2.Body.String())
	}

	// 3. Deferred transcription trigger emits enrichment.transcription without blocking intervening events!
	waClient.HandleEvent(&events.Message{
		Info: types.MessageInfo{
			MessageSource: types.MessageSource{Chat: mustParseJID(t, chat2), Sender: mustParseJID(t, alicePN), IsGroup: true},
			ID:            "VOICE_NOTE_1",
			Timestamp:     sameTS.Add(10 * time.Second),
		},
		Message: &waE2E.Message{
			AudioMessage: &waE2E.AudioMessage{
				Mimetype: proto.String("audio/ogg; codecs=opus"),
			},
		},
	})
	waClient.HandleEvent(&events.Message{
		Info: types.MessageInfo{
			MessageSource: types.MessageSource{Chat: mustParseJID(t, chat2), Sender: mustParseJID(t, alicePN), IsGroup: true},
			ID:            "AFTER_VOICE_1",
			Timestamp:     sameTS.Add(11 * time.Second),
		},
		Message: &waE2E.Message{Conversation: proto.String("message while audio transcribes")},
	})
	// Simulate external transcriber writing transcription after later message arrived.
	if _, err := db.Exec(`
		UPDATE messages_media
		   SET transcription = 'hello from voice note',
		       transcription_lang = 'en',
		       transcribed_at = clock_timestamp()
		 WHERE message_id = 'VOICE_NOTE_1' AND chat_jid = $1
	`, chat2); err != nil {
		t.Fatalf("update transcription: %v", err)
	}

	rTrans := doJSONReq(primary, http.MethodGet, "/api/events?limit=50&cursor="+url.QueryEscape(cursor), nil, nil)
	if rTrans.Code != http.StatusOK {
		t.Fatalf("transcription poll = %d: %s", rTrans.Code, rTrans.Body.String())
	}
	var transPage EventsResponse
	_ = json.Unmarshal(rTrans.Body.Bytes(), &transPage)
	if len(transPage.Events) != 3 ||
		transPage.Events[0].MessageID != "VOICE_NOTE_1" || transPage.Events[0].EventKind != store.EventKindMessageLive ||
		transPage.Events[1].MessageID != "AFTER_VOICE_1" || transPage.Events[1].EventKind != store.EventKindMessageLive ||
		transPage.Events[2].MessageID != "VOICE_NOTE_1" || transPage.Events[2].EventKind != store.EventKindEnrichmentTranscription {
		t.Fatalf("unexpected deferred transcription event ordering: %+v", transPage.Events)
	}
	cursor = transPage.Cursor

	t.Run("revoked_audio_late_transcription", func(t *testing.T) {
		// Model a pre-guard revocation with stale data so read masking is tested independently of the trigger.
		if _, err := db.Exec(`
			UPDATE messages SET is_revoked = TRUE, revoked_at = clock_timestamp(), content = 'stale audio text'
			 WHERE id = 'VOICE_NOTE_1' AND chat_jid = $1
		`, chat2); err != nil {
			t.Fatal(err)
		}
		assertMasked := func() {
			t.Helper()
			for _, schema := range []string{"v1", "v2"} {
				r := doJSONReq(primary, http.MethodGet, "/api/messages/VOICE_NOTE_1?chat_jid="+url.QueryEscape(chat2)+"&schema="+schema, nil, nil)
				msg := requireJSONStatus[MessageResponseV2Envelope](t, r, http.StatusOK).Message
				if msg.ID != "VOICE_NOTE_1" || (schema == "v2" && !msg.IsRevoked) {
					t.Fatalf("%s lookup did not return the revoked audio message", schema)
				}
				if msg.Content != "" || msg.Transcription != "" || msg.TranscribedAt != nil {
					t.Fatalf("%s failed to redact revoked audio", schema)
				}
			}
		}
		assertMasked()
		var textNull, timeNull bool
		if err := db.QueryRow(`
			UPDATE messages_media SET transcription = 'leaked after revoke', transcribed_at = clock_timestamp()
			 WHERE message_id = 'VOICE_NOTE_1' AND chat_jid = $1
			 RETURNING transcription IS NULL, transcribed_at IS NULL
		`, chat2).Scan(&textNull, &timeNull); err != nil {
			t.Fatal(err)
		}
		if !textNull || !timeNull {
			t.Fatal("late transcriber repopulated revoked audio metadata")
		}
		assertMasked()
	})

	// 4. Deterministic chat-scoped pagination across verified DM PN/LID alias.
	dmHeadRec := doJSONReq(primary, http.MethodGet, "/api/events/head?chat_jids="+url.QueryEscape(alicePN), nil, nil)
	var dmHead EventsResponse
	_ = json.Unmarshal(dmHeadRec.Body.Bytes(), &dmHead)
	waClient.HandleEvent(&events.Message{
		Info: types.MessageInfo{
			MessageSource: types.MessageSource{Chat: mustParseJID(t, aliceLID), Sender: mustParseJID(t, aliceLID), SenderAlt: mustParseJID(t, alicePN)},
			ID:            "DM_ALIAS_EVENT",
			Timestamp:     sameTS.Add(20 * time.Second),
		},
		Message: &waE2E.Message{Conversation: proto.String("dm over lid matched by pn filter")},
	})
	dmPollRec := doJSONReq(primary, http.MethodGet, "/api/events?chat_jids="+url.QueryEscape(alicePN)+"&cursor="+url.QueryEscape(dmHead.Cursor), nil, nil)
	var dmPoll EventsResponse
	_ = json.Unmarshal(dmPollRec.Body.Bytes(), &dmPoll)
	if len(dmPoll.Events) != 1 || dmPoll.Events[0].MessageID != "DM_ALIAS_EVENT" {
		t.Fatalf("chat-scoped DM alias poll = %+v", dmPoll.Events)
	}

	// 5. Concurrent writers + bootstrap + simulated durable client crash/recovery.
	var wg sync.WaitGroup
	const writers = 8
	const perWriter = 5
	bootCurCh := make(chan string, 1)
	go func() {
		r := doJSONReq(primary, http.MethodGet, "/api/events/head?chat_jids="+url.QueryEscape(chat2), nil, nil)
		var resp EventsResponse
		_ = json.Unmarshal(r.Body.Bytes(), &resp)
		bootCurCh <- resp.Cursor
	}()
	for w := range writers {
		wg.Add(1)
		go func(w int) {
			defer wg.Done()
			for j := range perWriter {
				waClient.HandleEvent(&events.Message{
					Info: types.MessageInfo{
						MessageSource: types.MessageSource{Chat: mustParseJID(t, chat2), Sender: mustParseJID(t, alicePN), IsGroup: true},
						ID:            fmt.Sprintf("CONC_W%d_M%d", w, j),
						Timestamp:     sameTS.Add(time.Duration(30+j) * time.Second),
					},
					Message: &waE2E.Message{Conversation: proto.String("concurrent event")},
				})
			}
		}(w)
	}
	wg.Wait()
	_ = <-bootCurCh

	// Drain all events after `cursor` simulating a durable client that persists
	// (events, next_cursor) BEFORE processing, crashes mid-page, and recovers!
	type clientCheckpoint struct {
		Cursor      string
		Pending     []BridgeEventItem
		ProcessedID map[string]bool
	}
	cp := clientCheckpoint{Cursor: cursor, ProcessedID: make(map[string]bool)}
	for {
		r := doJSONReq(primary, http.MethodGet, "/api/events?limit=7&cursor="+url.QueryEscape(cp.Cursor), nil, nil)
		if r.Code != http.StatusOK {
			t.Fatalf("concurrent drain status = %d: %s", r.Code, r.Body.String())
		}
		var page EventsResponse
		_ = json.Unmarshal(r.Body.Bytes(), &page)
		// Checkpoint page + next cursor locally BEFORE processing.
		cp.Pending = append(cp.Pending, page.Events...)
		cp.Cursor = page.Cursor
		// Simulate crash after processing half the pending items, then restart from checkpoint!
		half := len(cp.Pending) / 2
		for i := 0; i < half; i++ {
			cp.ProcessedID[cp.Pending[i].MessageID] = true
		}
		// Recovered worker processes remaining pending items from local checkpoint.
		for i := half; i < len(cp.Pending); i++ {
			cp.ProcessedID[cp.Pending[i].MessageID] = true
		}
		cp.Pending = nil
		if !page.HasMore {
			break
		}
	}
	// Every concurrent message (8*5 = 40) + DM_ALIAS_EVENT must be present with zero gaps.
	for w := range writers {
		for j := range perWriter {
			id := fmt.Sprintf("CONC_W%d_M%d", w, j)
			if !cp.ProcessedID[id] {
				t.Fatalf("missing concurrent event %s after commit-ordered drain", id)
			}
		}
	}

	// 6. Restart & replay: brand-new Store + Handler loads persisted cursor_secret from PostgreSQL.
	databaseURL := os.Getenv("TEST_DATABASE_URL")
	st2, err := store.NewStore(databaseURL, testAPILogger())
	if err != nil {
		t.Fatalf("reopen store: %v", err)
	}
	defer st2.Close()
	waClient2 := client.NewClientWithTransport(tr, st2, t.TempDir(), testAPILogger())
	h2 := NewHandler(waClient2, st2, nil, nil, 3, testAPILogger())
	primary2 := NewRouter(h2, testAPILogger(), true)

	waClient2.HandleEvent(&events.Message{
		Info: types.MessageInfo{
			MessageSource: types.MessageSource{Chat: mustParseJID(t, chat1), Sender: mustParseJID(t, alicePN), IsGroup: true},
			ID:            "AFTER_RESTART_1",
			Timestamp:     sameTS.Add(5 * time.Minute),
		},
		Message: &waE2E.Message{Conversation: proto.String("post restart")},
	})
	rRestart := doJSONReq(primary2, http.MethodGet, "/api/events?cursor="+url.QueryEscape(cp.Cursor), nil, nil)
	if rRestart.Code != http.StatusOK {
		t.Fatalf("cursor after restart failed: %d %s", rRestart.Code, rRestart.Body.String())
	}
	var restartPage EventsResponse
	_ = json.Unmarshal(rRestart.Body.Bytes(), &restartPage)
	if len(restartPage.Events) != 1 || restartPage.Events[0].MessageID != "AFTER_RESTART_1" {
		t.Fatalf("unexpected events after restart: %+v", restartPage.Events)
	}

	// 7. Store.PollEvents fail-closed on explicit empty non-nil ChatFilter.
	fcRes, err := st2.PollEvents(context.Background(), store.EventPollParams{
		AfterSeq:   0,
		Limit:      50,
		ChatFilter: []string{},
	})
	if err != nil || len(fcRes.Events) != 0 || fcRes.HasMore {
		t.Fatalf("PollEvents explicit empty ChatFilter did not fail closed: res=%+v err=%v", fcRes, err)
	}

	// 8. PruneEventsBefore -> old cursor deterministically gets 410 CURSOR_EXPIRED with bounds.
	pruned, err := st2.PruneEventsBefore(context.Background(), time.Now().UTC().Add(1*time.Minute))
	if err != nil || pruned == 0 {
		t.Fatalf("PruneEventsBefore = (%d, %v), want >0", pruned, err)
	}
	rExpired := doJSONReq(primary2, http.MethodGet, "/api/events?cursor="+url.QueryEscape(headResp.Cursor), nil, nil)
	if rExpired.Code != http.StatusGone {
		t.Fatalf("expired cursor status = %d, want 410: %s", rExpired.Code, rExpired.Body.String())
	}
	var expResp CursorExpiredResponse
	if err := json.Unmarshal(rExpired.Body.Bytes(), &expResp); err != nil {
		t.Fatal(err)
	}
	if expResp.Code != "CURSOR_EXPIRED" || expResp.MinAvailableSeq <= 1 || expResp.HeadSeq < 1 {
		t.Fatalf("unexpected 410 CURSOR_EXPIRED payload: %+v", expResp)
	}
}

func mustGetSecret(t *testing.T, st *store.Store) []byte {
	t.Helper()
	sec, err := st.EnsureCursorSecret(context.Background(), "")
	if err != nil {
		t.Fatal(err)
	}
	return sec
}

// ---- Phase 3: Idempotent Send, Strict Quote & Reconciliation ------------

func TestPhase3IdempotentSendStrictQuoteAndReconciliationPostgres(t *testing.T) {
	st, _, tr, waClient, _, primary, _, _ := openIsolatedTestEnv(t)

	chatJID := "120363000000000030@g.us"
	alicePN := "15550002222@s.whatsapp.net"
	aliceLID := "900022223333@lid"
	baseTS := time.Date(2026, 4, 3, 9, 0, 0, 0, time.UTC)

	// Ingest anchor message and a revoked message in chatJID.
	waClient.HandleEvent(&events.Message{
		Info: types.MessageInfo{
			MessageSource: types.MessageSource{Chat: mustParseJID(t, chatJID), Sender: mustParseJID(t, alicePN), SenderAlt: mustParseJID(t, aliceLID), IsGroup: true},
			ID:            "ANCHOR_1",
			PushName:      "Alice",
			Timestamp:     baseTS,
		},
		Message: &waE2E.Message{Conversation: proto.String("please respond to this")},
	})
	waClient.HandleEvent(&events.Message{
		Info: types.MessageInfo{
			MessageSource: types.MessageSource{Chat: mustParseJID(t, chatJID), Sender: mustParseJID(t, alicePN), IsGroup: true},
			ID:            "ANCHOR_REVOKED",
			PushName:      "Alice",
			Timestamp:     baseTS.Add(time.Second),
		},
		Message: &waE2E.Message{Conversation: proto.String("soon revoked")},
	})
	waClient.HandleEvent(&events.Message{
		Info: types.MessageInfo{
			MessageSource: types.MessageSource{Chat: mustParseJID(t, chatJID), Sender: mustParseJID(t, alicePN), IsGroup: true},
			ID:            "REV_STZ",
			Timestamp:     baseTS.Add(2 * time.Second),
			Edit:          types.EditAttributeSenderRevoke,
		},
		Message: &waE2E.Message{
			ProtocolMessage: &waE2E.ProtocolMessage{
				Type: waE2E.ProtocolMessage_REVOKE.Enum(),
				Key:  &waCommon.MessageKey{ID: proto.String("ANCHOR_REVOKED"), RemoteJID: proto.String(chatJID)},
			},
		},
	})

	// 1. Strict quote validations.
	strictCases := []struct {
		name     string
		req      SendRequest
		wantHTTP int
		wantCode string
	}{
		{
			name:     "missing quotedMessageId",
			req:      SendRequest{To: chatJID, Text: "hi", StrictQuote: true},
			wantHTTP: http.StatusBadRequest, wantCode: "INVALID_REQUEST",
		},
		{
			name:     "unknown anchor",
			req:      SendRequest{To: chatJID, Text: "hi", StrictQuote: true, QuotedMessageID: "DOES_NOT_EXIST"},
			wantHTTP: http.StatusNotFound, wantCode: "QUOTE_NOT_FOUND",
		},
		{
			name:     "revoked anchor",
			req:      SendRequest{To: chatJID, Text: "hi", StrictQuote: true, QuotedMessageID: "ANCHOR_REVOKED"},
			wantHTTP: http.StatusConflict, wantCode: "QUOTE_REVOKED",
		},
		{
			name:     "revision mismatch",
			req:      SendRequest{To: chatJID, Text: "hi", StrictQuote: true, QuotedMessageID: "ANCHOR_1", ExpectedQuotedRevision: 99},
			wantHTTP: http.StatusConflict, wantCode: "QUOTE_REVISION_MISMATCH",
		},
		{
			name:     "participant mismatch",
			req:      SendRequest{To: chatJID, Text: "hi", StrictQuote: true, QuotedMessageID: "ANCHOR_1", QuotedParticipant: "15559998888@s.whatsapp.net"},
			wantHTTP: http.StatusConflict, wantCode: "QUOTE_PARTICIPANT_MISMATCH",
		},
	}
	for _, tc := range strictCases {
		t.Run("strict_quote_"+tc.name, func(t *testing.T) {
			r := doJSONReq(primary, http.MethodPost, "/api/send?schema=v2", tc.req, nil)
			if r.Code != tc.wantHTTP || !strings.Contains(r.Body.String(), `"`+tc.wantCode+`"`) {
				t.Fatalf("got %d %s, want %d %s", r.Code, r.Body.String(), tc.wantHTTP, tc.wantCode)
			}
		})
	}
	if tr.sentCount() != 0 {
		t.Fatalf("rejected strict quote calls unexpectedly called transport (%d)", tr.sentCount())
	}

	// 2. Intent persisted BEFORE transport dispatch + derived quotedParticipant +
	//    concurrent + repeated identical key -> single transport send!
	var observedPendingBeforeAck atomic.Bool
	tr.setSendHook(func(_ context.Context, _ types.JID, _ *waE2E.Message, extra whatsmeow.SendRequestExtra) (whatsmeow.SendResponse, error) {
		// Verify intent is already in DB as 'pending' with NO confirmed message_id leaked by status API!
		sRec := doJSONReq(primary, http.MethodGet, "/api/send/status/idem-key-1", nil, nil)
		if sRec.Code == http.StatusOK {
			var stResp SendStatusResponse
			_ = json.Unmarshal(sRec.Body.Bytes(), &stResp)
			if stResp.Status == store.SendStatusPending && stResp.MessageID == "" {
				observedPendingBeforeAck.Store(true)
			}
		}
		time.Sleep(40 * time.Millisecond)
		return whatsmeow.SendResponse{ID: extra.ID, Timestamp: baseTS.Add(10 * time.Second)}, nil
	})

	reqBody := SendRequest{
		To:                     chatJID,
		Text:                   "replying idempotently",
		QuotedMessageID:        "ANCHOR_1",
		StrictQuote:            true,
		ExpectedQuotedRevision: 1,
		IdempotencyKey:         "idem-key-1",
	}

	const parallel = 6
	var wg sync.WaitGroup
	results := make([]SendResponseV2, parallel)
	codes := make([]int, parallel)
	for i := range parallel {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			r := doJSONReq(primary, http.MethodPost, "/api/send?schema=v2", reqBody, nil)
			codes[idx] = r.Code
			_ = json.Unmarshal(r.Body.Bytes(), &results[idx])
		}(i)
	}
	wg.Wait()
	tr.setSendHook(nil)

	if !observedPendingBeforeAck.Load() {
		t.Fatal("outbound send intent was not persisted as pending before transport dispatch")
	}
	if tr.sentCount() != 1 {
		t.Fatalf("concurrent identical idempotency key sent %d times, want exactly 1", tr.sentCount())
	}
	// Verify derived quotedParticipant was sent on the wire!
	sentMsg := tr.lastSent().Message
	if sentMsg.GetExtendedTextMessage().GetContextInfo().GetParticipant() != alicePN {
		t.Fatalf("derived quotedParticipant on wire = %q, want %q", sentMsg.GetExtendedTextMessage().GetContextInfo().GetParticipant(), alicePN)
	}
	firstMsgID := results[0].MessageID
	if firstMsgID == "" {
		t.Fatalf("empty message_id on confirmed send: %+v", results[0])
	}
	replayedCount := 0
	for i := range parallel {
		if codes[i] != http.StatusOK || results[i].MessageID != firstMsgID || results[i].Status != store.SendStatusConfirmed {
			t.Fatalf("caller %d got code=%d resp=%+v", i, codes[i], results[i])
		}
		if results[i].Replayed {
			replayedCount++
		}
	}
	if replayedCount != parallel-1 {
		t.Fatalf("replayedCount = %d, want %d", replayedCount, parallel-1)
	}

	assertConflict := func() {
		t.Helper()
		conflictReq := reqBody
		conflictReq.Text = "DIFFERENT BODY"
		r := doJSONReq(primary, http.MethodPost, "/api/send?schema=v2", conflictReq, nil)
		if failure := requireJSONStatus[ErrorResponse](t, r, http.StatusConflict); failure.Code != "IDEMPOTENCY_CONFLICT" {
			t.Fatal("different payload for a confirmed key must return IDEMPOTENCY_CONFLICT")
		}
	}
	assertConflict()

	// Replay and conflict detection must precede revalidation of the now-revoked anchor.
	revoke, err := st.ApplyMessageRevoke(t.Context(), store.MessageRevokeParams{
		AccountJID: tr.accountJID, ChatJID: chatJID, TargetMessageID: reqBody.QuotedMessageID,
		RevokedAt: baseTS.Add(11 * time.Second), RevokedBy: store.RevokedBySender,
	})
	if err != nil || revoke.Status != store.RevokeApplied {
		t.Fatalf("revoke strict quote anchor: status=%s err=%v", revoke.Status, err)
	}
	rReplay := doJSONReq(primary, http.MethodPost, "/api/send?schema=v2", reqBody, nil)
	replay := requireJSONStatus[SendResponseV2](t, rReplay, http.StatusOK)
	if !replay.Replayed || replay.Status != store.SendStatusConfirmed || replay.MessageID != firstMsgID {
		t.Fatal("strict replay after revocation must return the original confirmed receipt with replayed=true")
	}
	assertConflict()
	if tr.sentCount() != 1 {
		t.Fatalf("replay or conflict triggered transport send (%d)", tr.sentCount())
	}

	// Verify persisted message has origin_kind='bridge_api', origin_caller='trusted-local'.
	rMsg := doJSONReq(primary, http.MethodGet, "/api/messages/"+firstMsgID+"?chat_jid="+url.QueryEscape(chatJID)+"&schema=v2", nil, nil)
	var envSent MessageResponseV2Envelope
	_ = json.Unmarshal(rMsg.Body.Bytes(), &envSent)
	if envSent.Message.OriginKind != store.OriginBridgeAPI || envSent.Message.OriginCaller != "trusted-local" || envSent.Message.OutboundIntentKey != "idem-key-1" {
		t.Fatalf("unexpected bridge outbound origin metadata: %+v", envSent.Message)
	}

	// 3. Manual self message -> origin_kind='manual_self' (never bridge_api);
	//    unattributed HistorySync self message -> origin_kind='unknown'.
	waClient.HandleEvent(&events.Message{
		Info: types.MessageInfo{
			MessageSource: types.MessageSource{Chat: mustParseJID(t, chatJID), Sender: mustParseJID(t, tr.phoneJID), IsFromMe: true, IsGroup: true},
			ID:            "MANUAL_SELF_1",
			Timestamp:     baseTS.Add(20 * time.Second),
		},
		Message: &waE2E.Message{Conversation: proto.String("typed on my phone")},
	})
	waClient.HandleEvent(&events.HistorySync{
		Data: &waHistorySync.HistorySync{
			Conversations: []*waHistorySync.Conversation{{
				ID: proto.String(chatJID),
				Messages: []*waHistorySync.HistorySyncMsg{{
					Message: &waWeb.WebMessageInfo{
						Key:              &waCommon.MessageKey{ID: proto.String("HIST_SELF_UNATTR"), RemoteJID: proto.String(chatJID), FromMe: proto.Bool(true)},
						MessageTimestamp: proto.Uint64(uint64(baseTS.Add(-5 * time.Minute).Unix())),
						Message:          &waE2E.Message{Conversation: proto.String("old self history")},
					},
				}},
			}},
		},
	})
	var envManual, envHistSelf MessageResponseV2Envelope
	_ = json.Unmarshal(doJSONReq(primary, http.MethodGet, "/api/messages/MANUAL_SELF_1?chat_jid="+url.QueryEscape(chatJID)+"&schema=v2", nil, nil).Body.Bytes(), &envManual)
	_ = json.Unmarshal(doJSONReq(primary, http.MethodGet, "/api/messages/HIST_SELF_UNATTR?chat_jid="+url.QueryEscape(chatJID)+"&schema=v2", nil, nil).Body.Bytes(), &envHistSelf)
	if envManual.Message.OriginKind != store.OriginManualSelf {
		t.Fatalf("manual self origin_kind = %q, want manual_self", envManual.Message.OriginKind)
	}
	if envHistSelf.Message.OriginKind != store.OriginUnknown {
		t.Fatalf("history self origin_kind = %q, want unknown", envHistSelf.Message.OriginKind)
	}

	// 4. Ambiguous timeout -> quarantined 'unknown' (retry_safe=false), NOT retried on replay,
	//    then reconciled via fake *events.Receipt -> get_send_status becomes 'confirmed' with real message_id!
	var timedOutReservedID string
	tr.setSendHook(func(_ context.Context, _ types.JID, _ *waE2E.Message, extra whatsmeow.SendRequestExtra) (whatsmeow.SendResponse, error) {
		timedOutReservedID = extra.ID
		return whatsmeow.SendResponse{}, context.DeadlineExceeded
	})
	timeoutReq := SendRequest{To: chatJID, Text: "timeout then receipt", IdempotencyKey: "idem-timeout-receipt"}
	rTO := doJSONReq(primary, http.MethodPost, "/api/send?schema=v2", timeoutReq, nil)
	if rTO.Code != http.StatusGatewayTimeout || !strings.Contains(rTO.Body.String(), `"SEND_TIMEOUT"`) || !strings.Contains(rTO.Body.String(), `"retry_safe":false`) {
		t.Fatalf("timeout response = %d %s", rTO.Code, rTO.Body.String())
	}
	tr.setSendHook(nil)
	sendsBeforeReplay := tr.sentCount()

	// Replay MUST NOT resend; returns 409 SEND_OUTCOME_UNKNOWN.
	rReplayUnknown := doJSONReq(primary, http.MethodPost, "/api/send?schema=v2", timeoutReq, nil)
	if rReplayUnknown.Code != http.StatusConflict || !strings.Contains(rReplayUnknown.Body.String(), `"SEND_OUTCOME_UNKNOWN"`) {
		t.Fatalf("replay unknown = %d %s, want 409 SEND_OUTCOME_UNKNOWN", rReplayUnknown.Code, rReplayUnknown.Body.String())
	}
	if tr.sentCount() != sendsBeforeReplay {
		t.Fatal("replay of unknown intent unexpectedly re-invoked transport!")
	}
	// Status shows unknown and omits message_id.
	var stUnknown SendStatusResponse
	_ = json.Unmarshal(doJSONReq(primary, http.MethodGet, "/api/send/status/idem-timeout-receipt", nil, nil).Body.Bytes(), &stUnknown)
	if stUnknown.Status != store.SendStatusUnknown || stUnknown.MessageID != "" || stUnknown.RetrySafe {
		t.Fatalf("unexpected unknown status: %+v", stUnknown)
	}

	// Fake *events.Receipt arrives -> reconciles intent to confirmed with real message_id!
	waClient.HandleEvent(&events.Receipt{
		MessageSource: types.MessageSource{Chat: mustParseJID(t, chatJID), IsGroup: true},
		MessageIDs:    []types.MessageID{timedOutReservedID},
		Timestamp:     baseTS.Add(30 * time.Second),
		Type:          types.ReceiptTypeDelivered,
	})
	var stReconciled SendStatusResponse
	_ = json.Unmarshal(doJSONReq(primary, http.MethodGet, "/api/send/status/idem-timeout-receipt", nil, nil).Body.Bytes(), &stReconciled)
	if stReconciled.Status != store.SendStatusConfirmed || stReconciled.MessageID != timedOutReservedID || stReconciled.ReconciledVia != store.ReconciledViaReceiptEvent {
		t.Fatalf("receipt reconciliation failed: %+v", stReconciled)
	}

	// 5. Crash interruption (QuarantineStalePendingSends) -> reconciled via fake *events.Message!
	crashReservedID := tr.GenerateMessageID()
	if _, err := st.BeginOutboundSendIntent(context.Background(), store.BeginSendIntentParams{
		AccountJID:         tr.accountJID,
		CallerID:           "trusted-local",
		IdempotencyKey:     "idem-crash-msg",
		RequestFingerprint: "fp-crash",
		ChatJID:            chatJID,
		TextContent:        "sent right before crash",
		ReservedMessageID:  crashReservedID,
	}); err != nil {
		t.Fatal(err)
	}
	qCount, err := st.QuarantineStalePendingSends(context.Background())
	if err != nil || qCount != 1 {
		t.Fatalf("QuarantineStalePendingSends = (%d, %v), want 1", qCount, err)
	}
	waClient.HandleEvent(&events.Message{
		Info: types.MessageInfo{
			MessageSource: types.MessageSource{Chat: mustParseJID(t, chatJID), Sender: mustParseJID(t, tr.phoneJID), IsFromMe: true, IsGroup: true},
			ID:            crashReservedID,
			Timestamp:     baseTS.Add(35 * time.Second),
		},
		Message: &waE2E.Message{Conversation: proto.String("sent right before crash")},
	})
	var stCrash SendStatusResponse
	_ = json.Unmarshal(doJSONReq(primary, http.MethodGet, "/api/send/status/idem-crash-msg", nil, nil).Body.Bytes(), &stCrash)
	if stCrash.Status != store.SendStatusConfirmed || stCrash.MessageID != crashReservedID || stCrash.ReconciledVia != store.ReconciledViaMessageEvent {
		t.Fatalf("crash message reconciliation failed: %+v", stCrash)
	}

	// 6. Pre-response outgoing *events.Message arrival DURING SendMessage!
	tr.setSendHook(func(_ context.Context, _ types.JID, _ *waE2E.Message, extra whatsmeow.SendRequestExtra) (whatsmeow.SendResponse, error) {
		waClient.HandleEvent(&events.Message{
			Info: types.MessageInfo{
				MessageSource: types.MessageSource{Chat: mustParseJID(t, chatJID), Sender: mustParseJID(t, tr.phoneJID), IsFromMe: true, IsGroup: true},
				ID:            extra.ID,
				Timestamp:     baseTS.Add(40 * time.Second),
			},
			Message: &waE2E.Message{Conversation: proto.String("pre-response echo")},
		})
		return whatsmeow.SendResponse{ID: extra.ID, Timestamp: baseTS.Add(40 * time.Second)}, nil
	})
	rPre := doJSONReq(primary, http.MethodPost, "/api/send?schema=v2", SendRequest{
		To: chatJID, Text: "pre-response echo", IdempotencyKey: "idem-preresp",
	}, nil)
	tr.setSendHook(nil)
	if rPre.Code != http.StatusOK {
		t.Fatalf("pre-response send = %d %s", rPre.Code, rPre.Body.String())
	}
	var preResp SendResponseV2
	_ = json.Unmarshal(rPre.Body.Bytes(), &preResp)
	if preResp.ReconciledVia != store.ReconciledViaMessageEvent {
		t.Fatalf("expected reconciled_via=message_event on pre-response echo, got %+v", preResp)
	}

	// 7. Disconnected definitive pre-wire failure -> 503 NOT_CONNECTED (retry_safe=true).
	tr.setConnected(false, false, client.StateDisconnected)
	rDisc := doJSONReq(primary, http.MethodPost, "/api/send?schema=v2", SendRequest{
		To: chatJID, Text: "while disconnected", IdempotencyKey: "idem-disconnected",
	}, nil)
	if rDisc.Code != http.StatusServiceUnavailable || !strings.Contains(rDisc.Body.String(), `"NOT_CONNECTED"`) || !strings.Contains(rDisc.Body.String(), `"retry_safe":true`) {
		t.Fatalf("disconnected keyed send = %d %s", rDisc.Code, rDisc.Body.String())
	}
	tr.setConnected(true, true, client.StateConnected)

	// 8. Interrupted send AFTER transport success & BEFORE DB commit ->
	//    POST /api/send returns 503 SEND_OUTCOME_UNKNOWN (never fabricates confirmed!),
	//    then after restart + QuarantineStalePendingSends, fake *events.Receipt
	//    reconciles status to confirmed with real message_id!
	{
		databaseURL := os.Getenv("TEST_DATABASE_URL")
		stCrash, err := store.NewStore(databaseURL, testAPILogger())
		if err != nil {
			t.Fatalf("open secondary store: %v", err)
		}
		trCrash := newFakeTransport()
		trCrash.seq.Store(5000)
		waCrash := client.NewClientWithTransport(trCrash, stCrash, t.TempDir(), testAPILogger())
		hCrash := NewHandler(waCrash, stCrash, nil, nil, 3, testAPILogger(), WithRateLimiter(NewRateLimiter(1000, 1000, 0)))
		routerCrash := NewRouter(hCrash, testAPILogger(), true)

		var dispatchedID string
		trCrash.setSendHook(func(_ context.Context, _ types.JID, _ *waE2E.Message, extra whatsmeow.SendRequestExtra) (whatsmeow.SendResponse, error) {
			dispatchedID = extra.ID
			// Simulate DB failure right after transport succeeds and before CompleteConfirmedOutboundSend!
			_ = stCrash.Close()
			return whatsmeow.SendResponse{ID: extra.ID, Timestamp: baseTS.Add(50 * time.Second)}, nil
		})
		rPostFail := doJSONReq(routerCrash, http.MethodPost, "/api/send?schema=v2", SendRequest{
			To: chatJID, Text: "post-send commit failed", IdempotencyKey: "idem-post-commit-fail",
		}, nil)
		if rPostFail.Code != http.StatusServiceUnavailable || !strings.Contains(rPostFail.Body.String(), `"SEND_OUTCOME_UNKNOWN"`) {
			t.Fatalf("post-send DB failure = %d %s, want 503 SEND_OUTCOME_UNKNOWN", rPostFail.Code, rPostFail.Body.String())
		}

		// Reopen on primary store: quarantine stale pending -> verify unknown -> reconcile via receipt!
		if q, err := st.QuarantineStalePendingSends(context.Background()); err != nil || q != 1 {
			t.Fatalf("post-commit-fail quarantine = (%d, %v), want 1", q, err)
		}
		var stPreRec SendStatusResponse
		_ = json.Unmarshal(doJSONReq(primary, http.MethodGet, "/api/send/status/idem-post-commit-fail", nil, nil).Body.Bytes(), &stPreRec)
		if stPreRec.Status != store.SendStatusUnknown || stPreRec.MessageID != "" {
			t.Fatalf("expected quarantined unknown without message_id, got %+v", stPreRec)
		}
		waClient.HandleEvent(&events.Receipt{
			MessageSource: types.MessageSource{Chat: mustParseJID(t, chatJID), IsGroup: true},
			MessageIDs:    []types.MessageID{dispatchedID},
			Timestamp:     baseTS.Add(51 * time.Second),
			Type:          types.ReceiptTypeDelivered,
		})
		var stPostRec SendStatusResponse
		_ = json.Unmarshal(doJSONReq(primary, http.MethodGet, "/api/send/status/idem-post-commit-fail", nil, nil).Body.Bytes(), &stPostRec)
		if stPostRec.Status != store.SendStatusConfirmed || stPostRec.MessageID != dispatchedID || stPostRec.ReconciledVia != store.ReconciledViaReceiptEvent {
			t.Fatalf("post-commit-fail receipt reconciliation failed: %+v", stPostRec)
		}
	}

	// 9. Legacy unkeyed POST /api/send returns EXACT v1 JSON {"success":true,"message_id":"..."}.
	rLegacy := doJSONReq(primary, http.MethodPost, "/api/send", SendRequest{
		To: chatJID, Text: "legacy unkeyed send",
	}, nil)
	if rLegacy.Code != http.StatusOK {
		t.Fatalf("legacy unkeyed send = %d %s", rLegacy.Code, rLegacy.Body.String())
	}
	var legacyMap map[string]any
	if err := json.Unmarshal(rLegacy.Body.Bytes(), &legacyMap); err != nil {
		t.Fatal(err)
	}
	if len(legacyMap) != 2 || legacyMap["success"] != true || legacyMap["message_id"] == "" {
		t.Fatalf("legacy unkeyed response changed v1 shape: %v", legacyMap)
	}
}

func TestMidflightDisconnectReceiptScopePostgres(t *testing.T) {
	st, _, tr, waClient, _, primary, _, _ := openIsolatedTestEnv(t)
	const chat = "120363000000000030@g.us"
	const key = "idem-midflight-disconnect"
	tr.setSendHook(func(context.Context, types.JID, *waE2E.Message, whatsmeow.SendRequestExtra) (whatsmeow.SendResponse, error) {
		return whatsmeow.SendResponse{}, whatsmeow.ErrNotConnected
	})
	r := doJSONReq(primary, http.MethodPost, "/api/send?schema=v2", SendRequest{
		To: chat, Text: "disconnect during dispatch", IdempotencyKey: key,
	}, nil)
	failure := requireJSONStatus[map[string]any](t, r, http.StatusServiceUnavailable)
	if failure["code"] != "SEND_OUTCOME_UNKNOWN" || failure["retry_safe"] != false {
		t.Fatal("mid-flight disconnect must return SEND_OUTCOME_UNKNOWN with retry_safe=false")
	}
	if tr.sentCount() != 1 || tr.lastSent().Extra.ID == "" {
		t.Fatal("expected exactly one dispatch with a reserved message ID")
	}
	reservedID := tr.lastSent().Extra.ID
	getStatus := func() SendStatusResponse {
		t.Helper()
		r := doJSONReq(primary, http.MethodGet, "/api/send/status/"+key, nil, nil)
		return requireJSONStatus[SendStatusResponse](t, r, http.StatusOK)
	}
	if status := getStatus(); status.Status != store.SendStatusUnknown || status.MessageID != "" || status.RetrySafe {
		t.Fatal("mid-flight disconnect must remain unknown without a message_id or a safe retry")
	}

	// The reserved ID alone is not delivery evidence for this chat and account.
	other := newFakeTransport()
	other.accountJID = "15559990000@s.whatsapp.net"
	other.phoneJID, other.lidJID = other.accountJID, ""
	otherClient := client.NewClientWithTransport(other, st, t.TempDir(), testAPILogger())
	deliver := func(c *client.Client, jid string) {
		t.Helper()
		c.HandleEvent(&events.Receipt{
			MessageSource: types.MessageSource{Chat: mustParseJID(t, jid), IsGroup: true},
			MessageIDs:    []types.MessageID{reservedID},
			Timestamp:     time.Now().UTC(),
			Type:          types.ReceiptTypeDelivered,
		})
	}
	for _, tc := range []struct {
		name   string
		client *client.Client
		chat   string
	}{
		{"wrong chat", waClient, "120363000000000031@g.us"},
		{"wrong account", otherClient, chat},
	} {
		deliver(tc.client, tc.chat)
		intent, err := st.GetOutboundSendStatus(t.Context(), tr.accountJID, "trusted-local", key)
		if err != nil {
			t.Fatal(err)
		}
		if intent.Status != store.SendStatusUnknown || intent.ConfirmedMessageID != "" || intent.ChatJID != chat || intent.ChatAltJID != "" {
			t.Fatalf("%s receipt confirmed the send or changed its destination", tc.name)
		}
	}
	deliver(waClient, chat)
	if status := getStatus(); status.Status != store.SendStatusConfirmed || status.MessageID != reservedID || status.ReconciledVia != store.ReconciledViaReceiptEvent {
		t.Fatal("matching receipt did not confirm the reserved message after disconnect")
	}
}

// ---- Phase 4: Edits, Revocations, Monotonicity, Context & Search --------

func TestPhase4EditsRevocationsMonotonicityAndSearchPostgres(t *testing.T) {
	_, db, _, waClient, _, primary, _, _ := openIsolatedTestEnv(t)

	chatJID := "120363000000000040@g.us"
	otherChatJID := "120363000000000041@g.us"
	alicePN := "15550002222@s.whatsapp.net"
	aliceLID := "900022223333@lid"
	bobPN := "15550003333@s.whatsapp.net"
	baseTS := time.Date(2026, 4, 4, 15, 0, 0, 0, time.UTC)

	// Ingest initial messages including same-second siblings for deterministic context!
	for _, spec := range []struct {
		id, chat, sender, text string
		ts                     time.Time
	}{
		{"CTX_A", chatJID, alicePN, "alpha zebra", baseTS},
		{"CTX_B", chatJID, bobPN, "beta zebra", baseTS},
		{"CTX_C", chatJID, alicePN, "gamma zebra", baseTS},
		{"EDIT_TARGET", chatJID, alicePN, "original draft alpha", baseTS.Add(1 * time.Second)},
		{"REVOKE_TARGET", chatJID, alicePN, "secret banana payload", baseTS.Add(2 * time.Second)},
		{"OTHER_CHAT_MSG", otherChatJID, alicePN, "original draft alpha in other chat", baseTS.Add(3 * time.Second)},
	} {
		waClient.HandleEvent(&events.Message{
			Info: types.MessageInfo{
				MessageSource: types.MessageSource{Chat: mustParseJID(t, spec.chat), Sender: mustParseJID(t, spec.sender), IsGroup: true},
				ID:            spec.id,
				PushName:      "User",
				Timestamp:     spec.ts,
			},
			Message: &waE2E.Message{Conversation: proto.String(spec.text)},
		})
	}

	// Attach synthetic embeddings + media transcription to EDIT_TARGET & REVOKE_TARGET & OTHER_CHAT_MSG.
	vec := make([]float32, store.EmbeddingDim)
	vec[0] = 1.0
	for _, row := range [][2]string{
		{"EDIT_TARGET", chatJID},
		{"REVOKE_TARGET", chatJID},
		{"OTHER_CHAT_MSG", otherChatJID},
	} {
		if _, err := db.Exec(`INSERT INTO message_embeddings (message_id, chat_jid, embedding) VALUES ($1, $2, $3)`,
			row[0], row[1], pgvector.NewVector(vec)); err != nil {
			t.Fatalf("seed embedding: %v", err)
		}
	}
	if _, err := db.Exec(`
		INSERT INTO messages_media (message_id, chat_jid, media_type, transcription, transcribed_at)
		VALUES ('REVOKE_TARGET', $1, 'audio', 'secret voice banana', clock_timestamp())
	`, chatJID); err != nil {
		t.Fatalf("seed transcription: %v", err)
	}

	var unreadBefore int
	if err := db.QueryRow(`SELECT unread_count FROM chats WHERE jid = $1`, chatJID).Scan(&unreadBefore); err != nil {
		t.Fatal(err)
	}

	// 1. Live edit on EDIT_TARGET -> updates content, revision=2, invalidates embedding, does NOT increment unread!
	editTS1 := baseTS.Add(10 * time.Second).UnixMilli()
	edit := &events.Message{
		Info: types.MessageInfo{
			MessageSource: types.MessageSource{Chat: mustParseJID(t, chatJID), Sender: mustParseJID(t, alicePN), IsGroup: true},
			ID:            "EDIT_STZ_1",
			Timestamp:     baseTS.Add(10 * time.Second),
			Edit:          types.EditAttributeMessageEdit,
		},
		Message: &waE2E.Message{
			ProtocolMessage: &waE2E.ProtocolMessage{
				Type: waE2E.ProtocolMessage_MESSAGE_EDIT.Enum(),
				Key:  &waCommon.MessageKey{ID: proto.String("EDIT_TARGET"), RemoteJID: proto.String(chatJID)},
				EditedMessage: &waE2E.Message{
					ExtendedTextMessage: &waE2E.ExtendedTextMessage{
						Text: proto.String("corrected final flamingo"),
						ContextInfo: &waE2E.ContextInfo{
							MentionedJID: []string{"15550001111@s.whatsapp.net"},
						},
					},
				},
				TimestampMS: proto.Int64(editTS1),
			},
		},
	}
	waClient.HandleEvent(edit)

	// A later timestamp must not let the same stanza mutate the row a second time.
	edit.Info.Timestamp = edit.Info.Timestamp.Add(time.Second)
	edit.Message.ProtocolMessage.TimestampMS = proto.Int64(edit.Info.Timestamp.UnixMilli())
	waClient.HandleEvent(edit)
	var revision int
	var lastEditMS int64
	if err := db.QueryRow(`SELECT revision, last_edit_ts_ms FROM messages WHERE id = 'EDIT_TARGET' AND chat_jid = $1`, chatJID).Scan(&revision, &lastEditMS); err != nil {
		t.Fatal(err)
	}
	if revision != 2 || lastEditMS != editTS1 {
		t.Fatalf("duplicate edit changed revision or timestamp: got (%d, %d), want (2, %d)", revision, lastEditMS, editTS1)
	}

	// Stale edit timestamp (older than editTS1) MUST be ignored!
	waClient.HandleEvent(&events.Message{
		Info: types.MessageInfo{
			MessageSource: types.MessageSource{Chat: mustParseJID(t, chatJID), Sender: mustParseJID(t, alicePN), IsGroup: true},
			ID:            "EDIT_STZ_STALE",
			Timestamp:     baseTS.Add(5 * time.Second),
			Edit:          types.EditAttributeMessageEdit,
		},
		Message: &waE2E.Message{
			ProtocolMessage: &waE2E.ProtocolMessage{
				Type:          waE2E.ProtocolMessage_MESSAGE_EDIT.Enum(),
				Key:           &waCommon.MessageKey{ID: proto.String("EDIT_TARGET"), RemoteJID: proto.String(chatJID)},
				EditedMessage: &waE2E.Message{Conversation: proto.String("stale overwrite attempt")},
				TimestampMS:   proto.Int64(editTS1 - 1000),
			},
		},
	})

	// 2. Live revoke on REVOKE_TARGET -> clears content, mentions, embeddings, transcription, does NOT increment unread!
	waClient.HandleEvent(&events.Message{
		Info: types.MessageInfo{
			MessageSource: types.MessageSource{Chat: mustParseJID(t, chatJID), Sender: mustParseJID(t, bobPN), IsGroup: true},
			ID:            "REVOKE_STZ_1",
			Timestamp:     baseTS.Add(12 * time.Second),
			Edit:          types.EditAttributeAdminRevoke,
		},
		Message: &waE2E.Message{
			ProtocolMessage: &waE2E.ProtocolMessage{
				Type: waE2E.ProtocolMessage_REVOKE.Enum(),
				Key:  &waCommon.MessageKey{ID: proto.String("REVOKE_TARGET"), RemoteJID: proto.String(chatJID)},
			},
		},
	})

	// Verify unread_count was NOT incremented by edit or revoke!
	var unreadAfter int
	_ = db.QueryRow(`SELECT unread_count FROM chats WHERE jid = $1`, chatJID).Scan(&unreadAfter)
	if unreadAfter != unreadBefore {
		t.Fatalf("unread_count changed across edit/revoke: before=%d after=%d", unreadBefore, unreadAfter)
	}

	// 3. Out-of-order HistorySync containing old unedited EDIT_TARGET, old REVOKE_TARGET,
	//    a HistorySync ProtocolMessage_MESSAGE_EDIT on a historical message,
	//    PLUS a HistorySync WebMessageInfo_REVOKE tombstone for a message not yet seen,
	//    followed by a stale HistorySync copy of that tombstoned message!
	waClient.HandleEvent(&events.HistorySync{
		Data: &waHistorySync.HistorySync{
			Conversations: []*waHistorySync.Conversation{{
				ID: proto.String(chatJID),
				Messages: []*waHistorySync.HistorySyncMsg{
					{
						Message: &waWeb.WebMessageInfo{
							Key:              &waCommon.MessageKey{ID: proto.String("EDIT_TARGET"), RemoteJID: proto.String(chatJID), Participant: proto.String(alicePN)},
							MessageTimestamp: proto.Uint64(uint64(baseTS.Add(1 * time.Second).Unix())),
							Message:          &waE2E.Message{Conversation: proto.String("old history overwrite")},
						},
					},
					{
						Message: &waWeb.WebMessageInfo{
							Key:              &waCommon.MessageKey{ID: proto.String("REVOKE_TARGET"), RemoteJID: proto.String(chatJID), Participant: proto.String(alicePN)},
							MessageTimestamp: proto.Uint64(uint64(baseTS.Add(2 * time.Second).Unix())),
							Message:          &waE2E.Message{Conversation: proto.String("resurrection attempt")},
						},
					},
					{
						Message: &waWeb.WebMessageInfo{
							Key:              &waCommon.MessageKey{ID: proto.String("HIST_EDIT_BASE"), RemoteJID: proto.String(chatJID), Participant: proto.String(alicePN)},
							MessageTimestamp: proto.Uint64(uint64(baseTS.Add(-2 * time.Minute).Unix())),
							Message:          &waE2E.Message{Conversation: proto.String("history original")},
						},
					},
					{
						Message: &waWeb.WebMessageInfo{
							Key:              &waCommon.MessageKey{ID: proto.String("HIST_EDIT_STZ"), RemoteJID: proto.String(chatJID), Participant: proto.String(alicePN)},
							MessageTimestamp: proto.Uint64(uint64(baseTS.Add(-90 * time.Second).Unix())),
							Message: &waE2E.Message{
								ProtocolMessage: &waE2E.ProtocolMessage{
									Type:          waE2E.ProtocolMessage_MESSAGE_EDIT.Enum(),
									Key:           &waCommon.MessageKey{ID: proto.String("HIST_EDIT_BASE"), RemoteJID: proto.String(chatJID)},
									EditedMessage: &waE2E.Message{Conversation: proto.String("history edited body")},
									TimestampMS:   proto.Int64(baseTS.Add(-90 * time.Second).UnixMilli()),
								},
							},
						},
					},
					{
						Message: &waWeb.WebMessageInfo{
							Key:              &waCommon.MessageKey{ID: proto.String("HIST_STUB_REVOKED"), RemoteJID: proto.String(chatJID), Participant: proto.String(alicePN)},
							MessageTimestamp: proto.Uint64(uint64(baseTS.Add(-1 * time.Minute).Unix())),
							MessageStubType:  waWeb.WebMessageInfo_REVOKE.Enum(),
						},
					},
					{
						Message: &waWeb.WebMessageInfo{
							Key:              &waCommon.MessageKey{ID: proto.String("HIST_STUB_REVOKED"), RemoteJID: proto.String(chatJID), Participant: proto.String(alicePN)},
							MessageTimestamp: proto.Uint64(uint64(baseTS.Add(-1 * time.Minute).Unix())),
							Message:          &waE2E.Message{Conversation: proto.String("cannot resurrect tombstone")},
						},
					},
				},
			}},
		},
	})

	// Check HistorySync edit applied cleanly.
	var histEditEnv MessageResponseV2Envelope
	_ = json.Unmarshal(doJSONReq(primary, http.MethodGet, "/api/messages/HIST_EDIT_BASE?chat_jid="+url.QueryEscape(chatJID)+"&schema=v2", nil, nil).Body.Bytes(), &histEditEnv)
	if histEditEnv.Message.Content != "history edited body" || histEditEnv.Message.Revision != 2 {
		t.Fatalf("history sync edit not applied: %+v", histEditEnv.Message)
	}

	// Check EDIT_TARGET state via GET /api/messages/{id}?schema=v2.
	var editedEnv MessageResponseV2Envelope
	_ = json.Unmarshal(doJSONReq(primary, http.MethodGet, "/api/messages/EDIT_TARGET?chat_jid="+url.QueryEscape(chatJID)+"&schema=v2", nil, nil).Body.Bytes(), &editedEnv)
	if editedEnv.Message.Content != "corrected final flamingo" || editedEnv.Message.Revision != 2 || editedEnv.Message.EditedAt == nil {
		t.Fatalf("edited message state wrong: %+v", editedEnv.Message)
	}
	// Embedding on EDIT_TARGET must have been invalidated.
	var editEmbCount int
	_ = db.QueryRow(`SELECT COUNT(*) FROM message_embeddings WHERE message_id = 'EDIT_TARGET' AND chat_jid = $1`, chatJID).Scan(&editEmbCount)
	if editEmbCount != 0 {
		t.Fatalf("expected 0 embeddings after edit, got %d", editEmbCount)
	}

	// Check REVOKE_TARGET and HIST_STUB_REVOKED states.
	var revEnv, stubEnv MessageResponseV2Envelope
	_ = json.Unmarshal(doJSONReq(primary, http.MethodGet, "/api/messages/REVOKE_TARGET?chat_jid="+url.QueryEscape(chatJID)+"&schema=v2", nil, nil).Body.Bytes(), &revEnv)
	_ = json.Unmarshal(doJSONReq(primary, http.MethodGet, "/api/messages/HIST_STUB_REVOKED?chat_jid="+url.QueryEscape(chatJID)+"&schema=v2", nil, nil).Body.Bytes(), &stubEnv)
	if !revEnv.Message.IsRevoked || revEnv.Message.Content != "" || revEnv.Message.Transcription != "" || revEnv.Message.RevokedBy != store.RevokedByAdmin || revEnv.Message.RevokedActorJID != bobPN {
		t.Fatalf("revoked message not fully redacted: %+v", revEnv.Message)
	}
	if !stubEnv.Message.IsRevoked || stubEnv.Message.Content != "" {
		t.Fatalf("tombstoned HistorySync revoke was resurrected: %+v", stubEnv.Message)
	}
	var revEmbCount int
	_ = db.QueryRow(`SELECT COUNT(*) FROM message_embeddings WHERE message_id = 'REVOKE_TARGET' AND chat_jid = $1`, chatJID).Scan(&revEmbCount)
	if revEmbCount != 0 {
		t.Fatalf("expected 0 embeddings after revoke, got %d", revEmbCount)
	}

	// 4. Context window includes same-second siblings in deterministic order
	//    (HIST_STUB_REVOKED < CTX_A < CTX_B < CTX_C < EDIT_TARGET)!
	rCtx := doJSONReq(primary, http.MethodGet, "/api/messages/CTX_B/context?chat_jid="+url.QueryEscape(chatJID)+"&context=2&schema=v2", nil, nil)
	if rCtx.Code != http.StatusOK {
		t.Fatalf("context = %d %s", rCtx.Code, rCtx.Body.String())
	}
	var ctxResp MessagesResponseV2
	_ = json.Unmarshal(rCtx.Body.Bytes(), &ctxResp)
	var ctxIDs []string
	for _, m := range ctxResp.Messages {
		ctxIDs = append(ctxIDs, m.ID)
	}
	wantCtxIDs := []string{"HIST_STUB_REVOKED", "CTX_A", "CTX_B", "CTX_C", "EDIT_TARGET"}
	if !reflect.DeepEqual(ctxIDs, wantCtxIDs) {
		t.Fatalf("same-second context ordering wrong: got %v, want %v", ctxIDs, wantCtxIDs)
	}

	// 5. Search honors current revision, excludes revoked messages, honors sender filter (with verified alias!) and RRF chat_jid!
	// 5a. FTS search for new edited term finds EDIT_TARGET, old term does NOT find EDIT_TARGET.
	rNewFTS := doJSONReq(primary, http.MethodPost, "/api/search?schema=v2", HybridSearchRequest{Query: "flamingo", ChatJID: chatJID}, nil)
	sNew := requireJSONStatus[HybridSearchResponseV2](t, rNewFTS, http.StatusOK)
	if sNew.Total != 1 || len(sNew.Results) != 1 || sNew.Results[0].ID != "EDIT_TARGET" || sNew.Results[0].Revision != 2 {
		t.Fatal("FTS search did not return the expected edited message revision")
	}

	// 5b. Hybrid RRF search for "alpha" + vector scoped to chatJID MUST NOT return OTHER_CHAT_MSG or REVOKE_TARGET!
	rRRF := doJSONReq(primary, http.MethodPost, "/api/search?schema=v2", HybridSearchRequest{
		Query:     "alpha",
		Embedding: vec,
		ChatJID:   chatJID,
		Sender:    aliceLID, // verified alias of alicePN!
	}, nil)
	sRRF := requireJSONStatus[HybridSearchResponseV2](t, rRRF, http.StatusOK)
	for _, hit := range sRRF.Results {
		if hit.ChatJID != chatJID || hit.ID == "REVOKE_TARGET" || hit.ID == "OTHER_CHAT_MSG" || hit.ID == "CTX_B" {
			t.Fatal("RRF search violated chat/sender/revoked filter")
		}
	}
	if sRRF.Total != 1 || len(sRRF.Results) != 1 || sRRF.Results[0].ID != "CTX_A" {
		t.Fatal("expected only CTX_A from scoped RRF+sender search")
	}

	// 5c. Vector-only search for revoked message returns zero hits in chatJID.
	rVec := doJSONReq(primary, http.MethodPost, "/api/search?schema=v2", HybridSearchRequest{Embedding: vec, ChatJID: chatJID}, nil)
	sVec := requireJSONStatus[HybridSearchResponseV2](t, rVec, http.StatusOK)
	if sVec.Total != 0 || len(sVec.Results) != 0 {
		t.Fatal("expected 0 vector hits in chatJID after edit+revoke invalidated embeddings")
	}

	// 6. Bridge-initiated POST /api/send/edit and POST /api/send/revoke immediately persist locally!
	rSend := doJSONReq(primary, http.MethodPost, "/api/send?schema=v2", SendRequest{To: chatJID, Text: "bridge owned msg"}, nil)
	var sentV2 SendResponseV2
	_ = json.Unmarshal(rSend.Body.Bytes(), &sentV2)
	rBridgeEdit := doJSONReq(primary, http.MethodPost, "/api/send/edit", EditRequest{ChatJID: chatJID, MessageID: sentV2.MessageID, NewText: "bridge edited msg"}, nil)
	if rBridgeEdit.Code != http.StatusOK {
		t.Fatalf("bridge edit = %d %s", rBridgeEdit.Code, rBridgeEdit.Body.String())
	}
	var afterBridgeEdit MessageResponseV2Envelope
	_ = json.Unmarshal(doJSONReq(primary, http.MethodGet, "/api/messages/"+sentV2.MessageID+"?chat_jid="+url.QueryEscape(chatJID)+"&schema=v2", nil, nil).Body.Bytes(), &afterBridgeEdit)
	if afterBridgeEdit.Message.Content != "bridge edited msg" || afterBridgeEdit.Message.Revision != 2 {
		t.Fatalf("bridge edit not persisted locally: %+v", afterBridgeEdit.Message)
	}
	rBridgeRevoke := doJSONReq(primary, http.MethodPost, "/api/send/revoke", RevokeRequest{ChatJID: chatJID, MessageID: sentV2.MessageID}, nil)
	if rBridgeRevoke.Code != http.StatusOK {
		t.Fatalf("bridge revoke = %d %s", rBridgeRevoke.Code, rBridgeRevoke.Body.String())
	}
	var afterBridgeRevoke MessageResponseV2Envelope
	_ = json.Unmarshal(doJSONReq(primary, http.MethodGet, "/api/messages/"+sentV2.MessageID+"?chat_jid="+url.QueryEscape(chatJID)+"&schema=v2", nil, nil).Body.Bytes(), &afterBridgeRevoke)
	if !afterBridgeRevoke.Message.IsRevoked || afterBridgeRevoke.Message.Content != "" {
		t.Fatalf("bridge revoke not persisted locally: %+v", afterBridgeRevoke.Message)
	}
}

// ---- Phase 5: Access Control, Scoped Router & Secret Redaction ----------

func TestPhase5AccessControlScopedRouterAndSecretRedactionPostgres(t *testing.T) {
	const (
		tokenPreview   = "TEST_TOKEN_PREVIEW_READONLY_XYZ"
		tokenSenderA   = "TEST_TOKEN_SENDER_A_XYZ"
		tokenSenderB   = "TEST_TOKEN_SENDER_B_XYZ"
		tokenWrongAcct = "TEST_TOKEN_WRONG_ACCOUNT_XYZ"
		cursorSecret   = "TEST_EXPLICIT_CURSOR_SECRET_XYZ"
		secretMsgBody  = "TOP_SECRET_MESSAGE_BODY_MARKER_999"
	)

	allowedChat := "120363000000000050@g.us"
	forbiddenChat := "120363000000000051@g.us"
	otherAccount := "15559990000@s.whatsapp.net"
	alicePN := "15550002222@s.whatsapp.net"

	authCfg, err := NewAuthConfig([]config.ScopedClientConfig{
		{
			CallerID:          "agent-preview",
			TokenSHA256:       sha256Hex(tokenPreview),
			AllowedAccountJID: "15550001111@s.whatsapp.net",
			AllowedChatJIDs:   []string{allowedChat},
			AllowedOperations: []string{OpIdentityRead, OpEventsRead, OpMessagesRead, OpSearchRead},
		},
		{
			CallerID:              "agent-sender-a",
			TokenSHA256:           sha256Hex(tokenSenderA),
			AllowedAccountJID:     "15550001111@s.whatsapp.net",
			AllowedChatJIDs:       []string{allowedChat},
			AllowedOperations:     []string{OpIdentityRead, OpEventsRead, OpMessagesRead, OpSearchRead, OpSendText, OpSendStatus},
			RequireStrictQuote:    true,
			RequireIdempotencyKey: true,
		},
		{
			CallerID:          "agent-sender-b",
			TokenSHA256:       sha256Hex(tokenSenderB),
			AllowedAccountJID: "15550001111@s.whatsapp.net",
			AllowedChatJIDs:   []string{allowedChat},
			AllowedOperations: []string{OpIdentityRead, OpSendText, OpSendStatus},
		},
		{
			CallerID:          "agent-wrong-acct",
			TokenSHA256:       sha256Hex(tokenWrongAcct),
			AllowedAccountJID: otherAccount,
			AllowedChatJIDs:   []string{allowedChat},
			AllowedOperations: []string{OpIdentityRead, OpEventsRead, OpMessagesRead, OpSearchRead, OpSendText, OpSendStatus},
		},
	})
	if err != nil {
		t.Fatalf("NewAuthConfig: %v", err)
	}

	st, db, tr, waClient, _, primary, scoped, logBuf := openIsolatedTestEnv(
		t,
		WithAuthConfig(authCfg),
		WithConfiguredCursorSecret(cursorSecret),
	)

	ts := time.Date(2026, 4, 5, 11, 0, 0, 0, time.UTC)
	waClient.HandleEvent(&events.Message{
		Info: types.MessageInfo{
			MessageSource: types.MessageSource{Chat: mustParseJID(t, allowedChat), Sender: mustParseJID(t, alicePN), IsGroup: true},
			ID:            "ALLOWED_MSG_1",
			Timestamp:     ts,
		},
		Message: &waE2E.Message{Conversation: proto.String(secretMsgBody + " allowed")},
	})
	waClient.HandleEvent(&events.Message{
		Info: types.MessageInfo{
			MessageSource: types.MessageSource{Chat: mustParseJID(t, forbiddenChat), Sender: mustParseJID(t, alicePN), IsGroup: true},
			ID:            "FORBIDDEN_MSG_1",
			Timestamp:     ts.Add(time.Second),
		},
		Message: &waE2E.Message{Conversation: proto.String(secretMsgBody + " forbidden")},
	})

	hdrPreview := map[string]string{"Authorization": "Bearer " + tokenPreview}
	hdrSenderA := map[string]string{"Authorization": "Bearer " + tokenSenderA}
	hdrSenderB := map[string]string{"Authorization": "Bearer " + tokenSenderB}
	hdrWrongAcct := map[string]string{"Authorization": "Bearer " + tokenWrongAcct}

	// 1. Unauthorized chat fails closed (403 CHAT_FORBIDDEN) across every scoped endpoint!
	for _, tc := range []struct {
		name, method, target string
		body                 any
		hdr                  map[string]string
	}{
		{"events/head", http.MethodGet, "/api/events/head?chat_jids=" + url.QueryEscape(forbiddenChat), nil, hdrPreview},
		{"messages list", http.MethodGet, "/api/messages?chat_jid=" + url.QueryEscape(forbiddenChat), nil, hdrPreview},
		{"message exact", http.MethodGet, "/api/messages/FORBIDDEN_MSG_1?chat_jid=" + url.QueryEscape(forbiddenChat), nil, hdrPreview},
		{"message context", http.MethodGet, "/api/messages/FORBIDDEN_MSG_1/context?chat_jid=" + url.QueryEscape(forbiddenChat), nil, hdrPreview},
		{"search", http.MethodPost, "/api/search", HybridSearchRequest{Query: "forbidden", ChatJID: forbiddenChat}, hdrPreview},
		{"send", http.MethodPost, "/api/send", SendRequest{To: forbiddenChat, Text: "nope", IdempotencyKey: "k1", StrictQuote: true, QuotedMessageID: "FORBIDDEN_MSG_1"}, hdrSenderA},
	} {
		r := doJSONReq(scoped, tc.method, tc.target, tc.body, tc.hdr)
		if r.Code != http.StatusForbidden || !strings.Contains(r.Body.String(), `"CHAT_FORBIDDEN"`) {
			t.Fatalf("unauthorized chat %s = %d %s, want 403 CHAT_FORBIDDEN", tc.name, r.Code, r.Body.String())
		}
	}

	// Same allowed chat, but neither anchor belongs to the scoped account.
	if _, err := db.Exec(`
		INSERT INTO messages (id, chat_jid, account_jid, capture_source, content, timestamp)
		VALUES ('LEGACY_UNATTRIBUTED', $1, '', 'legacy', $2, $3),
		       ('OTHER_ACCOUNT', $1, $4, 'live', 'original', $3)
	`, allowedChat, secretMsgBody, ts.Add(2*time.Second), otherAccount); err != nil {
		t.Fatal(err)
	}
	rLegacy := doJSONReq(scoped, http.MethodGet, "/api/messages/LEGACY_UNATTRIBUTED?chat_jid="+url.QueryEscape(allowedChat), nil, hdrPreview)
	if denied := requireJSONStatus[ErrorResponse](t, rLegacy, http.StatusForbidden); denied.Code != "ACCOUNT_SCOPE_MISMATCH" {
		t.Fatal("scoped legacy lookup must return ACCOUNT_SCOPE_MISMATCH")
	}
	rList := doJSONReq(scoped, http.MethodGet, "/api/messages?schema=v2", nil, hdrPreview)
	listResp := requireJSONStatus[MessagesResponseV2](t, rList, http.StatusOK)
	if listResp.Total != 1 || len(listResp.Messages) != 1 || listResp.Messages[0].ID != "ALLOWED_MSG_1" || listResp.Messages[0].ChatJID != allowedChat {
		t.Fatal("scoped messages must contain only the attributed allowed message")
	}
	rSearch := doJSONReq(scoped, http.MethodPost, "/api/search?schema=v2", HybridSearchRequest{Query: secretMsgBody}, hdrPreview)
	searchResp := requireJSONStatus[HybridSearchResponseV2](t, rSearch, http.StatusOK)
	if searchResp.Total != 1 || len(searchResp.Results) != 1 || searchResp.Results[0].ID != "ALLOWED_MSG_1" || searchResp.Results[0].ChatJID != allowedChat {
		t.Fatal("scoped search must contain only the attributed allowed message")
	}

	// Sender B does not require strict quotes. Revision checks still require scope.
	for _, anchor := range []string{"LEGACY_UNATTRIBUTED", "OTHER_ACCOUNT"} {
		r := doJSONReq(scoped, http.MethodPost, "/api/send", SendRequest{
			To: allowedChat, Text: "reply", QuotedMessageID: anchor, ExpectedQuotedRevision: 1,
		}, hdrSenderB)
		if denied := requireJSONStatus[ErrorResponse](t, r, http.StatusForbidden); denied.Code != "ACCOUNT_SCOPE_MISMATCH" {
			t.Fatal("non-strict quote revision lookup must enforce account scope")
		}
	}
	if tr.sentCount() != 0 {
		t.Fatal("out-of-scope quote reached the transport")
	}

	t.Run("cross-account message mutations", func(t *testing.T) {
		account := tr.SelfIdentity().AccountJID
		if _, err := st.IngestMessage(t.Context(), &store.Message{
			AccountJID: account, ChatJID: allowedChat, ID: "OTHER_ACCOUNT", Content: "replacement", Timestamp: ts,
		}); !errors.Is(err, store.ErrMessageAccountConflict) {
			t.Fatal("cross-account ingest did not report an account conflict")
		}
		if _, err := st.ApplyMessageEdit(t.Context(), store.MessageEditParams{
			AccountJID: account, ChatJID: allowedChat, TargetMessageID: "OTHER_ACCOUNT", NewContent: "edited",
		}); !errors.Is(err, store.ErrMessageAccountConflict) {
			t.Fatal("cross-account edit did not report an account conflict")
		}
		if _, err := st.ApplyMessageRevoke(t.Context(), store.MessageRevokeParams{
			AccountJID: account, ChatJID: allowedChat, TargetMessageID: "OTHER_ACCOUNT",
		}); !errors.Is(err, store.ErrMessageAccountConflict) {
			t.Fatal("cross-account revoke did not report an account conflict")
		}
		if _, err := st.CompleteConfirmedOutboundSend(t.Context(), store.ConfirmSendParams{
			AccountJID: account, ChatJID: allowedChat, MessageID: "OTHER_ACCOUNT", TextContent: "outbound",
		}); !errors.Is(err, store.ErrMessageAccountConflict) {
			t.Fatal("cross-account outbound confirmation did not report an account conflict")
		}
		var unchanged bool
		if err := db.QueryRow(`
			SELECT account_jid = $2 AND content = 'original' AND revision = 1 AND NOT is_revoked
			   AND NOT EXISTS (SELECT 1 FROM bridge_events WHERE message_id = 'OTHER_ACCOUNT')
			  FROM messages WHERE id = 'OTHER_ACCOUNT' AND chat_jid = $1
		`, allowedChat, otherAccount).Scan(&unchanged); err != nil {
			t.Fatal(err)
		}
		if !unchanged {
			t.Fatal("cross-account operation changed the message or emitted an event")
		}
	})

	// 2. Wrong account fails closed (403 ACCOUNT_SCOPE_MISMATCH) across all routes!
	for _, target := range []string{"/api/status", "/api/identity", "/api/events/head", "/api/messages"} {
		r := doJSONReq(scoped, http.MethodGet, target, nil, hdrWrongAcct)
		if r.Code != http.StatusForbidden || !strings.Contains(r.Body.String(), `"ACCOUNT_SCOPE_MISMATCH"`) {
			t.Fatalf("wrong account on %s = %d %s, want 403 ACCOUNT_SCOPE_MISMATCH", target, r.Code, r.Body.String())
		}
	}

	// 3. Preview read-only token CANNOT send or read send status (403 OPERATION_FORBIDDEN)
	//    and polling/reading NEVER mutates watermarks!
	if r := doJSONReq(scoped, http.MethodPost, "/api/send", SendRequest{To: allowedChat, Text: "blocked"}, hdrPreview); r.Code != http.StatusForbidden || !strings.Contains(r.Body.String(), `"OPERATION_FORBIDDEN"`) {
		t.Fatalf("preview send = %d %s, want 403 OPERATION_FORBIDDEN", r.Code, r.Body.String())
	}
	if r := doJSONReq(scoped, http.MethodGet, "/api/send/status/k1", nil, hdrPreview); r.Code != http.StatusForbidden || !strings.Contains(r.Body.String(), `"OPERATION_FORBIDDEN"`) {
		t.Fatalf("preview send/status = %d %s, want 403 OPERATION_FORBIDDEN", r.Code, r.Body.String())
	}

	// Preview polls /api/events/head and /api/events -> watermarks table stays completely empty!
	hRec := doJSONReq(scoped, http.MethodGet, "/api/events/head", nil, hdrPreview)
	var hResp EventsResponse
	_ = json.Unmarshal(hRec.Body.Bytes(), &hResp)
	_ = doJSONReq(scoped, http.MethodGet, "/api/events?cursor="+url.QueryEscape(hResp.Cursor), nil, hdrPreview)
	var wmCount int
	if err := db.QueryRow(`SELECT COUNT(*) FROM watermarks`).Scan(&wmCount); err != nil {
		t.Fatal(err)
	}
	if wmCount != 0 {
		t.Fatalf("preview read-only polling mutated watermarks table (%d rows)", wmCount)
	}

	// 4. Sender A policy enforcement: requires idempotency_key + strict_quote;
	//    Sender B cannot read Sender A's intent status!
	if r := doJSONReq(scoped, http.MethodPost, "/api/send", SendRequest{To: allowedChat, Text: "missing key", QuotedMessageID: "ALLOWED_MSG_1"}, hdrSenderA); r.Code != http.StatusBadRequest || !strings.Contains(r.Body.String(), `"IDEMPOTENCY_KEY_REQUIRED"`) {
		t.Fatalf("missing required idempotency_key = %d %s", r.Code, r.Body.String())
	}
	if r := doJSONReq(scoped, http.MethodPost, "/api/send", SendRequest{To: allowedChat, Text: "missing quote", IdempotencyKey: "sa-1"}, hdrSenderA); r.Code != http.StatusBadRequest || !strings.Contains(r.Body.String(), `"INVALID_REQUEST"`) {
		t.Fatalf("missing required strict quote = %d %s", r.Code, r.Body.String())
	}
	rOKSend := doJSONReq(scoped, http.MethodPost, "/api/send?schema=v2", SendRequest{
		To: allowedChat, Text: "scoped strict reply", QuotedMessageID: "ALLOWED_MSG_1", IdempotencyKey: "sa-valid-1",
	}, hdrSenderA)
	if rOKSend.Code != http.StatusOK {
		t.Fatalf("sender A valid send = %d %s", rOKSend.Code, rOKSend.Body.String())
	}
	// Sender A sees its own status; Sender B gets 404 SEND_INTENT_NOT_FOUND!
	if r := doJSONReq(scoped, http.MethodGet, "/api/send/status/sa-valid-1", nil, hdrSenderA); r.Code != http.StatusOK {
		t.Fatalf("sender A status = %d %s", r.Code, r.Body.String())
	}
	if r := doJSONReq(scoped, http.MethodGet, "/api/send/status/sa-valid-1", nil, hdrSenderB); r.Code != http.StatusNotFound || !strings.Contains(r.Body.String(), `"SEND_INTENT_NOT_FOUND"`) {
		t.Fatalf("sender B reading sender A status = %d %s, want 404", r.Code, r.Body.String())
	}

	// 5. Scoped token CANNOT bypass restrictions via broad legacy routes on PRIMARY BRIDGE_ADDR (403)
	//    AND those routes are NOT mounted at all on SCOPED router (404)!
	broadRoutes := []struct {
		method, target string
		body           any
	}{
		{http.MethodGet, "/api/check", nil},
		{http.MethodPost, "/api/check/triggers", TriggerRequest{JIDs: []string{allowedChat}}},
		{http.MethodGet, "/api/contacts", nil},
		{http.MethodGet, "/api/contacts/similar", nil},
		{http.MethodGet, "/api/contacts/" + alicePN, nil},
		{http.MethodGet, "/api/groups", nil},
		{http.MethodGet, "/api/groups/" + allowedChat, nil},
		{http.MethodGet, "/api/chats", nil},
		{http.MethodPost, "/api/chats/search", ChatTopicSearchRequest{}},
		{http.MethodGet, "/api/chats/" + allowedChat, nil},
		{http.MethodGet, "/api/unread", nil},
		{http.MethodGet, "/api/messages/ALLOWED_MSG_1/similar?chat_jid=" + url.QueryEscape(allowedChat), nil},
		{http.MethodPut, "/api/messages/ALLOWED_MSG_1/embedding", UpsertEmbeddingRequest{}},
		{http.MethodPost, "/api/send/media", nil},
		{http.MethodPost, "/api/send/reaction", ReactRequest{}},
		{http.MethodPost, "/api/send/edit", EditRequest{}},
		{http.MethodPost, "/api/send/revoke", RevokeRequest{}},
		{http.MethodPost, "/api/download", DownloadRequest{}},
		{http.MethodPost, "/api/media/analyze", map[string]string{}},
		{http.MethodPost, "/api/telemetry/tool", ToolCallRequest{}},
	}
	for _, br := range broadRoutes {
		rPrimary := doJSONReq(primary, br.method, br.target, br.body, hdrSenderA)
		if rPrimary.Code != http.StatusForbidden || !strings.Contains(rPrimary.Body.String(), `"OPERATION_FORBIDDEN"`) {
			t.Fatalf("scoped token bypassed broad route on primary %s %s: got %d %s", br.method, br.target, rPrimary.Code, rPrimary.Body.String())
		}
		rScoped := doJSONReq(scoped, br.method, br.target, br.body, hdrSenderA)
		if rScoped.Code != http.StatusNotFound && rScoped.Code != http.StatusMethodNotAllowed {
			t.Fatalf("broad route unexpectedly mounted on scoped router %s %s: got %d", br.method, br.target, rScoped.Code)
		}
	}

	// 6. Logs MUST NEVER contain bearer tokens, token hashes, cursor secrets, or message bodies!
	logs := logBuf.String()
	for _, sensitive := range []string{
		tokenPreview, tokenSenderA, tokenSenderB, tokenWrongAcct,
		sha256Hex(tokenPreview), sha256Hex(tokenSenderA),
		cursorSecret, secretMsgBody,
	} {
		if strings.Contains(logs, sensitive) {
			t.Fatal("logs leaked a sensitive value")
		}
	}
}
