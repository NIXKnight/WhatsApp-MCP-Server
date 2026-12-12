// Package client implements L2 capture: it wraps a whatsmeow.Client with the
// application's message store and connection state machine, and translates
// whatsmeow events into store writes. It re-exports the connection-state
// constants and Client.State so that callers (the HTTP API and main) depend on
// this package rather than reaching into the connection package directly.
package client

import (
	"context"
	"crypto/rand"
	"database/sql"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"strings"
	"sync"

	_ "github.com/jackc/pgx/v5/stdlib"
	"go.mau.fi/whatsmeow"
	"go.mau.fi/whatsmeow/proto/waE2E"
	"go.mau.fi/whatsmeow/store/sqlstore"
	"go.mau.fi/whatsmeow/types"
	waLog "go.mau.fi/whatsmeow/util/log"

	"github.com/NIXKnight/WhatsApp-MCP-Server/bridge/connection"
	"github.com/NIXKnight/WhatsApp-MCP-Server/bridge/store"
)

// ConnectionState is re-exported from the connection package so callers can
// depend solely on the client package.
type ConnectionState = connection.ConnectionState

// Connection-state constants re-exported from the connection package.
const (
	StateDisconnected            = connection.StateDisconnected
	StateConnecting              = connection.StateConnecting
	StateQRWaiting               = connection.StateQRWaiting
	StateConnected               = connection.StateConnected
	StatePermanentlyDisconnected = connection.StatePermanentlyDisconnected
)

// Fixed lifecycle sentinels are aliases of the connection package values so
// errors.Is retains identity through this package boundary.
var (
	ErrQRTimeout           = connection.ErrQRTimeout
	ErrPermanentDisconnect = connection.ErrPermanentDisconnect
)

// maxKeepaliveFailures is the number of consecutive keep-alive timeouts after
// which the client forces a reconnect.
const maxKeepaliveFailures = 3

// SelfIdentity describes the authenticated WhatsApp account's verified
// non-AD phone and LID identities without exposing cryptographic keys or
// unrelated contacts.
type SelfIdentity struct {
	AccountJID  string   `json:"account_jid"`
	PhoneJID    string   `json:"phone_jid"`
	LIDJID      string   `json:"lid_jid"`
	Aliases     []string `json:"aliases"`
	IsConnected bool     `json:"is_connected"`
	State       string   `json:"state"`
}

// Transport abstracts the WhatsApp wire and device operations needed by the
// bridge client and REST API handlers so production whatsmeow clients and
// deterministic fake transports run the exact same code paths.
type Transport interface {
	SendMessage(ctx context.Context, to types.JID, message *waE2E.Message, extra ...whatsmeow.SendRequestExtra) (whatsmeow.SendResponse, error)
	GenerateMessageID() types.MessageID
	GetGroupInfo(ctx context.Context, jid types.JID) (*types.GroupInfo, error)
	GetContactName(ctx context.Context, jid types.JID) string
	IsConnected() bool
	IsLoggedIn() bool
	State() ConnectionState
	SelfIdentity() SelfIdentity
	ResolveAltJID(ctx context.Context, jid types.JID) types.JID
	BuildEdit(chat types.JID, id types.MessageID, newContent *waE2E.Message) *waE2E.Message
	BuildRevoke(chat, sender types.JID, id types.MessageID) *waE2E.Message
	BuildReaction(chat, sender types.JID, id types.MessageID, reaction string) *waE2E.Message
}

// Client wraps a whatsmeow.Client with the application's message store and
// connection state machine.
type Client struct {
	WA        *whatsmeow.Client
	Store     *store.Store
	conn      *connection.Connection
	transport Transport
	log       *slog.Logger
	dataDir   string
	managed   bool
	// The handler registration is removed on terminal shutdown, draining ingress.
	eventHandlerID uint32
	stopOnce       sync.Once

	// keepAlive tracks consecutive KeepAliveTimeout events. It is accessed only
	// from the whatsmeow event handler goroutine, but is concurrency-safe.
	keepAlive *connection.KeepaliveTracker
}

// Option configures the bridge client before dependencies are constructed.
type Option func(*Client)

// NewClient initialises the whatsmeow device store, creates the whatsmeow
// client, attaches event handlers, and prepares (but does not start) the
// connection state machine.
func NewClient(databaseURL string, dataDir string, st *store.Store, log *slog.Logger, options ...Option) (*Client, error) {
	// Apply options before constructing any dependency so managed mode can select
	// discard-only dependency logging from the first operation onward.
	c := &Client{
		Store:     st,
		log:       log,
		dataDir:   dataDir,
		keepAlive: connection.NewKeepaliveTracker(maxKeepaliveFailures),
	}
	for _, option := range options {
		option(c)
	}

	waLogger, dbLog := dependencyLoggers(log, c.managed)
	container, err := sqlstore.New(context.Background(), "pgx", databaseURL, dbLog)
	if err != nil {
		return nil, fmt.Errorf("open whatsapp device store: %w", err)
	}

	deviceStore, err := container.GetFirstDevice(context.Background())
	if err != nil {
		if err == sql.ErrNoRows {
			deviceStore = container.NewDevice()
			if !c.managed {
				log.Info("no existing device found, created new device")
			}
		} else {
			return nil, fmt.Errorf("get first device: %w", err)
		}
	}

	wa := whatsmeow.NewClient(deviceStore, waLogger)
	if wa == nil {
		return nil, fmt.Errorf("whatsmeow.NewClient returned nil")
	}

	// Disable whatsmeow's internal keepalive-triggered auto-reconnect. The
	// bridge manages its own reconnect state machine (Connection.scheduleReconnect),
	// so having two concurrent reconnect loops is redundant and makes behaviour
	// non-deterministic. Our loop already handles KeepAliveTimeout events.
	wa.EnableAutoReconnect = false
	c.WA = wa
	c.conn = connection.NewConnection(wa, log, c.managed)
	c.transport = &whatsmeowTransport{wa: wa, conn: c.conn}
	c.eventHandlerID = wa.AddEventHandler(c.handleEvent)

	return c, nil
}

// NewClientWithTransport constructs a Client backed by an injected Transport
// (e.g. a deterministic fake transport for regression testing) without opening
// a live whatsmeow session.
func NewClientWithTransport(tr Transport, st *store.Store, dataDir string, log *slog.Logger) *Client {
	if log == nil {
		log = slog.New(slog.NewTextHandler(io.Discard, nil))
	}
	return &Client{
		Store:     st,
		transport: tr,
		log:       log,
		dataDir:   dataDir,
		keepAlive: connection.NewKeepaliveTracker(maxKeepaliveFailures),
	}
}

// WithManagedMode selects managed lifecycle behavior. False preserves the
// foreground constructor, logging, and QR behavior.
func WithManagedMode(managed bool) Option {
	return func(c *Client) { c.managed = managed }
}

func dependencyLoggers(log *slog.Logger, managed bool) (waLog.Logger, waLog.Logger) {
	if managed {
		return waLog.Noop, waLog.Noop
	}
	return newWALogger(log), newWALogger(log.With("component", "wastore"))
}

// Connect starts the WhatsApp connection. If no session exists, it displays
// a QR code for first-time pairing. It blocks until the session is
// established or the context is cancelled.
func (c *Client) Connect(ctx context.Context) error {
	return c.conn.Connect(ctx)
}

// Disconnect stops the reconnection state machine and then cleanly
// disconnects from WhatsApp servers. Always call Stop() before Disconnect()
// to prevent reconnect goroutines from racing the disconnect.
func (c *Client) Disconnect() {
	if c == nil {
		return
	}
	c.stopOnce.Do(func() {
		if c.conn != nil {
			c.conn.Stop()
		}
		if c.WA != nil {
			c.WA.Disconnect()
			// whatsmeow's removal takes the dispatcher write lock, waiting for
			// active callbacks and excluding future ones. Never call from a callback.
			c.WA.RemoveEventHandler(c.eventHandlerID)
		}
	})
}

// State returns the current connection state.
func (c *Client) State() ConnectionState {
	if c == nil {
		return StateDisconnected
	}
	if c.transport != nil {
		return c.transport.State()
	}
	if c.conn != nil {
		return c.conn.State()
	}
	return StateDisconnected
}

// IsPaired reports authoritative pairing state from the WhatsMeow device ID.
func (c *Client) IsPaired() bool {
	if c == nil {
		return false
	}
	if c.WA != nil && c.WA.Store != nil && c.WA.Store.ID != nil {
		return true
	}
	if c.transport != nil && c.WA == nil {
		return c.transport.SelfIdentity().AccountJID != ""
	}
	return false
}

// PermanentDisconnects exposes the manager's one-shot fixed terminal event.
func (c *Client) PermanentDisconnects() <-chan error {
	if c == nil || c.conn == nil {
		return nil
	}
	return c.conn.PermanentDisconnects()
}

// IsConnected reports the underlying live transport state.
func (c *Client) IsConnected() bool {
	if c == nil {
		return false
	}
	if c.transport != nil {
		return c.transport.IsConnected()
	}
	return c.WA != nil && c.WA.IsConnected()
}

// IsLoggedIn reports the underlying live login state.
func (c *Client) IsLoggedIn() bool {
	if c == nil {
		return false
	}
	if c.transport != nil {
		return c.transport.IsLoggedIn()
	}
	return c.WA != nil && c.WA.IsLoggedIn()
}

// SelfIdentity returns the bridge account's verified non-AD phone and LID
// identities. Never exposes noise/identity/prekey keys or unrelated contacts.
func (c *Client) SelfIdentity() SelfIdentity {
	if c == nil {
		return SelfIdentity{
			Aliases: []string{},
			State:   StateDisconnected.String(),
		}
	}
	if c.transport != nil {
		id := c.transport.SelfIdentity()
		id.Aliases = buildVerifiedSelfAliases(id.PhoneJID, id.LIDJID, id.Aliases...)
		return id
	}
	return buildWhatsmeowSelfIdentity(c.WA, c.State())
}

// ResolveAltJID resolves a verified PN<->LID alternate JID via the device's
// verified LID store (or injected transport). Unknown mappings remain unknown
// (returns types.EmptyJID).
func (c *Client) ResolveAltJID(ctx context.Context, jid types.JID) types.JID {
	if c == nil {
		return types.EmptyJID
	}
	norm := jid.ToNonAD()
	if norm.IsEmpty() || (norm.Server != types.DefaultUserServer && norm.Server != types.HiddenUserServer) {
		return types.EmptyJID
	}
	if c.transport != nil {
		alt := c.transport.ResolveAltJID(ctx, norm).ToNonAD()
		if alt.IsEmpty() || alt.String() == norm.String() {
			return types.EmptyJID
		}
		return alt
	}
	return resolveWhatsmeowAltJID(ctx, c.WA, norm)
}

// ResolveAltJIDString parses raw, strips any device suffix, and resolves its
// verified alternate JID string, returning "" when unknown or invalid.
func (c *Client) ResolveAltJIDString(ctx context.Context, raw string) string {
	parsed, err := types.ParseJID(strings.TrimSpace(raw))
	if err != nil || parsed.IsEmpty() {
		return ""
	}
	alt := c.ResolveAltJID(ctx, parsed)
	if alt.IsEmpty() {
		return ""
	}
	return alt.String()
}

// ExpandVerifiedAliases normalizes each JID with ToNonAD() and appends any
// verified alternate JID returned by ResolveAltJID, preserving order and
// deduplicating. Unknown mappings are never guessed.
func (c *Client) ExpandVerifiedAliases(ctx context.Context, jids []string) []string {
	out := make([]string, 0, len(jids))
	seen := make(map[string]struct{}, len(jids))
	add := func(v string) {
		if v == "" {
			return
		}
		if _, ok := seen[v]; ok {
			return
		}
		seen[v] = struct{}{}
		out = append(out, v)
	}
	for _, raw := range jids {
		trimmed := strings.TrimSpace(raw)
		if trimmed == "" {
			continue
		}
		parsed, err := types.ParseJID(trimmed)
		if err != nil || parsed.IsEmpty() || parsed.User == "" || parsed.Server == "" {
			continue
		}
		norm := parsed.ToNonAD()
		add(norm.String())
		if alt := c.ResolveAltJID(ctx, norm); !alt.IsEmpty() {
			add(alt.String())
		}
	}
	return out
}

// SendMessage dispatches a protobuf message through the active transport.
func (c *Client) SendMessage(ctx context.Context, to types.JID, message *waE2E.Message, extra ...whatsmeow.SendRequestExtra) (whatsmeow.SendResponse, error) {
	if c == nil {
		return whatsmeow.SendResponse{}, whatsmeow.ErrClientIsNil
	}
	if c.transport != nil {
		return c.transport.SendMessage(ctx, to, message, extra...)
	}
	if c.WA == nil {
		return whatsmeow.SendResponse{}, whatsmeow.ErrClientIsNil
	}
	return c.WA.SendMessage(ctx, to, message, extra...)
}

// GenerateMessageID generates a pre-send WhatsApp message ID through the active
// transport so outbound intents can reserve a deterministic ID before dispatch.
func (c *Client) GenerateMessageID() types.MessageID {
	if c != nil {
		if c.transport != nil {
			return c.transport.GenerateMessageID()
		}
		if c.WA != nil {
			return c.WA.GenerateMessageID()
		}
	}
	var b [16]byte
	_, _ = rand.Read(b[:])
	return "3EB0" + strings.ToUpper(hex.EncodeToString(b[:10]))
}

// GetGroupInfo fetches WhatsApp group metadata through the active transport.
func (c *Client) GetGroupInfo(ctx context.Context, jid types.JID) (*types.GroupInfo, error) {
	if c == nil {
		return nil, whatsmeow.ErrClientIsNil
	}
	if c.transport != nil {
		return c.transport.GetGroupInfo(ctx, jid)
	}
	if c.WA == nil {
		return nil, whatsmeow.ErrClientIsNil
	}
	return c.WA.GetGroupInfo(ctx, jid)
}

func (c *Client) getContactName(ctx context.Context, jid types.JID) string {
	if c == nil {
		return ""
	}
	if c.transport != nil {
		return c.transport.GetContactName(ctx, jid)
	}
	if c.WA != nil && c.WA.Store != nil && c.WA.Store.Contacts != nil {
		if contact, err := c.WA.Store.Contacts.GetContact(ctx, jid); err == nil {
			return contact.FullName
		}
	}
	return ""
}

// HandleEvent dispatches a WhatsApp event through the production event handler
// pipeline. Tests with a fake transport call this to inject synthetic
// *events.Message, *events.Receipt, and *events.HistorySync events.
func (c *Client) HandleEvent(rawEvt any) {
	if c == nil {
		return
	}
	c.handleEvent(rawEvt)
}

// DataDir returns the configured data directory.
func (c *Client) DataDir() string {
	if c == nil {
		return ""
	}
	return c.dataDir
}

// ---- Default whatsmeow Transport adapter --------------------------------

type whatsmeowTransport struct {
	wa   *whatsmeow.Client
	conn *connection.Connection
}

func (t *whatsmeowTransport) SendMessage(ctx context.Context, to types.JID, message *waE2E.Message, extra ...whatsmeow.SendRequestExtra) (whatsmeow.SendResponse, error) {
	if t.wa == nil {
		return whatsmeow.SendResponse{}, whatsmeow.ErrClientIsNil
	}
	return t.wa.SendMessage(ctx, to, message, extra...)
}

func (t *whatsmeowTransport) GenerateMessageID() types.MessageID {
	if t.wa != nil {
		return t.wa.GenerateMessageID()
	}
	var b [16]byte
	_, _ = rand.Read(b[:])
	return "3EB0" + strings.ToUpper(hex.EncodeToString(b[:10]))
}

func (t *whatsmeowTransport) GetGroupInfo(ctx context.Context, jid types.JID) (*types.GroupInfo, error) {
	if t.wa == nil {
		return nil, whatsmeow.ErrClientIsNil
	}
	return t.wa.GetGroupInfo(ctx, jid)
}

func (t *whatsmeowTransport) GetContactName(ctx context.Context, jid types.JID) string {
	if t.wa == nil || t.wa.Store == nil || t.wa.Store.Contacts == nil {
		return ""
	}
	contact, err := t.wa.Store.Contacts.GetContact(ctx, jid)
	if err != nil {
		return ""
	}
	return contact.FullName
}

func (t *whatsmeowTransport) IsConnected() bool {
	return t.wa != nil && t.wa.IsConnected()
}

func (t *whatsmeowTransport) IsLoggedIn() bool {
	return t.wa != nil && t.wa.IsLoggedIn()
}

func (t *whatsmeowTransport) State() ConnectionState {
	if t.conn == nil {
		return StateDisconnected
	}
	return t.conn.State()
}

func (t *whatsmeowTransport) SelfIdentity() SelfIdentity {
	return buildWhatsmeowSelfIdentity(t.wa, t.State())
}

func (t *whatsmeowTransport) ResolveAltJID(ctx context.Context, jid types.JID) types.JID {
	return resolveWhatsmeowAltJID(ctx, t.wa, jid)
}

func (t *whatsmeowTransport) BuildEdit(chat types.JID, id types.MessageID, newContent *waE2E.Message) *waE2E.Message {
	if t.wa == nil {
		return nil
	}
	return t.wa.BuildEdit(chat, id, newContent)
}

func (t *whatsmeowTransport) BuildRevoke(chat, sender types.JID, id types.MessageID) *waE2E.Message {
	if t.wa == nil {
		return nil
	}
	return t.wa.BuildRevoke(chat, sender, id)
}

func (t *whatsmeowTransport) BuildReaction(chat, sender types.JID, id types.MessageID, reaction string) *waE2E.Message {
	if t.wa == nil {
		return nil
	}
	return t.wa.BuildReaction(chat, sender, id, reaction)
}

func buildWhatsmeowSelfIdentity(wa *whatsmeow.Client, state ConnectionState) SelfIdentity {
	var phoneJID, lidJID string
	if wa != nil && wa.Store != nil {
		if p := wa.Store.GetJID().ToNonAD(); !p.IsEmpty() {
			phoneJID = p.String()
		}
		if l := wa.Store.GetLID().ToNonAD(); !l.IsEmpty() {
			lidJID = l.String()
		}
	}
	accountJID := phoneJID
	if accountJID == "" {
		accountJID = lidJID
	}
	isConn := wa != nil && wa.IsConnected() && wa.IsLoggedIn()
	return SelfIdentity{
		AccountJID:  accountJID,
		PhoneJID:    phoneJID,
		LIDJID:      lidJID,
		Aliases:     buildVerifiedSelfAliases(phoneJID, lidJID),
		IsConnected: isConn,
		State:       state.String(),
	}
}

func buildVerifiedSelfAliases(phoneJID, lidJID string, extra ...string) []string {
	out := make([]string, 0, 2+len(extra))
	seen := make(map[string]struct{}, 2+len(extra))
	add := func(v string) {
		v = strings.TrimSpace(v)
		if v == "" {
			return
		}
		if _, ok := seen[v]; ok {
			return
		}
		seen[v] = struct{}{}
		out = append(out, v)
	}
	add(phoneJID)
	add(lidJID)
	for _, e := range extra {
		add(e)
	}
	return out
}

func resolveWhatsmeowAltJID(ctx context.Context, wa *whatsmeow.Client, norm types.JID) types.JID {
	if wa == nil || wa.Store == nil {
		return types.EmptyJID
	}
	if wa.Store.LIDs != nil {
		alt, err := wa.Store.GetAltJID(ctx, norm)
		if err == nil && !alt.IsEmpty() {
			alt = alt.ToNonAD()
			if alt.String() != norm.String() {
				return alt
			}
		}
	}
	// Verified self identity from the authenticated device store itself.
	selfPN := wa.Store.GetJID().ToNonAD()
	selfLID := wa.Store.GetLID().ToNonAD()
	if !selfPN.IsEmpty() && !selfLID.IsEmpty() {
		if norm == selfPN {
			return selfLID
		}
		if norm == selfLID {
			return selfPN
		}
	}
	return types.EmptyJID
}

// errTransportUnavailable is returned if an edit/revoke/reaction builder
// cannot construct a message because neither transport nor WA client is set.
var errTransportUnavailable = errors.New("whatsapp transport unavailable")

// waLogAdapter bridges slog to whatsmeow's waLog.Logger interface.
type waLogAdapter struct {
	log *slog.Logger
}

func newWALogger(log *slog.Logger) waLog.Logger {
	return &waLogAdapter{log: log}
}

func (a *waLogAdapter) Debugf(msg string, args ...interface{}) {
	a.log.Debug(fmt.Sprintf(msg, args...))
}

func (a *waLogAdapter) Infof(msg string, args ...interface{}) {
	a.log.Info(fmt.Sprintf(msg, args...))
}

func (a *waLogAdapter) Warnf(msg string, args ...interface{}) {
	a.log.Warn(fmt.Sprintf(msg, args...))
}

func (a *waLogAdapter) Errorf(msg string, args ...interface{}) {
	a.log.Error(fmt.Sprintf(msg, args...))
}

func (a *waLogAdapter) Sub(module string) waLog.Logger {
	return &waLogAdapter{log: a.log.With("module", module)}
}
