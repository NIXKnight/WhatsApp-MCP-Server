package api

import (
	"context"
	"encoding/json"
	"log/slog"
	"net/http"
	"time"

	"github.com/go-chi/chi/v5"
	"github.com/go-chi/chi/v5/middleware"
)

// Server is the HTTP API server.
type Server struct {
	srv     *http.Server
	log     *slog.Logger
	handler *Handler
}

// NewRouter constructs the primary BRIDGE_ADDR chi router. Legacy broad routes
// are wrapped with requireLegacyOnlyMiddleware so bearer-authenticated scoped
// principals can never bypass restrictions by calling broad routes on the
// primary listener.
func NewRouter(h *Handler, log *slog.Logger, logStatusRequests bool) chi.Router {
	r := chi.NewRouter()

	r.Use(middleware.RequestID)
	r.Use(newSlogMiddleware(log, logStatusRequests))
	r.Use(middleware.Recoverer)
	r.Use(middleware.Timeout(60 * time.Second))
	r.Use(AuthMiddleware(h.authCfg, h.requireAuth))

	rl := h.rateLimiter
	if rl == nil {
		rl = NewRateLimiter(2.0, 5, 300)
	}

	r.Route("/api", func(r chi.Router) {
		// Scoped-aware routes (enforcing per-operation, account, and chat scope
		// when authenticated with a scoped bearer token; unchanged for trusted-local).
		r.Get("/status", h.Status)
		r.Get("/identity", h.Identity)
		r.Get("/events/head", h.EventsHead)
		r.Get("/events", h.PollEvents)
		r.Get("/messages", h.ListMessages)
		r.Get("/messages/{id}", h.GetMessage)
		r.Get("/messages/{id}/context", h.MessageContext)
		r.Post("/search", h.HybridSearch)
		r.Get("/send/status/{key}", h.GetSendStatus)

		r.Group(func(r chi.Router) {
			r.Use(rl.Middleware)
			r.Post("/send", h.SendMessage)
		})

		// Broad legacy/admin routes: strictly forbidden to scoped principals.
		r.Group(func(r chi.Router) {
			r.Use(requireLegacyOnlyMiddleware)

			r.Get("/messages/{id}/similar", h.SimilarMessages)
			r.Put("/messages/{id}/embedding", h.UpsertEmbedding)
			r.Get("/chats", h.ListChats)
			r.Post("/chats/search", h.SearchChatsByTopic)
			r.Get("/chats/{jid}", h.GetChat)
			r.Get("/contacts", h.ListContacts)
			r.Get("/contacts/similar", h.SimilarContacts)
			r.Get("/contacts/{jid}", h.GetContact)
			r.Get("/groups", h.ListGroups)
			r.Get("/groups/{jid}", h.GetGroup)
			r.Get("/unread", h.ListUnread)
			r.Get("/check", h.CheckNewMessages)
			r.Post("/check/triggers", h.CheckTriggers)
			r.Post("/download", h.DownloadMedia)
			r.Post("/telemetry/tool", h.RecordToolCall)

			// Media analysis is a thin proxy to the L3 transcriber, whose frame
			// extraction + transcription can take well over a minute. Give this one
			// route a 190s timeout (overriding the global 60s middleware) so the
			// request is bounded by the analyzer client timeout rather than chi.
			r.Group(func(r chi.Router) {
				r.Use(middleware.Timeout(190 * time.Second))
				r.Post("/media/analyze", h.HandleMediaAnalyze)
			})

			// Legacy send routes (rate-limited, anti-ban).
			r.Group(func(r chi.Router) {
				r.Use(rl.Middleware)
				r.Post("/send/media", h.SendMedia)
				r.Post("/send/reaction", h.SendReaction)
				r.Post("/send/edit", h.EditMessage)
				r.Post("/send/revoke", h.RevokeMessage)
			})
		})
	})

	return r
}

// NewScopedRouter constructs the dedicated BRIDGE_SCOPED_ADDR chi router.
// It ALWAYS requires bearer authentication (fail-closed 401 when missing or
// invalid) and mounts ONLY the narrow scoped route surface — broad legacy
// routes are never mounted on this listener.
func NewScopedRouter(h *Handler, log *slog.Logger, logStatusRequests bool) chi.Router {
	r := chi.NewRouter()

	r.Use(middleware.RequestID)
	r.Use(newSlogMiddleware(log, logStatusRequests))
	r.Use(middleware.Recoverer)
	r.Use(middleware.Timeout(60 * time.Second))
	r.Use(AuthMiddleware(h.authCfg, true))

	rl := h.rateLimiter
	if rl == nil {
		rl = NewRateLimiter(2.0, 5, 300)
	}

	r.Route("/api", func(r chi.Router) {
		r.Get("/status", h.Status)
		r.Get("/identity", h.Identity)
		r.Get("/events/head", h.EventsHead)
		r.Get("/events", h.PollEvents)
		r.Get("/messages", h.ListMessages)
		r.Get("/messages/{id}", h.GetMessage)
		r.Get("/messages/{id}/context", h.MessageContext)
		r.Post("/search", h.HybridSearch)
		r.Get("/send/status/{key}", h.GetSendStatus)

		r.Group(func(r chi.Router) {
			r.Use(rl.Middleware)
			r.Post("/send", h.SendMessage)
		})
	})

	return r
}

// NewServer constructs and configures the primary HTTP server with all routes
// and middleware. It does not start listening.
func NewServer(addr string, h *Handler, log *slog.Logger, logStatusRequests bool) *Server {
	r := NewRouter(h, log, logStatusRequests)

	srv := &http.Server{
		Addr:        addr,
		Handler:     r,
		ReadTimeout: 30 * time.Second,
		// WriteTimeout must exceed the slowest route. POST /api/media/analyze
		// proxies the L3 transcriber (frame extraction + transcription), which
		// can run well past a minute; chi cannot exempt a single route from the
		// server-wide write deadline, so it is widened to 200s for all routes.
		WriteTimeout: 200 * time.Second,
		IdleTimeout:  120 * time.Second,
	}

	return &Server{
		srv:     srv,
		log:     log,
		handler: h,
	}
}

// NewScopedServer constructs the dedicated scoped HTTP server bound to addr
// using NewScopedRouter. It does not start listening.
func NewScopedServer(addr string, h *Handler, log *slog.Logger, logStatusRequests bool) *Server {
	r := NewScopedRouter(h, log, logStatusRequests)

	srv := &http.Server{
		Addr:         addr,
		Handler:      r,
		ReadTimeout:  30 * time.Second,
		WriteTimeout: 90 * time.Second,
		IdleTimeout:  120 * time.Second,
	}

	return &Server{
		srv:     srv,
		log:     log,
		handler: h,
	}
}

// Start begins listening for HTTP connections. It returns when the server
// shuts down.
func (s *Server) Start() error {
	s.log.Info("HTTP API server starting", "addr", s.srv.Addr)
	if err := s.srv.ListenAndServe(); err != nil && err != http.ErrServerClosed {
		return err
	}
	return nil
}

// Shutdown gracefully drains in-flight requests within the timeout.
func (s *Server) Shutdown(ctx context.Context) error {
	return s.srv.Shutdown(ctx)
}

// ---- JSON helpers -------------------------------------------------------

// writeJSON writes v as JSON with the given status code.
func writeJSON(w http.ResponseWriter, status int, v interface{}) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	enc := json.NewEncoder(w)
	enc.SetEscapeHTML(false)
	if err := enc.Encode(v); err != nil {
		// Can't write headers at this point; just log.
		slog.Error("failed to encode JSON response", "err", err)
	}
}

// writeError writes a structured error JSON response.
func writeError(w http.ResponseWriter, status int, msg, code string) {
	writeJSON(w, status, ErrorResponse{Error: msg, Code: code})
}

// ---- Logging middleware -------------------------------------------------

func newSlogMiddleware(log *slog.Logger, logStatusRequests bool) func(http.Handler) http.Handler {
	return func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			start := time.Now()
			ww := middleware.NewWrapResponseWriter(w, r.ProtoMajor)
			next.ServeHTTP(ww, r)
			if !logStatusRequests && r.Method == http.MethodGet && r.URL.Path == "/api/status" && ww.Status() >= 200 && ww.Status() < 400 {
				return
			}
			// Log only the matched pattern: path parameters can contain idempotency keys.
			route := chi.RouteContext(r.Context()).RoutePattern()
			if route == "" {
				route = "/unmatched"
			}
			log.Info("http",
				"method", r.Method,
				"path", route,
				"status", ww.Status(),
				"bytes", ww.BytesWritten(),
				"duration", time.Since(start),
				"request_id", middleware.GetReqID(r.Context()),
			)
		})
	}
}
