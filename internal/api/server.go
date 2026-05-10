package api

import (
	"context"
	"encoding/json"
	"errors"
	"log"
	"net/http"
	"net/url"
	"regexp"
	"strings"
	"time"

	"github.com/arun/url-shortner/internal/cache"
	"github.com/arun/url-shortner/internal/kafka"
	"github.com/arun/url-shortner/internal/keys"
	"github.com/arun/url-shortner/internal/store"
)

type Server struct {
	baseURL  string
	urls     *store.URLs
	cache    *cache.Cache
	pool     *keys.Pool
	producer *kafka.Producer
}

func NewServer(baseURL string, urls *store.URLs, c *cache.Cache, pool *keys.Pool, p *kafka.Producer) *Server {
	return &Server{baseURL: baseURL, urls: urls, cache: c, pool: pool, producer: p}
}

func (s *Server) Routes() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("POST /api/shorten", s.handleShorten)
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
	})
	// Catch-all for redirects. Must be last so /api/* and /healthz win.
	mux.HandleFunc("GET /{code}", s.handleRedirect)
	return mux
}

type shortenRequest struct {
	LongURL     string `json:"long_url"`
	CustomAlias string `json:"custom_alias,omitempty"`
	TTLSeconds  int    `json:"ttl_seconds,omitempty"`
	UserID      *int64 `json:"user_id,omitempty"`
}

type shortenResponse struct {
	ShortURL  string `json:"short_url"`
	ShortCode string `json:"short_code"`
}

// alias must be 1-7 chars, base62 only — same charset as generated codes,
// so they share the keyspace and can't collide accidentally on length.
var aliasRe = regexp.MustCompile(`^[0-9A-Za-z]{1,7}$`)

func (s *Server) handleShorten(w http.ResponseWriter, r *http.Request) {
	var req shortenRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		writeErr(w, http.StatusBadRequest, "invalid JSON")
		return
	}
	if !validURL(req.LongURL) {
		writeErr(w, http.StatusBadRequest, "long_url must be a valid http(s) URL")
		return
	}

	ctx := r.Context()

	var code string
	if req.CustomAlias != "" {
		if !aliasRe.MatchString(req.CustomAlias) {
			writeErr(w, http.StatusBadRequest, "custom_alias must be 1-7 base62 chars")
			return
		}
		code = req.CustomAlias
	} else {
		c, err := s.pool.Next(ctx)
		if err != nil {
			log.Printf("pool.Next: %v", err)
			writeErr(w, http.StatusServiceUnavailable, "key pool exhausted")
			return
		}
		code = c
	}

	u := store.URL{
		ShortCode: code,
		LongURL:   req.LongURL,
		UserID:    req.UserID,
	}
	if req.TTLSeconds > 0 {
		t := time.Now().Add(time.Duration(req.TTLSeconds) * time.Second)
		u.ExpiresAt = &t
	}

	if err := s.urls.Insert(ctx, u); err != nil {
		if errors.Is(err, store.ErrAliasTaken) {
			writeErr(w, http.StatusConflict, "alias already in use")
			return
		}
		log.Printf("urls.Insert: %v", err)
		writeErr(w, http.StatusInternalServerError, "internal error")
		return
	}

	// Warm the cache on creation. Avoids a cold-cache DB hit on the first
	// click of a freshly-created link, which is exactly when traffic spikes.
	// TTL is bounded by the URL's own expiry so a 60s short link doesn't
	// keep serving from a 24h cache entry.
	if u.ExpiresAt != nil {
		if err := s.cache.SetWithExpiry(ctx, code, req.LongURL, *u.ExpiresAt); err != nil {
			log.Printf("cache.SetWithExpiry: %v", err)
		}
	} else {
		if err := s.cache.Set(ctx, code, req.LongURL); err != nil {
			log.Printf("cache.Set: %v", err)
		}
	}

	writeJSON(w, http.StatusCreated, shortenResponse{
		ShortURL:  s.baseURL + "/" + code,
		ShortCode: code,
	})
}

func (s *Server) handleRedirect(w http.ResponseWriter, r *http.Request) {
	code := r.PathValue("code")
	ctx := r.Context()

	longURL, err := s.cache.Get(ctx, code)
	if err == nil && longURL == "" {
		// Negative cache hit — we recently looked this up and it didn't exist.
		http.NotFound(w, r)
		return
	}
	if errors.Is(err, cache.ErrMiss) {
		var expiresAt *time.Time
		longURL, expiresAt, err = s.urls.Lookup(ctx, code)
		if errors.Is(err, store.ErrNotFound) || errors.Is(err, store.ErrExpired) {
			_ = s.cache.SetNegative(ctx, code)
			http.NotFound(w, r)
			return
		}
		if err != nil {
			log.Printf("urls.Lookup: %v", err)
			http.Error(w, "internal error", http.StatusInternalServerError)
			return
		}
		if expiresAt != nil {
			_ = s.cache.SetWithExpiry(ctx, code, longURL, *expiresAt)
		} else {
			_ = s.cache.Set(ctx, code, longURL)
		}
	} else if err != nil {
		// Redis error — fall through to DB rather than 500ing.
		log.Printf("cache.Get: %v", err)
		longURL, _, err = s.urls.Lookup(ctx, code)
		if errors.Is(err, store.ErrNotFound) || errors.Is(err, store.ErrExpired) {
			http.NotFound(w, r)
			return
		}
		if err != nil {
			http.Error(w, "internal error", http.StatusInternalServerError)
			return
		}
	}

	// Async click event. Detached context so a slow Kafka write doesn't
	// block the redirect that the user is already waiting on.
	go func(code, ua, ref string) {
		bg, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if err := s.producer.PublishClick(bg, kafka.ClickEvent{
			ShortCode: code,
			Timestamp: time.Now().UTC(),
			UserAgent: ua,
			Referer:   ref,
		}); err != nil {
			log.Printf("publish click %s: %v", code, err)
		}
	}(code, r.UserAgent(), r.Referer())

	// 302 (not 301) so analytics see every click. Browsers cache 301s aggressively.
	http.Redirect(w, r, longURL, http.StatusFound)
}

func validURL(s string) bool {
	if s == "" || len(s) > 2048 {
		return false
	}
	u, err := url.Parse(s)
	if err != nil {
		return false
	}
	if u.Scheme != "http" && u.Scheme != "https" {
		return false
	}
	if strings.TrimSpace(u.Host) == "" {
		return false
	}
	return true
}

func writeJSON(w http.ResponseWriter, status int, body any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(body)
}

func writeErr(w http.ResponseWriter, status int, msg string) {
	writeJSON(w, status, map[string]string{"error": msg})
}
