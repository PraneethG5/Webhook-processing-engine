package handlers

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/polyglot/webhook-gateway/internal/auth"
	"github.com/polyglot/webhook-gateway/internal/models"
	"github.com/polyglot/webhook-gateway/internal/ratelimit"
)

type fakeStore struct {
	tenants        map[string]*models.Tenant
	idempotencyMap map[string]string
	deletedIDs     []string
	recordErr      error
}

func newFakeStore() *fakeStore {
	return &fakeStore{
		tenants: map[string]*models.Tenant{
			"tenant-1": {
				ID:                 "tenant-1",
				Name:               "Alpha",
				InboundSecret:      "secret-1",
				RateLimitPerSecond: 100,
				BurstLimit:         200,
			},
		},
		idempotencyMap: make(map[string]string),
	}
}

func (f *fakeStore) GetTenant(tenantID string) (*models.Tenant, bool) {
	t, ok := f.tenants[tenantID]
	return t, ok
}

func (f *fakeStore) RecordInitialEvent(_ context.Context, event *models.IngestEvent) (string, bool, error) {
	if f.recordErr != nil {
		return "", false, f.recordErr
	}
	if event.IdempotencyKey != "" {
		k := event.TenantID + ":" + event.IdempotencyKey
		if existing, ok := f.idempotencyMap[k]; ok {
			return existing, false, nil
		}
		f.idempotencyMap[k] = event.EventID
	}
	return event.EventID, true, nil
}

func (f *fakeStore) DeletePendingEvent(_ context.Context, tenantID, eventID string) error {
	f.deletedIDs = append(f.deletedIDs, eventID)
	for k, v := range f.idempotencyMap {
		if strings.HasPrefix(k, tenantID+":") && v == eventID {
			delete(f.idempotencyMap, k)
		}
	}
	return nil
}

type fakeLimiter struct {
	result ratelimit.Result
	err    error
}

func (f *fakeLimiter) Allow(_ context.Context, _ string, _, _ int) (ratelimit.Result, error) {
	return f.result, f.err
}

type fakeProducer struct {
	pushed []*models.IngestEvent
	err    error
}

func (f *fakeProducer) PushEvent(_ context.Context, event *models.IngestEvent) (string, error) {
	if f.err != nil {
		return "", f.err
	}
	f.pushed = append(f.pushed, event)
	return "1-0", nil
}

func makeSignedRequest(t *testing.T, tenantID, secret, body, idempotencyKey string) *http.Request {
	t.Helper()
	req := httptest.NewRequest(http.MethodPost, "/v1/webhooks", bytes.NewBufferString(body))
	if tenantID != "" {
		req.Header.Set("X-Tenant-ID", tenantID)
	}
	if secret != "" {
		req.Header.Set("X-Signature-SHA256", auth.ComputeHMACSHA256Hex([]byte(body), secret))
	}
	if idempotencyKey != "" {
		req.Header.Set("X-Idempotency-Key", idempotencyKey)
	}
	return req
}

func TestHandleIngestValidationAndAuth(t *testing.T) {
	store := newFakeStore()
	limiter := &fakeLimiter{result: ratelimit.Result{Allowed: true, RemainingTokens: 10}}
	prod := &fakeProducer{}
	h := NewWebhookHandler(store, limiter, prod)

	t.Run("rejects non-POST", func(t *testing.T) {
		rec := httptest.NewRecorder()
		h.HandleIngest(rec, httptest.NewRequest(http.MethodGet, "/v1/webhooks", nil))
		if rec.Code != http.StatusMethodNotAllowed {
			t.Fatalf("got %d, want 405", rec.Code)
		}
	})

	t.Run("rejects missing tenant header", func(t *testing.T) {
		rec := httptest.NewRecorder()
		h.HandleIngest(rec, makeSignedRequest(t, "", "", `{"ok":true}`, ""))
		if rec.Code != http.StatusBadRequest {
			t.Fatalf("got %d, want 400", rec.Code)
		}
	})

	t.Run("rejects unknown tenant", func(t *testing.T) {
		rec := httptest.NewRecorder()
		h.HandleIngest(rec, makeSignedRequest(t, "unknown", "secret-1", `{"ok":true}`, ""))
		if rec.Code != http.StatusUnauthorized {
			t.Fatalf("got %d, want 401", rec.Code)
		}
	})

	t.Run("rejects invalid JSON", func(t *testing.T) {
		rec := httptest.NewRecorder()
		h.HandleIngest(rec, makeSignedRequest(t, "tenant-1", "secret-1", `{not-json`, ""))
		if rec.Code != http.StatusBadRequest {
			t.Fatalf("got %d, want 400", rec.Code)
		}
	})

	t.Run("rejects forged signature", func(t *testing.T) {
		rec := httptest.NewRecorder()
		req := httptest.NewRequest(http.MethodPost, "/v1/webhooks", bytes.NewBufferString(`{"ok":true}`))
		req.Header.Set("X-Tenant-ID", "tenant-1")
		req.Header.Set("X-Signature-SHA256", "deadbeef")
		h.HandleIngest(rec, req)
		if rec.Code != http.StatusUnauthorized {
			t.Fatalf("got %d, want 401", rec.Code)
		}
	})

	t.Run("enforces rate limit with Retry-After", func(t *testing.T) {
		limited := &fakeLimiter{result: ratelimit.Result{Allowed: false, RetryAfter: 2 * time.Second}}
		lh := NewWebhookHandler(store, limited, prod)
		rec := httptest.NewRecorder()
		lh.HandleIngest(rec, makeSignedRequest(t, "tenant-1", "secret-1", `{"ok":true}`, ""))
		if rec.Code != http.StatusTooManyRequests {
			t.Fatalf("got %d, want 429", rec.Code)
		}
		if rec.Header().Get("Retry-After") == "" {
			t.Fatal("expected Retry-After header")
		}
	})
}

func TestHandleIngestIdempotencyAndQueueRollback(t *testing.T) {
	store := newFakeStore()
	limiter := &fakeLimiter{result: ratelimit.Result{Allowed: true, RemainingTokens: 50}}
	prod := &fakeProducer{err: errors.New("redis down")}
	h := NewWebhookHandler(store, limiter, prod)

	rec1 := httptest.NewRecorder()
	h.HandleIngest(rec1, makeSignedRequest(t, "tenant-1", "secret-1", `{"order":1}`, "idem-123"))
	if rec1.Code != http.StatusServiceUnavailable {
		t.Fatalf("got %d, want 503", rec1.Code)
	}
	if len(store.deletedIDs) != 1 {
		t.Fatalf("expected 1 rolled back pending event, got %d", len(store.deletedIDs))
	}

	prod.err = nil
	rec2 := httptest.NewRecorder()
	h.HandleIngest(rec2, makeSignedRequest(t, "tenant-1", "secret-1", `{"order":1}`, "idem-123"))
	if rec2.Code != http.StatusAccepted {
		t.Fatalf("got %d, want 202", rec2.Code)
	}
	var resp2 models.WebhookResponse
	if err := json.Unmarshal(rec2.Body.Bytes(), &resp2); err != nil {
		t.Fatal(err)
	}
	if resp2.Status != "accepted" || resp2.EventID == "" {
		t.Fatalf("unexpected response on retry: %+v", resp2)
	}
	if len(prod.pushed) != 1 {
		t.Fatalf("expected 1 pushed event, got %d", len(prod.pushed))
	}

	rec3 := httptest.NewRecorder()
	h.HandleIngest(rec3, makeSignedRequest(t, "tenant-1", "secret-1", `{"order":1}`, "idem-123"))
	if rec3.Code != http.StatusAccepted {
		t.Fatalf("got %d, want 202", rec3.Code)
	}
	var resp3 models.WebhookResponse
	if err := json.Unmarshal(rec3.Body.Bytes(), &resp3); err != nil {
		t.Fatal(err)
	}
	if resp3.Status != "duplicate" || resp3.EventID != resp2.EventID {
		t.Fatalf("expected duplicate pointing to %s, got %+v", resp2.EventID, resp3)
	}
	if len(prod.pushed) != 1 {
		t.Fatalf("duplicate must not push to queue again, pushed=%d", len(prod.pushed))
	}
}
