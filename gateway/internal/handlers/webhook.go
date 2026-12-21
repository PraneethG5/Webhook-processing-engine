package handlers

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"log"
	"net/http"
	"strconv"
	"time"

	"github.com/google/uuid"
	"github.com/polyglot/webhook-gateway/internal/auth"
	"github.com/polyglot/webhook-gateway/internal/metrics"
	"github.com/polyglot/webhook-gateway/internal/models"
	"github.com/polyglot/webhook-gateway/internal/ratelimit"
)

const maxPayloadBytes = 1024 * 1024
type EventStore interface {
	GetTenant(tenantID string) (*models.Tenant, bool)
	RecordInitialEvent(ctx context.Context, event *models.IngestEvent) (string, bool, error)
	DeletePendingEvent(ctx context.Context, tenantID, eventID string) error
}

type RateLimiter interface {
	Allow(ctx context.Context, tenantID string, ratePerSec, burstLimit int) (ratelimit.Result, error)
}

type EventProducer interface {
	PushEvent(ctx context.Context, event *models.IngestEvent) (string, error)
}

type WebhookHandler struct {
	tenantStore EventStore
	rateLimiter RateLimiter
	producer    EventProducer
}

func NewWebhookHandler(ts EventStore, rl RateLimiter, prod EventProducer) *WebhookHandler {
	return &WebhookHandler{
		tenantStore: ts,
		rateLimiter: rl,
		producer:    prod,
	}
}
func (h *WebhookHandler) HandleIngest(w http.ResponseWriter, r *http.Request) {
	start := time.Now()

	if r.Method != http.MethodPost {
		http.Error(w, `{"error":"method not allowed"}`, http.StatusMethodNotAllowed)
		return
	}

	tenantID := r.Header.Get("X-Tenant-ID")
	if tenantID == "" {
		metrics.WebhookRejectedTotal.WithLabelValues("unknown", "missing_tenant_header").Inc()
		respondJSON(w, http.StatusBadRequest, map[string]string{"error": "missing X-Tenant-ID header"})
		return
	}

	tenant, exists := h.tenantStore.GetTenant(tenantID)
	if !exists {
		metrics.WebhookRejectedTotal.WithLabelValues("unknown", "tenant_not_found").Inc()
		respondJSON(w, http.StatusUnauthorized, map[string]string{"error": "unauthorized"})
		return
	}

	r.Body = http.MaxBytesReader(w, r.Body, maxPayloadBytes)
	body, err := io.ReadAll(r.Body)
	if err != nil {
		var maxBytesErr *http.MaxBytesError
		if errors.As(err, &maxBytesErr) {
			metrics.WebhookRejectedTotal.WithLabelValues(tenantID, "payload_too_large").Inc()
			respondJSON(w, http.StatusRequestEntityTooLarge, map[string]string{"error": "payload exceeds 1MB limit"})
			return
		}
		metrics.WebhookRejectedTotal.WithLabelValues(tenantID, "body_read_error").Inc()
		respondJSON(w, http.StatusBadRequest, map[string]string{"error": "failed to read body"})
		return
	}

	if !json.Valid(body) {
		metrics.WebhookRejectedTotal.WithLabelValues(tenantID, "invalid_json").Inc()
		respondJSON(w, http.StatusBadRequest, map[string]string{"error": "invalid JSON payload"})
		return
	}

	signature := r.Header.Get("X-Signature-SHA256")
	if signature == "" {
		signature = r.Header.Get("X-Signature")
	}

	if !auth.VerifyHMACSHA256(body, tenant.InboundSecret, signature) {
		metrics.WebhookRejectedTotal.WithLabelValues(tenantID, "invalid_signature").Inc()
		respondJSON(w, http.StatusUnauthorized, map[string]string{"error": "invalid signature"})
		return
	}

	idempotencyKey := r.Header.Get("X-Idempotency-Key")
	if len(idempotencyKey) > 255 {
		metrics.WebhookRejectedTotal.WithLabelValues(tenantID, "invalid_header").Inc()
		respondJSON(w, http.StatusBadRequest, map[string]string{"error": "X-Idempotency-Key exceeds 255 chars"})
		return
	}

	eventType := r.Header.Get("X-Event-Type")
	if eventType == "" {
		eventType = "webhook.event"
	} else if len(eventType) > 100 {
		metrics.WebhookRejectedTotal.WithLabelValues(tenantID, "invalid_header").Inc()
		respondJSON(w, http.StatusBadRequest, map[string]string{"error": "X-Event-Type exceeds 100 chars"})
		return
	}

	rlResult, err := h.rateLimiter.Allow(r.Context(), tenant.ID, tenant.RateLimitPerSecond, tenant.BurstLimit)
	if err != nil {
		metrics.WebhookRejectedTotal.WithLabelValues(tenantID, "ratelimit_error").Inc()
		respondJSON(w, http.StatusServiceUnavailable, map[string]string{"error": "rate limiter unavailable"})
		return
	}
	if !rlResult.Allowed {
		metrics.RateLimitExceededTotal.WithLabelValues(tenantID).Inc()
		metrics.WebhookRejectedTotal.WithLabelValues(tenantID, "rate_limited").Inc()

		w.Header().Set("Retry-After", strconv.FormatInt(int64(rlResult.RetryAfter.Seconds())+1, 10))
		w.Header().Set("X-RateLimit-Remaining", "0")
		respondJSON(w, http.StatusTooManyRequests, map[string]interface{}{
			"error":            "rate limit exceeded",
			"retry_after_secs": rlResult.RetryAfter.Seconds(),
		})
		return
	}

	w.Header().Set("X-RateLimit-Remaining", strconv.Itoa(rlResult.RemainingTokens))

	eventID := uuid.New().String()
	event := &models.IngestEvent{
		EventID:        eventID,
		TenantID:       tenant.ID,
		IdempotencyKey: idempotencyKey,
		EventType:      eventType,
		Payload:        json.RawMessage(body),
		ReceivedAt:     start.UnixMilli(),
		MaxRetries:     5,
	}

	dbCtx, dbCancel := context.WithTimeout(r.Context(), 2*time.Second)
	defer dbCancel()

	existingID, inserted, err := h.tenantStore.RecordInitialEvent(dbCtx, event)
	if err != nil {
		metrics.WebhookRejectedTotal.WithLabelValues(tenantID, "db_write_error").Inc()
		respondJSON(w, http.StatusInternalServerError, map[string]string{"error": "failed to persist event"})
		return
	}
	if !inserted {
		respondJSON(w, http.StatusAccepted, models.WebhookResponse{
			Status:    "duplicate",
			EventID:   existingID,
			Message:   "duplicate idempotency key ignored",
			Timestamp: time.Now().UnixMilli(),
		})
		return
	}

	if _, err := h.producer.PushEvent(r.Context(), event); err != nil {
		cleanupCtx, cleanupCancel := context.WithTimeout(context.Background(), 2*time.Second)
		if delErr := h.tenantStore.DeletePendingEvent(cleanupCtx, tenant.ID, event.EventID); delErr != nil {
			log.Printf("failed to roll back pending event %s after queue error: %v", event.EventID, delErr)
		}
		cleanupCancel()

		metrics.WebhookRejectedTotal.WithLabelValues(tenantID, "queue_push_error").Inc()
		respondJSON(w, http.StatusServiceUnavailable, map[string]string{"error": "failed to enqueue event; safe to retry"})
		return
	}

	duration := time.Since(start).Seconds()
	metrics.WebhookIngestDuration.WithLabelValues(tenantID).Observe(duration)
	metrics.WebhookAcceptedTotal.WithLabelValues(tenantID).Inc()

	respondJSON(w, http.StatusAccepted, models.WebhookResponse{
		Status:    "accepted",
		EventID:   eventID,
		Message:   "queued",
		Timestamp: time.Now().UnixMilli(),
	})
}

func respondJSON(w http.ResponseWriter, statusCode int, data interface{}) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(statusCode)
	_ = json.NewEncoder(w).Encode(data)
}
