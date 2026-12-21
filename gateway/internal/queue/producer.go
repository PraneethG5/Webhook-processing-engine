package queue

import (
	"context"
	"encoding/json"
	"fmt"
	"time"

	"github.com/polyglot/webhook-gateway/internal/models"
	"github.com/redis/go-redis/v9"
)

const (
	StreamKey          = "webhooks:stream"
	outboxKeyPrefix    = "outbox:enqueued:"
	outboxClaimTTLSecs = 86400
)

type Producer struct {
	client *redis.Client
}

func NewProducer(client *redis.Client) *Producer {
	return &Producer{
		client: client,
	}
}
func (p *Producer) PushEvent(ctx context.Context, event *models.IngestEvent) (string, error) {
	payloadBytes, err := json.Marshal(event.Payload)
	if err != nil {
		return "", fmt.Errorf("failed to marshal payload: %w", err)
	}

	values := map[string]interface{}{
		"event_id":        event.EventID,
		"tenant_id":       event.TenantID,
		"idempotency_key": event.IdempotencyKey,
		"event_type":      event.EventType,
		"payload":         string(payloadBytes),
		"received_at":     event.ReceivedAt,
		"max_retries":     event.MaxRetries,
	}

	pipe := p.client.Pipeline()
	xaddCmd := pipe.XAdd(ctx, &redis.XAddArgs{
		Stream: StreamKey,
		MaxLen: 100000,
		Approx: true,
		Values: values,
	})
	pipe.Set(ctx, outboxKeyPrefix+event.EventID, "1", outboxClaimTTLSecs*time.Second)

	if _, err := pipe.Exec(ctx); err != nil {
		return "", fmt.Errorf("redis XAdd failed: %w", err)
	}

	return xaddCmd.Val(), nil
}

func (p *Producer) TryClaimOutbox(ctx context.Context, eventID string) (bool, error) {
	return p.client.SetNX(ctx, outboxKeyPrefix+eventID, "1", outboxClaimTTLSecs*time.Second).Result()
}
func (p *Producer) ReleaseOutboxClaim(ctx context.Context, eventID string) error {
	return p.client.Del(ctx, outboxKeyPrefix+eventID).Err()
}
