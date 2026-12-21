package db

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"log"
	"sync"
	"time"

	_ "github.com/lib/pq"
	"github.com/polyglot/webhook-gateway/internal/models"
)

type TenantStore struct {
	db      *sql.DB
	rwMutex sync.RWMutex
	cache   map[string]*models.Tenant
	stopCh  chan struct{}
}

func NewTenantStore(dbURL string) (*TenantStore, error) {
	db, err := sql.Open("postgres", dbURL)
	if err != nil {
		return nil, fmt.Errorf("unable to open db: %w", err)
	}

	db.SetMaxOpenConns(20)
	db.SetMaxIdleConns(5)
	db.SetConnMaxLifetime(5 * time.Minute)

	store := &TenantStore{
		db:     db,
		cache:  make(map[string]*models.Tenant),
		stopCh: make(chan struct{}),
	}

	var lastErr error
	for i := 0; i < 10; i++ {
		if err := store.refreshCache(); err == nil {
			lastErr = nil
			break
		} else {
			lastErr = err
		}
		time.Sleep(2 * time.Second)
	}
	if lastErr != nil {
		_ = db.Close()
		return nil, fmt.Errorf("failed initial tenant store sync: %w", lastErr)
	}

	go store.startSyncLoop(30 * time.Second)

	return store, nil
}

// Close stops background sync and closes the database pool.
func (s *TenantStore) Close() error {
	close(s.stopCh)
	return s.db.Close()
}

func (s *TenantStore) startSyncLoop(interval time.Duration) {
	ticker := time.NewTicker(interval)
	defer ticker.Stop()

	for {
		select {
		case <-ticker.C:
			if err := s.refreshCache(); err != nil {
				log.Printf("tenant store sync error: %v", err)
			}
		case <-s.stopCh:
			return
		}
	}
}

func (s *TenantStore) refreshCache() error {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	rows, err := s.db.QueryContext(ctx, `
		SELECT id, name, inbound_secret, outbound_secret, destination_url, rate_limit_per_second, burst_limit, created_at
		FROM tenants
	`)
	if err != nil {
		return err
	}
	defer rows.Close()

	newCache := make(map[string]*models.Tenant)
	for rows.Next() {
		var t models.Tenant
		if err := rows.Scan(
			&t.ID,
			&t.Name,
			&t.InboundSecret,
			&t.OutboundSecret,
			&t.DestinationURL,
			&t.RateLimitPerSecond,
			&t.BurstLimit,
			&t.CreatedAt,
		); err != nil {
			return err
		}
		newCache[t.ID] = &t
	}
	if err := rows.Err(); err != nil {
		return err
	}

	s.rwMutex.Lock()
	s.cache = newCache
	s.rwMutex.Unlock()

	return nil
}

func (s *TenantStore) GetTenant(tenantID string) (*models.Tenant, bool) {
	s.rwMutex.RLock()
	defer s.rwMutex.RUnlock()
	t, ok := s.cache[tenantID]
	return t, ok
}
// Returns (existingOrNewEventID, inserted, error).
func (s *TenantStore) RecordInitialEvent(ctx context.Context, event *models.IngestEvent) (string, bool, error) {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return "", false, err
	}
	defer tx.Rollback()

	if _, err := tx.ExecContext(ctx, `SELECT set_config('app.current_tenant_id', $1, true)`, event.TenantID); err != nil {
		return "", false, err
	}

	insertQuery := `
		INSERT INTO webhook_events (id, tenant_id, idempotency_key, event_type, payload, status, max_retries, created_at)
		VALUES ($1, $2, $3, $4, $5, 'PENDING', $6, NOW())
		ON CONFLICT (tenant_id, idempotency_key) DO NOTHING
	`
	res, err := tx.ExecContext(ctx, insertQuery,
		event.EventID,
		event.TenantID,
		sql.NullString{String: event.IdempotencyKey, Valid: event.IdempotencyKey != ""},
		event.EventType,
		string(event.Payload),
		event.MaxRetries,
	)
	if err != nil {
		return "", false, err
	}

	rows, err := res.RowsAffected()
	if err != nil {
		return "", false, err
	}

	if rows > 0 {
		if err := tx.Commit(); err != nil {
			return "", false, err
		}
		return event.EventID, true, nil
	}

	var existingID string
	if event.IdempotencyKey != "" {
		err = tx.QueryRowContext(ctx,
			`SELECT id FROM webhook_events WHERE tenant_id = $1 AND idempotency_key = $2 LIMIT 1`,
			event.TenantID, event.IdempotencyKey,
		).Scan(&existingID)
		if err != nil && err != sql.ErrNoRows {
			return "", false, err
		}
	}

	if err := tx.Commit(); err != nil {
		return "", false, err
	}
	return existingID, false, nil
}

func (s *TenantStore) DeletePendingEvent(ctx context.Context, tenantID, eventID string) error {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()

	if _, err := tx.ExecContext(ctx, `SELECT set_config('app.current_tenant_id', $1, true)`, tenantID); err != nil {
		return err
	}
	if _, err := tx.ExecContext(ctx, `DELETE FROM webhook_events WHERE id = $1 AND status = 'PENDING'`, eventID); err != nil {
		return err
	}
	return tx.Commit()
}
func (s *TenantStore) FetchStalePendingEvents(ctx context.Context, minAge time.Duration, limit int) ([]*models.IngestEvent, error) {
	s.rwMutex.RLock()
	tenantIDs := make([]string, 0, len(s.cache))
	for id := range s.cache {
		tenantIDs = append(tenantIDs, id)
	}
	s.rwMutex.RUnlock()

	cutoff := time.Now().Add(-minAge)
	var events []*models.IngestEvent

	for _, tid := range tenantIDs {
		if len(events) >= limit {
			break
		}
		remaining := limit - len(events)

		tx, err := s.db.BeginTx(ctx, nil)
		if err != nil {
			return nil, err
		}
		if _, err := tx.ExecContext(ctx, `SELECT set_config('app.current_tenant_id', $1, true)`, tid); err != nil {
			_ = tx.Rollback()
			return nil, err
		}

		rows, err := tx.QueryContext(ctx, `
			SELECT e.id, e.tenant_id, COALESCE(e.idempotency_key, ''), e.event_type, e.payload, e.created_at, e.max_retries
			FROM webhook_events e
			WHERE e.tenant_id = $1
			  AND e.status = 'PENDING'
			  AND e.created_at < $2
			  AND NOT EXISTS (SELECT 1 FROM delivery_attempts a WHERE a.event_id = e.id)
			ORDER BY e.created_at ASC
			LIMIT $3
		`, tid, cutoff, remaining)
		if err != nil {
			_ = tx.Rollback()
			return nil, err
		}

		for rows.Next() {
			var ev models.IngestEvent
			var payloadStr string
			var createdAt time.Time
			if err := rows.Scan(
				&ev.EventID,
				&ev.TenantID,
				&ev.IdempotencyKey,
				&ev.EventType,
				&payloadStr,
				&createdAt,
				&ev.MaxRetries,
			); err != nil {
				rows.Close()
				_ = tx.Rollback()
				return nil, err
			}
			ev.Payload = json.RawMessage(payloadStr)
			ev.ReceivedAt = createdAt.UnixMilli()
			events = append(events, &ev)
		}
		if err := rows.Err(); err != nil {
			rows.Close()
			_ = tx.Rollback()
			return nil, err
		}
		rows.Close()
		_ = tx.Commit()
	}

	return events, nil
}
