// Package ingest accepts call-completion webhooks and processes them.
package ingest

import (
	"context"
	"encoding/json"
	"log/slog"
	"time"

	"github.com/redis/go-redis/v9"

	"github.com/convin/webhook-ingest/internal/stats"
	"github.com/convin/webhook-ingest/internal/store"
)

// recordingWork stands in for downloading and transcoding a recording.
const recordingWork = 50 * time.Millisecond

// Service ingests webhook deliveries.
type Service struct {
	store *store.Store
	cache *stats.Cache
	rdb   *redis.Client
	log   *slog.Logger
}

// New builds a Service.
func New(s *store.Store, c *stats.Cache, rdb *redis.Client, log *slog.Logger) *Service {
	return &Service{store: s, cache: c, rdb: rdb, log: log}
}

// Stats returns the cached totals for an account.
func (s *Service) Stats(accountID string) stats.AccountStats {
	return s.cache.Get(accountID)
}

// WarmCache restores the in-memory view from its durable source after a
// restart. New accepted events are added only after their transaction commits.
func (s *Service) WarmCache(ctx context.Context) error {
	durable, err := s.store.AllAccountStats(ctx)
	if err != nil {
		return err
	}
	snapshot := make(map[string]stats.AccountStats, len(durable))
	for accountID, st := range durable {
		snapshot[accountID] = stats.AccountStats{CallCount: st.CallCount, TotalDurationSec: st.TotalDurationSec}
	}
	s.cache.Replace(snapshot)
	return nil
}

// ResumeRecordings retries recording work that was in progress when the
// process stopped. Calls are only marked processed after the work succeeds.
func (s *Service) ResumeRecordings(ctx context.Context) error {
	recordings, err := s.store.PendingRecordings(ctx)
	if err != nil {
		return err
	}
	for _, rec := range recordings {
		s.startRecording(rec)
	}
	return nil
}

// Ingest stores a delivery and kicks off processing. Processing runs
// asynchronously so the provider gets a fast acknowledgement.
func (s *Service) Ingest(ctx context.Context, evt Event) error {
	payload, err := json.Marshal(evt)
	if err != nil {
		return err
	}

	rec := store.Event{
		EventID:      evt.EventID,
		CallID:       evt.CallID,
		AccountID:    evt.AccountID,
		Status:       evt.Status,
		DurationSec:  evt.DurationSec,
		RecordingURL: evt.RecordingURL,
		OccurredAt:   evt.OccurredAt,
		Payload:      payload,
	}
	inserted, err := s.store.Ingest(ctx, rec)
	if err != nil {
		return err
	}
	if !inserted {
		s.log.Info("duplicate delivery ignored", "event_id", evt.EventID)
		return nil
	}
	s.cache.Record(rec.AccountID, rec.DurationSec)

	// Recordings are slow to fetch, so that part does not block the provider.
	if rec.RecordingURL != "" {
		s.startRecording(rec)
	}

	return nil
}

func (s *Service) startRecording(rec store.Event) {
	go func() {
		if err := s.processRecording(context.Background(), rec); err != nil {
			s.log.Error("process recording", "call_id", rec.CallID, "err", err)
		}
	}()
}

// processRecording downloads and transcodes the call recording, then marks
// the call as done.
func (s *Service) processRecording(ctx context.Context, rec store.Event) error {
	time.Sleep(recordingWork)
	return s.store.MarkRecordingProcessed(ctx, rec.CallID)
}
