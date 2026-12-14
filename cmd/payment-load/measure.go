package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/pos-term/payment-processor/internal/processor"
)

type timing struct {
	P50 float64 `json:"p50"`
	P95 float64 `json:"p95"`
	P99 float64 `json:"p99"`
}

type databaseCounts struct {
	Transactions int `json:"transactions"`
	Decisions    int `json:"decisions"`
	Published    int `json:"published"`
	Success      int `json:"success"`
	Failed       int `json:"failed"`
}

type report struct {
	RunPrefix           string          `json:"run_prefix"`
	StartedAt           time.Time       `json:"started_at"`
	Instances           int             `json:"instances"`
	Terminals           int             `json:"terminals"`
	TargetTPS           int             `json:"target_tps"`
	Acknowledged        int             `json:"acknowledged"`
	InputByPartition    [partitions]int `json:"input_by_partition"`
	UniqueResults       int             `json:"unique_results"`
	Success             int             `json:"success"`
	Failed              int             `json:"failed"`
	Missing             int             `json:"missing"`
	Duplicates          int             `json:"duplicate_results"`
	Unexpected          int             `json:"unexpected_results"`
	Invalid             int             `json:"invalid_results"`
	DeadLetters         int64           `json:"dead_letters"`
	PublishSeconds      float64         `json:"publish_seconds"`
	CompletionSeconds   float64         `json:"completion_seconds"`
	PublishTPS          float64         `json:"publish_tps"`
	CompletedTPS        float64         `json:"completed_tps"`
	AfterPublishSeconds float64         `json:"after_publish_seconds"`
	LatencyMS           timing          `json:"latency_ms"`
	LagSamples          int             `json:"lag_samples"`
	PeakLag             int64           `json:"peak_lag"`
	FinalLag            int64           `json:"final_lag"`
	Database            *databaseCounts `json:"database,omitempty"`
}

type observation struct {
	record *kgo.Record
	at     time.Time
}

func measure(ctx context.Context, admin *kadm.Client, producer, reader *kgo.Client, baseline kadm.ListedOffsets, prefix string, cfg options) (report, error) {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	published := make(chan publication, 1)
	go func() { published <- publish(ctx, producer, prefix, cfg) }()
	out := report{RunPrefix: prefix, Instances: cfg.instances, Terminals: cfg.terminals, TargetTPS: cfg.rate}
	received := make([]observation, 0, cfg.payments)
	nextOffset := baseline[resultsTopic][0].Offset
	var sent publication
	var final kadm.ListedOffsets
	var nextSample time.Time
	for {
		if err := ctx.Err(); err != nil {
			return report{}, fmt.Errorf("waiting for input and results to drain (observed %d results, last lag %d): %w", len(received), out.FinalLag, err)
		}
		select {
		case sent = <-published:
			if sent.err != nil {
				return report{}, sent.err
			}
		default:
		}
		if final == nil && !time.Now().Before(nextSample) {
			lag, err := readLag(ctx, admin, cfg.instances)
			if err != nil {
				return report{}, fmt.Errorf("sample input lag: %w", err)
			}
			out.LagSamples++
			out.PeakLag = max(out.PeakLag, lag)
			out.FinalLag = lag
			nextSample = time.Now().Add(samplePeriod)
			if !sent.lastAck.IsZero() && lag == 0 {
				final, err = topicEnds(ctx, admin)
				if err != nil {
					return report{}, err
				}
			}
		}
		if final != nil && nextOffset >= final[resultsTopic][0].Offset {
			break
		}
		pollCtx, stop := context.WithTimeout(ctx, 50*time.Millisecond)
		fetches := reader.PollFetches(pollCtx)
		stop()
		if err := fetches.Err(); err != nil && !errors.Is(err, context.DeadlineExceeded) {
			return report{}, fmt.Errorf("read payment results: %w", err)
		}
		now := time.Now()
		fetches.EachRecord(func(record *kgo.Record) {
			received = append(received, observation{record: record, at: now})
			nextOffset = record.Offset + 1
		})
	}
	for partition := range int32(partitions) {
		out.InputByPartition[partition] = int(final[inputTopic][partition].Offset - baseline[inputTopic][partition].Offset)
	}
	out.DeadLetters = final[dlqTopic][0].Offset - baseline[dlqTopic][0].Offset
	out.summarize(sent, received)
	return out, nil
}

type resultMessage struct {
	SchemaVersion int     `json:"schema_version"`
	ID            string  `json:"transaction_id"`
	Terminal      string  `json:"terminal_id"`
	Status        string  `json:"status"`
	Reason        *string `json:"reason"`
	ProcessedAt   string  `json:"processed_at"`
}

func (msg resultMessage) matches(original submission, record *kgo.Record) bool {
	if msg.SchemaVersion != processor.SchemaVersion || msg.Terminal != original.Terminal || string(record.Key) != msg.Terminal {
		return false
	}
	if _, err := time.Parse(kafkaTime, msg.ProcessedAt); err != nil {
		return false
	}
	for _, header := range record.Headers {
		if header.Key == "event_type" && string(header.Value) == "transaction.processed" {
			if original.Amount > paymentLimit {
				return msg.Status == "failed" && msg.Reason != nil && *msg.Reason == "LIMIT_EXCEEDED"
			}
			return msg.Status == "success" && msg.Reason == nil
		}
	}
	return false
}

func (out *report) summarize(sent publication, received []observation) {
	out.StartedAt = sent.first.UTC()
	out.Acknowledged = len(sent.sent)
	out.PublishSeconds = sent.lastAck.Sub(sent.first).Seconds()
	out.PublishTPS = float64(out.Acknowledged) / out.PublishSeconds
	seen := make(map[string]bool, len(sent.sent))
	latencies := make([]time.Duration, 0, len(sent.sent))
	var lastResult time.Time
	for _, item := range received {
		var msg resultMessage
		if err := json.Unmarshal(item.record.Value, &msg); err != nil {
			out.Invalid++
			continue
		}
		original, ok := sent.sent[msg.ID]
		if !ok {
			out.Unexpected++
			continue
		}
		valid := msg.matches(original, item.record)
		if !valid {
			out.Invalid++
		}
		if seen[msg.ID] {
			out.Duplicates++
			continue
		}
		seen[msg.ID] = true
		if valid {
			if msg.Status == "success" {
				out.Success++
			} else {
				out.Failed++
			}
		}
		latencies = append(latencies, item.at.Sub(original.sentAt))
		lastResult = item.at
	}
	out.UniqueResults = len(seen)
	out.Missing = out.Acknowledged - out.UniqueResults
	if len(latencies) > 0 {
		slices.Sort(latencies)
		percentile := func(p int) float64 {
			rank := (p*len(latencies) + 99) / 100
			return float64(latencies[rank-1]) / float64(time.Millisecond)
		}
		out.LatencyMS = timing{P50: percentile(50), P95: percentile(95), P99: percentile(99)}
		out.CompletionSeconds = lastResult.Sub(sent.first).Seconds()
		out.CompletedTPS = float64(out.UniqueResults) / out.CompletionSeconds
		out.AfterPublishSeconds = max(0, lastResult.Sub(sent.lastAck).Seconds())
	}
}

func (out report) validate(count int) error {
	var input int
	for _, size := range out.InputByPartition {
		input += size
		if size < count/partitions || size > (count+partitions-1)/partitions {
			return fmt.Errorf("unexpected partition distribution: %v", out.InputByPartition)
		}
	}
	if out.Acknowledged != count || input != count || out.UniqueResults != count || out.Failed != count/10 ||
		out.Success != count-count/10 || out.Duplicates+out.Unexpected+out.Invalid != 0 ||
		out.DeadLetters != 0 || out.FinalLag != 0 {
		return fmt.Errorf("payment reconciliation failed; see JSON counters")
	}
	if db := out.Database; db != nil && (db.Transactions != count || db.Decisions != count ||
		db.Published != count || db.Success != out.Success || db.Failed != out.Failed) {
		return fmt.Errorf("PostgreSQL reconciliation failed; see JSON counters")
	}
	return nil
}

func verifyDatabase(ctx context.Context, dsn, prefix string) (*databaseCounts, error) {
	conn, err := pgx.Connect(ctx, dsn)
	if err != nil {
		return nil, fmt.Errorf("connect to benchmark PostgreSQL: %w", err)
	}
	defer conn.Close(ctx)
	var counts databaseCounts
	err = conn.QueryRow(ctx, `
		SELECT count(*), count(r.transaction_id), count(r.published_at),
			count(*) FILTER (WHERE r.status = 'success'),
			count(*) FILTER (WHERE r.status = 'failed' AND r.reason = 'LIMIT_EXCEEDED')
		FROM transactions t
		LEFT JOIN transaction_results r USING (transaction_id)
		WHERE left(t.terminal_id, length($1::text)) = $1`, prefix).
		Scan(&counts.Transactions, &counts.Decisions, &counts.Published, &counts.Success, &counts.Failed)
	if err != nil {
		return nil, fmt.Errorf("check persisted payments: %w", err)
	}
	return &counts, nil
}
