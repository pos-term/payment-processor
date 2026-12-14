package main

import (
	"context"
	"crypto/rand"
	"encoding/binary"
	"encoding/json"
	"fmt"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/pos-term/payment-processor/internal/processor"
)

const (
	paymentLimit = 10_000_000 // Default processor configuration.
	kafkaTime    = "2006-01-02T15:04:05.000Z"
)

type payment struct {
	SchemaVersion int    `json:"schema_version"`
	ID            string `json:"transaction_id"`
	Terminal      string `json:"terminal_id"`
	Amount        int64  `json:"amount_minor"`
	Currency      string `json:"currency"`
	CreatedAt     string `json:"created_at"`
	Seq           int    `json:"seq"`
}

type submission struct {
	payment
	sentAt time.Time
}

type publication struct {
	sent    map[string]submission
	first   time.Time
	lastAck time.Time
	err     error
}

// Keep terminal IDs as Kafka keys while assigning the same number to each partition.
func terminalIDs(prefix string, count int) []string {
	partitioner := kgo.StickyKeyPartitioner(nil).ForTopic(inputTopic)
	var byPartition [partitions][]string
	for candidate, assigned := 0, 0; assigned < count; candidate++ {
		id := fmt.Sprintf("%s%03d", prefix, candidate)
		part := partitioner.Partition(&kgo.Record{Key: []byte(id)}, partitions)
		if len(byPartition[part]) < count/partitions {
			byPartition[part] = append(byPartition[part], id)
			assigned++
		}
	}
	ids := make([]string, 0, count)
	for slot := range count / partitions {
		for _, bucket := range byPartition {
			ids = append(ids, bucket[slot])
		}
	}
	return ids
}

func paymentID(now time.Time) string {
	var id [16]byte
	binary.BigEndian.PutUint64(id[:8], uint64(now.UnixMilli())<<16)
	rand.Read(id[6:])
	id[6] = 0x70 | id[6]&0x0f
	id[8] = 0x80 | id[8]&0x3f
	return fmt.Sprintf("%x-%x-%x-%x-%x", id[:4], id[4:6], id[6:8], id[8:10], id[10:])
}

func publish(ctx context.Context, client *kgo.Client, prefix string, cfg options) publication {
	ids := terminalIDs(prefix, cfg.terminals)
	out := publication{sent: make(map[string]submission, cfg.payments), first: time.Now()}
	// Submit batches about 10 ms apart to avoid using timer resolution as a TPS limit.
	batchSize := max(1, cfg.rate/100)
	for first := 0; first < cfg.payments; first += batchSize {
		scheduled := out.first.Add(time.Duration(float64(first) / float64(cfg.rate) * float64(time.Second)))
		timer := time.NewTimer(time.Until(scheduled))
		select {
		case <-ctx.Done():
			timer.Stop()
			out.err = ctx.Err()
			return out
		case <-timer.C:
		}
		last := min(first+batchSize, cfg.payments)
		records := make([]*kgo.Record, 0, last-first)
		now := time.Now()
		for index := first; index < last; index++ {
			amount := int64(10_000 + index%5_000)
			if index%10 == 9 {
				amount = paymentLimit + 1
			}
			msg := payment{
				SchemaVersion: processor.SchemaVersion,
				ID:            paymentID(now),
				Terminal:      ids[index%len(ids)],
				Amount:        amount,
				Currency:      "RUB",
				CreatedAt:     now.UTC().Format(kafkaTime),
				Seq:           index/len(ids) + 1,
			}
			value, err := json.Marshal(msg)
			if err != nil {
				out.err = err
				return out
			}
			out.sent[msg.ID] = submission{payment: msg, sentAt: now}
			records = append(records, &kgo.Record{
				Topic: inputTopic,
				Key:   []byte(msg.Terminal),
				Value: value,
				Headers: []kgo.RecordHeader{
					{Key: "event_type", Value: []byte("transaction.submitted")},
					{Key: "trace_id", Value: []byte(msg.ID)},
				},
			})
		}
		if err := client.ProduceSync(ctx, records...).FirstErr(); err != nil {
			out.err = fmt.Errorf("publish batch beginning at payment %d: %w", first+1, err)
			return out
		}
		out.lastAck = time.Now()
	}
	return out
}
