// Command payment-load sends synthetic payments and measures the Kafka round trip.
package main

import (
	"context"
	"crypto/rand"
	"encoding/json"
	"flag"
	"fmt"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/pos-term/payment-processor/internal/consumer"
)

const (
	inputTopic   = consumer.DefaultInputTopic
	resultsTopic = consumer.DefaultResultsTopic
	dlqTopic     = consumer.DefaultDLQTopic
	group        = consumer.DefaultGroup
	partitions   = 3
	samplePeriod = 200 * time.Millisecond
)

type options struct {
	brokers   string
	instances int
	terminals int
	payments  int
	rate      int
	timeout   time.Duration
}

func main() {
	var cfg options
	flag.StringVar(&cfg.brokers, "brokers", "127.0.0.1:19094", "comma-separated brokers of the isolated benchmark stack")
	flag.IntVar(&cfg.instances, "instances", 1, "expected number of ready processors (1 or 3)")
	flag.IntVar(&cfg.terminals, "terminals", 30, "number of terminals, a positive multiple of 3")
	flag.IntVar(&cfg.payments, "payments", 3000, "number of unique payments")
	flag.IntVar(&cfg.rate, "rate", 300, "target submissions per second")
	flag.DurationVar(&cfg.timeout, "timeout", 3*time.Minute, "time limit for readiness, publication and drain")
	flag.Parse()

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	if err := run(ctx, cfg); err != nil {
		fmt.Fprintln(os.Stderr, "payment-load:", err)
		os.Exit(1)
	}
}

func run(ctx context.Context, cfg options) error {
	if cfg.instances != 1 && cfg.instances != partitions {
		return fmt.Errorf("-instances must be 1 or %d", partitions)
	}
	if cfg.terminals < partitions || cfg.terminals%partitions != 0 || cfg.payments < cfg.terminals ||
		cfg.rate < 1 || cfg.timeout <= 0 {
		return fmt.Errorf("provide a positive rate and timeout, and at least one payment per terminal (terminals must be a positive multiple of 3)")
	}
	for _, broker := range strings.Split(cfg.brokers, ",") {
		if strings.TrimSpace(broker) == "" {
			return fmt.Errorf("-brokers must contain nonempty addresses")
		}
	}
	producer, err := kgo.NewClient(
		kgo.SeedBrokers(strings.Split(cfg.brokers, ",")...),
		kgo.RequiredAcks(kgo.AllISRAcks()),
		kgo.RecordPartitioner(kgo.StickyKeyPartitioner(nil)),
		kgo.RecordDeliveryTimeout(15*time.Second),
	)
	if err != nil {
		return err
	}
	defer producer.Close()
	ctx, cancel := context.WithTimeout(ctx, cfg.timeout)
	defer cancel()
	admin := kadm.NewClient(producer)
	if err := waitUntilReady(ctx, admin, cfg.instances); err != nil {
		return err
	}
	baseline, err := topicEnds(ctx, admin)
	if err != nil {
		return err
	}
	reader, err := kgo.NewClient(
		kgo.SeedBrokers(strings.Split(cfg.brokers, ",")...),
		kgo.ConsumePartitions(map[string]map[int32]kgo.Offset{
			resultsTopic: {0: kgo.NewOffset().At(baseline[resultsTopic][0].Offset)},
		}),
	)
	if err != nil {
		return err
	}
	defer reader.Close()
	prefix := "load-" + strings.ToLower(rand.Text()) + "-"
	result, err := measure(ctx, admin, producer, reader, baseline, prefix, cfg)
	if err != nil {
		return err
	}
	if dsn := os.Getenv("LOAD_POSTGRES_DSN"); dsn != "" {
		result.Database, err = verifyDatabase(ctx, dsn, prefix)
		if err != nil {
			return err
		}
	}
	enc := json.NewEncoder(os.Stdout)
	enc.SetIndent("", "  ")
	if err := enc.Encode(result); err != nil {
		return err
	}
	return result.validate(cfg.payments)
}

func waitUntilReady(ctx context.Context, admin *kadm.Client, instances int) error {
	ticker := time.NewTicker(samplePeriod)
	defer ticker.Stop()
	for {
		lag, err := readLag(ctx, admin, instances)
		if err == nil && lag == 0 {
			return nil
		}
		select {
		case <-ctx.Done():
			return fmt.Errorf("waiting for %d active processors and an empty input backlog (last lag %d, last error %v): %w", instances, lag, err, ctx.Err())
		case <-ticker.C:
		}
	}
}

func readLag(ctx context.Context, admin *kadm.Client, instances int) (int64, error) {
	groups, err := admin.Lag(ctx, group)
	if err != nil {
		return 0, err
	}
	g := groups[group]
	if err := g.Error(); err != nil {
		return 0, err
	}
	assigned := g.Lag[inputTopic]
	if g.State != "Stable" || len(g.Members) != instances || len(assigned) != partitions {
		return 0, fmt.Errorf("group %s: state %q, %d members, %d assigned input partitions", group, g.State, len(g.Members), len(assigned))
	}
	members := make(map[string]bool, instances)
	var total int64
	for _, item := range assigned {
		if item.Err != nil {
			return 0, item.Err
		}
		if item.Lag < 0 || item.Member == nil {
			return 0, fmt.Errorf("no valid lag for assigned partition %d", item.Partition)
		}
		total += item.Lag
		members[item.Member.MemberID] = true
	}
	if len(members) != instances {
		return 0, fmt.Errorf("only %d of %d processors have an input partition", len(members), instances)
	}
	return total, nil
}

func topicEnds(ctx context.Context, admin *kadm.Client) (kadm.ListedOffsets, error) {
	ends, err := admin.ListEndOffsets(ctx, inputTopic, resultsTopic, dlqTopic)
	if err != nil {
		return nil, err
	}
	if err := ends.Error(); err != nil {
		return nil, err
	}
	for topic, count := range map[string]int{inputTopic: partitions, resultsTopic: 1, dlqTopic: 1} {
		if len(ends[topic]) != count {
			return nil, fmt.Errorf("topic %s must have %d partitions", topic, count)
		}
		for partition := range int32(count) {
			if off, ok := ends[topic][partition]; !ok || off.Offset < 0 {
				return nil, fmt.Errorf("missing end offset for %s partition %d", topic, partition)
			}
		}
	}
	return ends, nil
}
