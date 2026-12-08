// Package kafka adapts the franz-go client (github.com/twmb/franz-go) to the transport-neutral
// interfaces in internal/platform/events. Keeping the client behind these small adapters means
// the outbox publisher and the consumer runner are unit-tested without a broker.
package kafka

import (
	"context"
	"errors"
	"fmt"
	"strconv"
	"time"

	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"

	"realtime-chat/backend/internal/platform/events"
)

func toHeaders(h map[string]string) []kgo.RecordHeader {
	out := make([]kgo.RecordHeader, 0, len(h))
	for k, v := range h {
		out = append(out, kgo.RecordHeader{Key: k, Value: []byte(v)})
	}
	return out
}

func fromHeaders(h []kgo.RecordHeader) map[string]string {
	out := make(map[string]string, len(h))
	for _, x := range h {
		out[x.Key] = string(x.Value)
	}
	return out
}

// classify marks errors that retrying cannot fix (for example "message too large") as
// permanent; everything else (timeouts, leader changes, broker down) is retryable.
func classify(err error) error {
	if err == nil {
		return nil
	}
	var ke *kerr.Error
	if errors.As(err, &ke) && !ke.Retriable {
		return events.Permanent(err)
	}
	return err
}

// ---- producer --------------------------------------------------------------------------------

// Producer writes records with acks=all and the idempotent producer (franz-go's default when
// all in-sync replicas must acknowledge), so broker-side retries do not create duplicates.
type Producer struct{ cl *kgo.Client }

// NewProducer connects lazily; the first produce establishes the connection.
func NewProducer(brokers []string, clientID string) (*Producer, error) {
	cl, err := kgo.NewClient(
		kgo.SeedBrokers(brokers...),
		kgo.ClientID(clientID),
		kgo.RequiredAcks(kgo.AllISRAcks()),
		kgo.RecordDeliveryTimeout(20*time.Second),
	)
	if err != nil {
		return nil, fmt.Errorf("create kafka producer: %w", err)
	}
	return &Producer{cl: cl}, nil
}

// Produce implements events.Producer. Results are returned in the order of recs.
func (p *Producer) Produce(ctx context.Context, recs []events.Record) []error {
	krecs := make([]*kgo.Record, len(recs))
	for i, r := range recs {
		krecs[i] = &kgo.Record{Topic: r.Topic, Key: []byte(r.Key), Value: r.Value, Headers: toHeaders(r.Headers)}
	}
	// ProduceSync reports results in completion order, so map them back by record identity.
	byRecord := make(map[*kgo.Record]error, len(recs))
	for _, res := range p.cl.ProduceSync(ctx, krecs...) {
		byRecord[res.Record] = res.Err
	}
	errs := make([]error, len(recs))
	for i, kr := range krecs {
		if err, ok := byRecord[kr]; ok {
			errs[i] = classify(err)
		} else {
			errs[i] = errors.New("no produce result for record")
		}
	}
	return errs
}

func truncate(s string, n int) string {
	if len(s) <= n {
		return s
	}
	return s[:n]
}

// DeadLetter implements events.DeadLetterer: it copies the original record, unchanged, to the
// dead-letter topic with headers that explain why and where it came from.
func (p *Producer) DeadLetter(ctx context.Context, dlqTopic string, rec events.Record, cause error, attempts int) error {
	h := make(map[string]string, len(rec.Headers)+6)
	for k, v := range rec.Headers {
		h[k] = v
	}
	h["dlq_error"] = truncate(cause.Error(), 500)
	h["dlq_attempts"] = strconv.Itoa(attempts)
	h["dlq_source_topic"] = rec.Topic
	h["dlq_source_partition"] = strconv.Itoa(int(rec.Partition))
	h["dlq_source_offset"] = strconv.FormatInt(rec.Offset, 10)
	h["dlq_failed_at"] = time.Now().UTC().Format(time.RFC3339)
	key := rec.Key
	if key == "" {
		key = "unknown"
	}
	return p.Produce(ctx, []events.Record{{Topic: dlqTopic, Key: key, Value: rec.Value, Headers: h}})[0]
}

// Close flushes and closes the client.
func (p *Producer) Close() { p.cl.Close() }

var (
	_ events.Producer     = (*Producer)(nil)
	_ events.DeadLetterer = (*Producer)(nil)
)

// ---- consumer --------------------------------------------------------------------------------

// Consumer reads as a member of a consumer group with automatic commits disabled: the runner
// commits explicitly, after processing (at-least-once).
type Consumer struct{ cl *kgo.Client }

// NewConsumer joins group and subscribes to topics. A group with no committed offsets starts at
// the beginning of each partition.
func NewConsumer(brokers []string, group string, topics []string, clientID string) (*Consumer, error) {
	cl, err := kgo.NewClient(
		kgo.SeedBrokers(brokers...),
		kgo.ClientID(clientID),
		kgo.ConsumerGroup(group),
		kgo.ConsumeTopics(topics...),
		kgo.DisableAutoCommit(),
		kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()),
	)
	if err != nil {
		return nil, fmt.Errorf("create kafka consumer: %w", err)
	}
	return &Consumer{cl: cl}, nil
}

// Poll implements events.Fetcher. Fetch errors are returned only when no records came with them;
// the client retries transient problems (leader changes, reconnects) internally.
func (c *Consumer) Poll(ctx context.Context) ([]events.Record, error) {
	fetches := c.cl.PollFetches(ctx)
	if fetches.IsClientClosed() {
		return nil, errors.New("kafka client closed")
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	var out []events.Record
	fetches.EachRecord(func(r *kgo.Record) {
		out = append(out, events.Record{
			Topic: r.Topic, Key: string(r.Key), Value: r.Value, Headers: fromHeaders(r.Headers),
			Partition: r.Partition, Offset: r.Offset, Raw: r,
		})
	})
	if len(out) == 0 {
		if errs := fetches.Errors(); len(errs) > 0 {
			return nil, fmt.Errorf("fetch %s/%d: %w", errs[0].Topic, errs[0].Partition, errs[0].Err)
		}
	}
	return out, nil
}

// Commit implements events.Fetcher.
func (c *Consumer) Commit(ctx context.Context, recs ...events.Record) error {
	krecs := make([]*kgo.Record, 0, len(recs))
	for _, r := range recs {
		kr, ok := r.Raw.(*kgo.Record)
		if !ok {
			return errors.New("record has no kafka handle")
		}
		krecs = append(krecs, kr)
	}
	return c.cl.CommitRecords(ctx, krecs...)
}

// Close leaves the group and closes the client.
func (c *Consumer) Close() { c.cl.Close() }

var _ events.Fetcher = (*Consumer)(nil)

// ---- administration --------------------------------------------------------------------------

// TopicSet describes topics to create.
type TopicSet struct {
	Topics            []string
	Partitions        int32
	ReplicationFactor int16
	RetentionMS       int64
}

// EnsureTopics creates the topics if they do not exist yet; existing topics are left alone (their
// partition counts are never changed: that would remap keys and break per-key locality).
func EnsureTopics(ctx context.Context, brokers []string, sets ...TopicSet) error {
	cl, err := kgo.NewClient(kgo.SeedBrokers(brokers...))
	if err != nil {
		return fmt.Errorf("create kafka admin client: %w", err)
	}
	defer cl.Close()
	adm := kadm.NewClient(cl)
	for _, set := range sets {
		retention := strconv.FormatInt(set.RetentionMS, 10)
		resp, err := adm.CreateTopics(ctx, set.Partitions, set.ReplicationFactor,
			map[string]*string{"retention.ms": &retention}, set.Topics...)
		if err != nil {
			return fmt.Errorf("create topics: %w", err)
		}
		for _, r := range resp {
			if r.Err != nil && !errors.Is(r.Err, kerr.TopicAlreadyExists) {
				return fmt.Errorf("create topic %s: %w", r.Topic, r.Err)
			}
		}
	}
	return nil
}

// Topics returns the topics the platform produces and their dead-letter companions.
func Topics() (main, dlq []string) {
	main = []string{events.TopicMessageCreated, events.TopicMessageUpdated, events.TopicNotificationRequested}
	for _, t := range main {
		dlq = append(dlq, t+".dlq")
	}
	return main, dlq
}
