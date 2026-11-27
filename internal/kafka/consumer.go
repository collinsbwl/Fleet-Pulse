package kafka

import (
	"context"
	"errors"
	"fmt"

	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kgo"
)

// Consumer reads records from one topic as a member of a consumer group.
// Offsets are committed by the caller, only after the records have been
// handled, so a crash replays records instead of losing them (at-least-once).
type Consumer struct {
	client *kgo.Client
	admin  *kadm.Client
	group  string
	topic  string
}

// NewConsumer joins the group and checks the brokers are reachable. A new group
// starts from the oldest retained record, so nothing already in the topic is
// skipped. extra options are applied last and can override the defaults.
func NewConsumer(ctx context.Context, brokers []string, group, topic string, extra ...kgo.Opt) (*Consumer, error) {
	opts := []kgo.Opt{
		kgo.SeedBrokers(brokers...),
		kgo.ConsumerGroup(group),
		kgo.ConsumeTopics(topic),
		kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()),
		kgo.DisableAutoCommit(),
	}
	opts = append(opts, extra...)

	client, err := kgo.NewClient(opts...)
	if err != nil {
		return nil, fmt.Errorf("creating kafka client: %w", err)
	}
	if err := client.Ping(ctx); err != nil {
		client.Close()
		return nil, fmt.Errorf("reaching kafka brokers %v: %w", brokers, err)
	}
	return &Consumer{client: client, admin: kadm.NewClient(client), group: group, topic: topic}, nil
}

// Poll waits for records and returns at most max of them.
//
// It returns ctx's error when ctx ends before any record arrives and
// kgo.ErrClientClosed after Close. Other fetch problems (a partition leader
// moving, a broker restarting) are usually temporary, so Poll may return
// records and a non-nil error together: log the error and keep going.
//
// Records that come back are always returned, even if ctx expired a moment
// later. The client has already handed them over and counts them as consumed,
// so discarding them would lose them.
func (c *Consumer) Poll(ctx context.Context, max int) ([]*kgo.Record, error) {
	return resolve(c.client.PollRecords(ctx, max), ctx.Err())
}

// resolve turns a poll result into records plus an error. ctxErr is the poll
// context's error as seen after the poll returned.
func resolve(fetches kgo.Fetches, ctxErr error) ([]*kgo.Record, error) {
	if fetches.IsClientClosed() {
		return nil, kgo.ErrClientClosed
	}
	recs := fetches.Records()
	if len(recs) == 0 && ctxErr != nil {
		return nil, ctxErr
	}

	var errs []error
	fetches.EachError(func(topic string, partition int32, err error) {
		errs = append(errs, fmt.Errorf("fetching %s/%d: %w", topic, partition, err))
	})
	return recs, errors.Join(errs...)
}

// Commit records that everything up to and including recs has been handled.
func (c *Consumer) Commit(ctx context.Context, recs []*kgo.Record) error {
	if len(recs) == 0 {
		return nil
	}
	if err := c.client.CommitRecords(ctx, recs...); err != nil {
		return fmt.Errorf("committing offsets: %w", err)
	}
	return nil
}

// Ping reports whether a broker answers. The server's readiness check uses it.
func (c *Consumer) Ping(ctx context.Context) error {
	if err := c.client.Ping(ctx); err != nil {
		return fmt.Errorf("pinging kafka brokers: %w", err)
	}
	return nil
}

// Lag returns, for each partition of the topic, how many records the group has
// not yet committed. It asks the brokers each time, so it still moves while the
// pipeline is stuck and isn't polling. Partitions whose offsets could not be
// read are left out and reported in the error.
func (c *Consumer) Lag(ctx context.Context) (map[int32]int64, error) {
	described, err := c.admin.Lag(ctx, c.group)
	if err != nil {
		return nil, fmt.Errorf("looking up lag for group %s: %w", c.group, err)
	}
	g, ok := described[c.group]
	if !ok {
		return nil, fmt.Errorf("looking up lag for group %s: group not described", c.group)
	}
	if err := g.Error(); err != nil {
		return nil, fmt.Errorf("looking up lag for group %s: %w", c.group, err)
	}

	lags := make(map[int32]int64, len(g.Lag[c.topic]))
	var errs []error
	for p, l := range g.Lag[c.topic] {
		if l.Err != nil {
			errs = append(errs, fmt.Errorf("partition %d: %w", p, l.Err))
			continue
		}
		lags[p] = l.Lag
	}
	if err := errors.Join(errs...); err != nil {
		return lags, fmt.Errorf("looking up lag for group %s: %w", c.group, err)
	}
	return lags, nil
}

// Close leaves the group, so its partitions move to another member quickly.
func (c *Consumer) Close() {
	c.client.Close()
}
