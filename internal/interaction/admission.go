package interaction

import (
	"context"
	"errors"
	"os"
	"strconv"
	"sync/atomic"
	"time"

	"github.com/99xiangqin/dating-shared/dependencies"
	"github.com/segmentio/kafka-go"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// Sample broker state outside the send path. Stop admitting new commands if a
// partition is falling too far behind or the sample has gone stale. Consumers
// continue to drain the existing log in either case.
type lagMonitor struct {
	client       *kafka.Client
	maxLag       int64
	healthyUntil atomic.Int64
}

func newAdmission(clients *dependencies.Clients) *lagMonitor {
	limit := int64(1_000_000)
	if setting := os.Getenv("CHAT_MAX_PARTITION_LAG"); setting != "" {
		n, err := strconv.ParseInt(setting, 10, 64)
		if err != nil || n < 1 {
			limit = 0
		} else {
			limit = n
		}
	}
	return &lagMonitor{client: &kafka.Client{Addr: kafka.TCP(clients.Brokers...), Transport: clients.KafkaTransport, Timeout: 3 * time.Second}, maxLag: limit}
}

func (m *lagMonitor) allow() error {
	if time.Now().UnixNano() >= m.healthyUntil.Load() {
		return status.Error(codes.Unavailable, "chat temporarily paused while checking delivery capacity")
	}
	return nil
}
func (m *lagMonitor) run(ctx context.Context) {
	ticker := time.NewTicker(5 * time.Second)
	defer ticker.Stop()
	for {
		sample, cancel := context.WithTimeout(ctx, 4*time.Second)
		err := m.check(sample)
		cancel()
		if err == nil {
			m.healthyUntil.Store(time.Now().Add(12 * time.Second).UnixNano())
		} else {
			m.healthyUntil.Store(0)
		}
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
	}
}
func (m *lagMonitor) check(ctx context.Context) error {
	groups := map[string][]string{"dating-chat-commands-v1": {chatCommandTopic}, "dating-chat-projection-v1": {chatAcceptedTopic, "dating.chat.inbox.v1"}}
	for group, topics := range groups {
		meta, err := m.client.Metadata(ctx, &kafka.MetadataRequest{Topics: topics})
		if err != nil {
			return err
		}
		partitions := make(map[string][]int)
		ranges := make(map[string][]kafka.OffsetRequest)
		for _, t := range meta.Topics {
			if t.Error != nil {
				return t.Error
			}
			for _, p := range t.Partitions {
				if p.Error != nil {
					return p.Error
				}
				partitions[t.Name] = append(partitions[t.Name], p.ID)
				ranges[t.Name] = append(ranges[t.Name], kafka.FirstOffsetOf(p.ID), kafka.LastOffsetOf(p.ID))
			}
		}
		if len(partitions) != len(topics) {
			return errors.New("chat partition metadata incomplete")
		}
		committed, err := m.client.OffsetFetch(ctx, &kafka.OffsetFetchRequest{GroupID: group, Topics: partitions})
		if err != nil {
			return err
		}
		if committed.Error != nil {
			return committed.Error
		}
		bounds, err := m.client.ListOffsets(ctx, &kafka.ListOffsetsRequest{Topics: ranges})
		if err != nil {
			return err
		}
		for _, topic := range topics {
			positions := map[int]int64{}
			for _, offset := range committed.Topics[topic] {
				if offset.Error != nil {
					return offset.Error
				}
				positions[offset.Partition] = max(int64(0), offset.CommittedOffset)
			}
			if len(bounds.Topics[topic]) != len(partitions[topic]) {
				return errors.New("chat partition offsets incomplete")
			}
			for _, partition := range bounds.Topics[topic] {
				if partition.Error != nil {
					return partition.Error
				}
				next, ok := positions[partition.Partition]
				if !ok || next < partition.FirstOffset || partition.LastOffset-next >= m.maxLag {
					return errors.New("chat partition backlog exceeds admission threshold")
				}
			}
		}
	}
	return nil
}
