package interaction

import (
	"context"
	"math"
	"time"

	inbox "github.com/99xiangqin/dating-shared/gen/dating/inbox/v1"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func (s *Server) ListDeliveries(ctx context.Context, r *inbox.ListDeliveriesRequest) (*inbox.ListDeliveriesResponse, error) {
	actor, err := s.caller(ctx)
	if err != nil {
		return nil, err
	}
	device := r.GetDeviceId()
	if !requestKeyPattern.MatchString(device) {
		return nil, status.Error(codes.InvalidArgument, "invalid device ID")
	}
	if s.store == nil {
		return nil, status.Error(codes.Unavailable, "chat delivery storage unavailable")
	}
	after, err := s.store.Acked(ctx, actor, device)
	if err != nil {
		return nil, storageError(ctx, err)
	}
	limit := pageSize(r.GetLimit())
	result := &inbox.ListDeliveriesResponse{}
	authorized := make(map[string]bool)
	for {
		page, err := s.store.Deliveries(ctx, actor, after, limit)
		if err != nil {
			return nil, storageError(ctx, err)
		}
		// We can advance past a hidden prefix. Once a visible frame has been
		// returned, only a device acknowledgement may advance the cursor.
		skip := after
		for _, item := range page {
			conversation := item.Message.GetConversationId()
			allowed, known := authorized[conversation]
			if !known {
				_, err := authorizedPair(s.db.QueryRowContext(ctx, pairColumns+" WHERE conversation_id = ?", conversation), actor)
				if err != nil && status.Code(err) != codes.NotFound {
					return nil, storageError(ctx, err)
				}
				allowed = err == nil
				authorized[conversation] = allowed
			}
			if allowed {
				result.Deliveries = append(result.Deliveries, &inbox.Delivery{Sequence: item.Cursor, ConversationId: conversation, Message: item.Message})
			} else if len(result.Deliveries) == 0 {
				skip = item.Cursor
			}
		}
		if skip > after {
			if err := s.store.Ack(ctx, actor, device, skip); err != nil {
				return nil, storageError(ctx, err)
			}
		}
		if len(result.Deliveries) > 0 || len(page) < limit {
			return result, nil
		}
		after = skip
	}
}

func (s *Server) AckDelivery(ctx context.Context, r *inbox.AckDeliveryRequest) (*inbox.AckDeliveryResponse, error) {
	actor, err := s.caller(ctx)
	if err != nil {
		return nil, err
	}
	device, cursor := r.GetDeviceId(), r.GetDeliverySequence()
	if !requestKeyPattern.MatchString(device) || cursor == 0 || cursor > math.MaxInt64 {
		return nil, status.Error(codes.InvalidArgument, "invalid delivery acknowledgement")
	}
	if s.store == nil {
		return nil, status.Error(codes.Unavailable, "chat delivery storage unavailable")
	}
	after, err := s.store.Acked(ctx, actor, device)
	if err != nil {
		return nil, storageError(ctx, err)
	}
	if cursor <= after {
		return &inbox.AckDeliveryResponse{DeliverySequence: after}, nil
	}
	page, err := s.store.Deliveries(ctx, actor, after, pageSize(math.MaxUint32))
	if err != nil {
		return nil, storageError(ctx, err)
	}
	confirmed := false
	for _, item := range page {
		if item.Cursor == cursor {
			confirmed = true
			break
		}
	}
	if !confirmed {
		return nil, status.Error(codes.InvalidArgument, "unknown delivery cursor")
	}
	type receipt struct {
		conversation, sender string
	}
	receipts := make(map[receipt]uint64)
	for _, item := range page {
		if item.Cursor > cursor {
			break
		}
		message := item.Message
		if message.GetSenderUserId() != actor {
			key := receipt{message.GetConversationId(), message.GetSenderUserId()}
			receipts[key] = max(receipts[key], message.GetSequence())
		}
	}
	for key, seq := range receipts {
		_, err := authorizedPair(s.db.QueryRowContext(ctx, pairColumns+" WHERE conversation_id = ?", key.conversation), actor)
		if status.Code(err) == codes.NotFound {
			delete(receipts, key)
			continue
		}
		if err != nil {
			return nil, storageError(ctx, err)
		}
		if err := s.store.MarkPeerDelivered(ctx, key.sender, key.conversation, seq); err != nil {
			return nil, storageError(ctx, err)
		}
	}
	if err := s.store.Ack(ctx, actor, device, cursor); err != nil {
		return nil, storageError(ctx, err)
	}
	for key := range receipts {
		s.announceConversation(key.conversation, key.sender)
	}
	return &inbox.AckDeliveryResponse{DeliverySequence: cursor}, nil
}

func (s *Server) announceConversation(conversation string, users ...string) {
	if s.chat == nil || conversation == "" {
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), 500*time.Millisecond)
	defer cancel()
	for _, user := range users {
		_ = s.chat.redis.Publish(ctx, "dating:inbox:"+user, conversation).Err()
	}
}
