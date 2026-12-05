package interaction

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/json"
	"errors"
	"log"
	"regexp"
	"sync"
	"time"

	"github.com/99xiangqin/dating-shared/chatstore"
	"github.com/99xiangqin/dating-shared/dependencies"
	common "github.com/99xiangqin/dating-shared/gen/dating/common/v1"
	pb "github.com/99xiangqin/dating-shared/gen/dating/interaction/v1"
	"github.com/redis/go-redis/v9"
	"github.com/segmentio/kafka-go"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"
)

const (
	chatCommandTopic  = "dating.chat.commands.v1"
	chatAcceptedTopic = "dating.chat.accepted.v1"
	chatReplyPrefix   = "dating:chat:reply:"
)

var replyIDPattern = regexp.MustCompile("^[0-9a-f]{64}$")

type chatReply struct {
	ID       string
	Response []byte
	Code     codes.Code
	Error    string
}

type chatPipeline struct {
	nodeID    string
	server    *Server
	redis     redis.UniversalClient
	writer    *kafka.Writer
	admission *lagMonitor
	mu        sync.Mutex
	wait      map[string]chan chatReply
}

// EnableChat attaches the durable chat pipeline to the existing relationship and
// inbox RPCs. The returned function stops consumers before closing the writer.
func (s *Server) EnableChat(ctx context.Context, clients *dependencies.Clients, store *chatstore.Store) (func(), error) {
	if clients.DB == nil || clients.Redis == nil || len(clients.Brokers) == 0 {
		return nil, errors.New("distributed chat requires MySQL, Redis, and Kafka")
	}
	run, cancel := context.WithCancel(ctx)
	chat := &chatPipeline{
		nodeID:    newID(),
		server:    s,
		redis:     clients.Redis,
		admission: newAdmission(clients),
		writer: &kafka.Writer{
			Addr: kafka.TCP(clients.Brokers...), Balancer: &kafka.Hash{},
			RequiredAcks: kafka.RequireAll, BatchTimeout: 5 * time.Millisecond,
			ReadTimeout: 2 * time.Second, WriteTimeout: 2 * time.Second,
			MaxAttempts: 3,
		},
		wait: make(map[string]chan chatReply),
	}
	if clients.KafkaTransport != nil {
		chat.writer.Transport = clients.KafkaTransport
	}
	sub := clients.Redis.Subscribe(run, chatReplyPrefix+chat.nodeID)
	ready, respond := context.WithTimeout(run, 5*time.Second)
	_, err := sub.Receive(ready)
	respond()
	if err != nil {
		cancel()
		_ = sub.Close()
		return nil, errors.New("chat reply subscription unavailable")
	}
	s.store, s.chat = store, chat
	var running sync.WaitGroup
	running.Go(func() { chat.listen(run, sub) })
	running.Go(func() { chat.admission.run(run) })
	for range 4 {
		reader := kafka.NewReader(kafka.ReaderConfig{
			Brokers: clients.Brokers, Dialer: clients.KafkaDialer,
			Topic: chatCommandTopic, GroupID: "dating-chat-commands-v1",
			MinBytes: 1, MaxBytes: 1 << 20, MaxWait: 100 * time.Millisecond, StartOffset: kafka.FirstOffset,
		})
		running.Go(func() {
			defer reader.Close()
			chat.consume(run, reader)
		})
	}
	return func() {
		cancel()
		_ = sub.Close()
		running.Wait()
		_ = chat.writer.Close()
	}, nil
}

func (p *chatPipeline) submit(ctx context.Context, actor string, request *pb.SendMessageRequest) (*pb.SendMessageResponse, error) {
	if err := p.admission.allow(); err != nil {
		return nil, err
	}
	ctx, cancel := context.WithTimeout(ctx, 8*time.Second)
	defer cancel()
	id := p.nodeID + newID()
	reply := make(chan chatReply, 1)
	p.mu.Lock()
	p.wait[id] = reply
	p.mu.Unlock()
	defer func() {
		p.mu.Lock()
		delete(p.wait, id)
		p.mu.Unlock()
	}()
	command := &pb.ChatCommand{ActorId: actor, Request: request, ReplyId: id}
	if err := p.publish(ctx, chatCommandTopic, request.GetConversationId(), command); err != nil {
		return nil, status.Error(codes.Unavailable, "chat command confirmation unavailable")
	}
	select {
	case value := <-reply:
		if value.Code != codes.OK {
			return nil, status.Error(value.Code, value.Error)
		}
		response := new(pb.SendMessageResponse)
		if err := proto.Unmarshal(value.Response, response); err != nil {
			return nil, status.Error(codes.Internal, "invalid chat confirmation")
		}
		return response, nil
	case <-ctx.Done():
		return nil, status.FromContextError(ctx.Err()).Err()
	}
}

func (p *chatPipeline) listen(ctx context.Context, sub *redis.PubSub) {
	for ctx.Err() == nil {
		message, err := sub.ReceiveMessage(ctx)
		if err != nil {
			if !pauseChat(ctx) {
				return
			}
			continue
		}
		var reply chatReply
		if json.Unmarshal([]byte(message.Payload), &reply) != nil {
			continue
		}
		p.mu.Lock()
		waiter := p.wait[reply.ID]
		p.mu.Unlock()
		select {
		case waiter <- reply:
		default:
		}
	}
}

func (p *chatPipeline) publish(ctx context.Context, topic, key string, value proto.Message) error {
	body, err := proto.Marshal(value)
	if err != nil {
		return err
	}
	return p.writer.WriteMessages(ctx, kafka.Message{Topic: topic, Key: []byte(key), Value: body})
}

func (p *chatPipeline) consume(ctx context.Context, reader *kafka.Reader) {
	for ctx.Err() == nil {
		record, err := reader.FetchMessage(ctx)
		if err != nil {
			if !pauseChat(ctx) {
				return
			}
			continue
		}
		for ctx.Err() == nil {
			step, cancel := context.WithTimeout(ctx, 10*time.Second)
			err = p.process(step, record)
			cancel()
			if err == nil {
				break
			}
			log.Printf("chat command retry partition=%d offset=%d", record.Partition, record.Offset)
			if !pauseChat(ctx) {
				return
			}
		}
		for ctx.Err() == nil {
			step, cancel := context.WithTimeout(ctx, 5*time.Second)
			err = reader.CommitMessages(step, record)
			cancel()
			if err == nil || errors.Is(err, kafka.RebalanceInProgress) || errors.Is(err, kafka.IllegalGeneration) {
				break
			}
			if !pauseChat(ctx) {
				return
			}
		}
	}
}

func pauseChat(ctx context.Context) bool {
	timer := time.NewTimer(time.Second)
	defer timer.Stop()
	select {
	case <-timer.C:
		return true
	case <-ctx.Done():
		return false
	}
}

func (p *chatPipeline) process(ctx context.Context, record kafka.Message) error {
	command := new(pb.ChatCommand)
	if err := proto.Unmarshal(record.Value, command); err != nil ||
		!replyIDPattern.MatchString(command.GetReplyId()) ||
		!userIDPattern.MatchString(command.GetActorId()) ||
		string(record.Key) != command.GetRequest().GetConversationId() {
		log.Printf("invalid chat command partition=%d offset=%d", record.Partition, record.Offset)
		return nil
	}
	event, publish, err := p.accept(ctx, command, record.Time)
	reply := chatReply{ID: command.GetReplyId()}
	if err != nil {
		cause := status.Convert(err)
		switch cause.Code() {
		case codes.InvalidArgument, codes.NotFound, codes.AlreadyExists:
			reply.Code, reply.Error = cause.Code(), cause.Message()
		default:
			return err
		}
	} else {
		if publish {
			message := event.GetMessage()
			known, err := p.server.store.SendPublished(ctx, message)
			if err != nil {
				return err
			}
			if !known {
				if err := p.publish(ctx, chatAcceptedTopic, message.GetConversationId(), event); err != nil {
					return err
				}
				if err := p.server.store.MarkSendPublished(ctx, message); err != nil {
					return err
				}
			}
		}
		reply.Response, err = proto.Marshal(&pb.SendMessageResponse{AcceptedMessage: event.Message})
		if err != nil {
			return err
		}
	}
	body, err := json.Marshal(reply)
	if err != nil {
		return err
	}
	// A Redis interruption loses only a reply. Retrying with the same client
	// message ID recovers the acceptance already stored in Cassandra and Kafka.
	if err := p.redis.Publish(ctx, chatReplyPrefix+reply.ID[:32], body).Err(); err != nil {
		log.Printf("chat reply unavailable partition=%d offset=%d", record.Partition, record.Offset)
	}
	return nil
}

func (p *chatPipeline) accept(ctx context.Context, command *pb.ChatCommand, acceptedAt time.Time) (*pb.ChatAccepted, bool, error) {
	request, actor := command.GetRequest(), command.GetActorId()
	content, err := validateSend(request)
	if err != nil {
		return nil, false, err
	}
	conversation, requestID, clientID := request.GetConversationId(), request.GetIdempotencyKey(), request.GetClientMessageId()
	wire, err := (proto.MarshalOptions{Deterministic: true}).Marshal(request)
	if err != nil {
		return nil, false, status.Error(codes.InvalidArgument, "invalid message")
	}
	requestHash, clientHash := sha256.Sum256(wire), sha256.Sum256([]byte(content.Text))
	store := p.server.store
	event, err := store.AcceptedSend(ctx, conversation, actor, requestID, clientID, requestHash[:], clientHash[:])
	if errors.Is(err, chatstore.ErrSendConflict) {
		return nil, false, status.Error(codes.AlreadyExists, err.Error())
	}
	if err != nil || event != nil {
		return event, true, err
	}
	access, err := p.server.conversationAccess(ctx, actor, conversation)
	if err != nil {
		return nil, false, err
	}
	if access.LegacySequence > 0 {
		old, err := scanMessage(p.server.db.QueryRowContext(ctx, "SELECT "+messageColumns+`
			FROM interaction_messages WHERE conversation_id = ? AND sender_id = ? AND client_message_id = ?`,
			conversation, actor, clientID), conversation)
		if err == nil {
			if old.Content.GetText() != content.Text {
				return nil, false, status.Error(codes.AlreadyExists, "client message ID already used with different text")
			}
			return &pb.ChatAccepted{Message: old}, false, nil
		}
		if !errors.Is(err, sql.ErrNoRows) {
			return nil, false, err
		}
	}
	event = &pb.ChatAccepted{FirstUserId: access.FirstUserID, SecondUserId: access.SecondUserID, Message: &common.ChatMessage{
		MessageId: newID(), ConversationId: conversation, SenderUserId: actor, ClientMessageId: clientID,
		Content: textContent(content.Text), AcceptedAt: timestamppb.New(acceptedAt.UTC().Truncate(time.Microsecond)),
	}}
	event, err = store.AcceptSend(ctx, event, requestID, clientID, requestHash[:], clientHash[:])
	if errors.Is(err, chatstore.ErrSendConflict) {
		err = status.Error(codes.AlreadyExists, err.Error())
	}
	return event, true, err
}

func (s *Server) conversationAccess(ctx context.Context, actor, conversation string) (chatstore.ConversationAccess, error) {
	access, err := s.store.ConversationAccess(ctx, conversation)
	if err != nil {
		return access, err
	}
	if access.Open {
		if actor != access.FirstUserID && actor != access.SecondUserID {
			return access, status.Error(codes.NotFound, "conversation unavailable")
		}
		return access, nil
	}
	tx, err := s.db.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelReadCommitted})
	if err != nil {
		return access, err
	}
	defer tx.Rollback()
	// Bootstrap or repair the Cassandra fence under a shared lock. Block
	// closes the fence before committing its exclusive SQL update.
	p, err := loadConversationForShare(ctx, tx, actor, conversation)
	if err != nil {
		return access, err
	}
	access = chatstore.ConversationAccess{Open: true, FirstUserID: p.firstID, SecondUserID: p.secondID, LegacySequence: p.latest}
	err = s.store.OpenConversationAccess(ctx, conversation, access, newID())
	return access, err
}
