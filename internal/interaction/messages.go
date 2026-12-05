package interaction

import (
	"context"
	"database/sql"
	"errors"
	"strings"
	"time"
	"unicode/utf8"

	common "github.com/99xiangqin/dating-shared/gen/dating/common/v1"
	inbox "github.com/99xiangqin/dating-shared/gen/dating/inbox/v1"
	pb "github.com/99xiangqin/dating-shared/gen/dating/interaction/v1"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/timestamppb"
)

func (s *Server) SendMessage(ctx context.Context, r *pb.SendMessageRequest) (*pb.SendMessageResponse, error) {
	actor, err := s.caller(ctx)
	if err != nil {
		return nil, err
	}
	conversation, clientID := r.GetConversationId(), r.GetClientMessageId()
	if !conversationPattern.MatchString(conversation) || !requestKeyPattern.MatchString(clientID) {
		return nil, status.Error(codes.InvalidArgument, "invalid conversation or client message ID")
	}
	content, ok := r.GetContent().GetContent().(*common.MessageContent_Text)
	if !ok || !utf8.ValidString(content.Text) || strings.TrimSpace(content.Text) == "" || len(content.Text) > 8000 {
		return nil, status.Error(codes.InvalidArgument, "message must contain 1 to 8000 bytes of text")
	}
	return write(ctx, s.db, actor, "send-message", r.GetIdempotencyKey(), r, &pb.SendMessageResponse{}, func(tx *sql.Tx, response *pb.SendMessageResponse) error {
		p, err := loadConversation(ctx, tx, actor, conversation, true)
		if err != nil {
			return err
		}
		existing, err := scanMessage(tx.QueryRowContext(ctx, "SELECT "+messageColumns+`
			FROM interaction_messages WHERE conversation_id = ? AND sender_id = ? AND client_message_id = ?`,
			conversation, actor, clientID), conversation)
		if err == nil {
			if existing.Content.GetText() != content.Text {
				return status.Error(codes.AlreadyExists, "client message ID already used with different text")
			}
			response.AcceptedMessage = existing
			return nil
		}
		if !errors.Is(err, sql.ErrNoRows) {
			return err
		}
		sequence := p.latest + 1
		messageID, now := newID(), time.Now().UTC().Truncate(time.Microsecond)
		_, err = tx.ExecContext(ctx, `
			INSERT INTO interaction_messages
				(conversation_id, message_sequence, message_id, sender_id, client_message_id, content_text, accepted_at)
			VALUES (?, ?, ?, ?, ?, ?, ?)`, conversation, sequence, messageID, actor, clientID, content.Text, now)
		if err != nil {
			return err
		}
		_, err = tx.ExecContext(ctx, `
			UPDATE interaction_pairs SET latest_sequence = ?, activity_at = GREATEST(activity_at, ?)
			WHERE conversation_id = ?`, sequence, now, conversation)
		if err == nil {
			response.AcceptedMessage = &common.ChatMessage{
				MessageId: messageID, ConversationId: conversation, SenderUserId: actor,
				ClientMessageId: clientID, Sequence: sequence, Content: textContent(content.Text),
				AcceptedAt: timestamppb.New(now),
			}
		}
		return err
	})
}

const conversationPageQuery = `
SELECT p.conversation_id, IF(p.first_user_id = ?, p.second_user_id, p.first_user_id),
	IF(p.first_user_id = ?, p.first_read_sequence, p.second_read_sequence), p.latest_sequence, p.activity_at,
	m.message_id, m.sender_id, m.client_message_id, m.content_text, m.accepted_at
FROM interaction_pairs p
LEFT JOIN interaction_messages m ON m.conversation_id = p.conversation_id AND m.message_sequence = p.latest_sequence
WHERE (p.first_user_id = ? OR p.second_user_id = ?) AND NOT p.first_blocked AND NOT p.second_blocked
  AND (p.activity_at, p.conversation_id) < (?, ?)
ORDER BY p.activity_at DESC, p.conversation_id DESC
LIMIT ?`

func (s *Server) ListConversations(ctx context.Context, r *inbox.ListConversationsRequest) (*inbox.ListConversationsResponse, error) {
	actor, err := s.caller(ctx)
	if err != nil {
		return nil, err
	}
	cursor, err := parseCursor(r.GetCursor())
	if err != nil {
		return nil, err
	}
	limit := pageSize(r.GetLimit())
	rows, err := s.db.QueryContext(ctx, conversationPageQuery, actor, actor, actor, actor, cursor.at, cursor.id, limit+1)
	if err != nil {
		return nil, storageError(ctx, err)
	}
	defer rows.Close()
	result := &inbox.ListConversationsResponse{}
	var last pageCursor
	for rows.Next() {
		if len(result.Conversations) == limit {
			result.NextCursor = encodeCursor(last.at, last.id)
			break
		}
		summary := &common.ConversationSummary{Peer: &common.PublicProfile{}}
		var activityAt time.Time
		var messageID, sender, clientID, text sql.NullString
		var acceptedAt sql.NullTime
		err := rows.Scan(&summary.ConversationId, &summary.Peer.UserId, &summary.ReadSequence, &summary.LatestSequence,
			&activityAt, &messageID, &sender, &clientID, &text, &acceptedAt)
		if err != nil {
			return nil, storageError(ctx, err)
		}
		if messageID.Valid {
			summary.LatestMessage = &common.ChatMessage{
				MessageId: messageID.String, ConversationId: summary.ConversationId, SenderUserId: sender.String,
				ClientMessageId: clientID.String, Sequence: summary.LatestSequence, Content: textContent(text.String),
				AcceptedAt: timestamppb.New(acceptedAt.Time),
			}
		}
		result.Conversations = append(result.Conversations, summary)
		last = pageCursor{at: activityAt, id: summary.ConversationId}
	}
	if err := rows.Err(); err != nil {
		return nil, storageError(ctx, err)
	}
	return result, nil
}

func (s *Server) GetMessages(ctx context.Context, r *inbox.GetMessagesRequest) (*inbox.GetMessagesResponse, error) {
	actor, err := s.caller(ctx)
	if err != nil {
		return nil, err
	}
	conversation := r.GetConversationId()
	if !conversationPattern.MatchString(conversation) {
		return nil, status.Error(codes.InvalidArgument, "invalid conversation ID")
	}
	// Keep membership, the high watermark, and the messages in one snapshot.
	tx, err := s.db.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelRepeatableRead, ReadOnly: true})
	if err != nil {
		return nil, storageError(ctx, err)
	}
	defer tx.Rollback()
	p, err := loadConversation(ctx, tx, actor, conversation, false)
	if err != nil {
		return nil, storageError(ctx, err)
	}
	result := &inbox.GetMessagesResponse{HighWatermark: p.latest}
	if r.GetAfterSequence() >= p.latest {
		return result, nil
	}
	limit := pageSize(r.GetLimit())
	rows, err := tx.QueryContext(ctx, "SELECT "+messageColumns+`
		FROM interaction_messages WHERE conversation_id = ? AND message_sequence > ?
		ORDER BY message_sequence LIMIT ?`, conversation, r.GetAfterSequence(), limit+1)
	if err != nil {
		return nil, storageError(ctx, err)
	}
	defer rows.Close()
	for rows.Next() {
		if len(result.Messages) == limit {
			result.HasMore = true
			break
		}
		message, err := scanMessage(rows, conversation)
		if err != nil {
			return nil, storageError(ctx, err)
		}
		result.Messages = append(result.Messages, message)
	}
	if err := rows.Err(); err != nil {
		return nil, storageError(ctx, err)
	}
	return result, nil
}

func (s *Server) MarkRead(ctx context.Context, r *inbox.MarkReadRequest) (*inbox.MarkReadResponse, error) {
	actor, err := s.caller(ctx)
	if err != nil {
		return nil, err
	}
	conversation := r.GetConversationId()
	if !conversationPattern.MatchString(conversation) {
		return nil, status.Error(codes.InvalidArgument, "invalid conversation ID")
	}
	return write(ctx, s.db, actor, "mark-read", r.GetIdempotencyKey(), r, &inbox.MarkReadResponse{}, func(tx *sql.Tx, response *inbox.MarkReadResponse) error {
		p, err := loadConversation(ctx, tx, actor, conversation, true)
		if err != nil {
			return err
		}
		read := min(r.GetReadSequence(), p.latest)
		if actor == p.firstID {
			p.firstRead = max(p.firstRead, read)
			response.ReadSequence = p.firstRead
		} else {
			p.secondRead = max(p.secondRead, read)
			response.ReadSequence = p.secondRead
		}
		_, err = tx.ExecContext(ctx, `
			UPDATE interaction_pairs SET first_read_sequence = ?, second_read_sequence = ?
			WHERE conversation_id = ?`, p.firstRead, p.secondRead, conversation)
		return err
	})
}
