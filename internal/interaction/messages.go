package interaction

import (
	"context"
	"database/sql"
	"errors"
	"sort"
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
	content, err := validateSend(r)
	if err != nil {
		return nil, err
	}
	if s.chat != nil {
		return s.chat.submit(ctx, actor, r)
	}
	return s.sendToSQL(ctx, actor, r, content)
}

func validateSend(r *pb.SendMessageRequest) (*common.MessageContent_Text, error) {
	conversation, clientID := r.GetConversationId(), r.GetClientMessageId()
	if !conversationPattern.MatchString(conversation) || !requestKeyPattern.MatchString(clientID) || !requestKeyPattern.MatchString(r.GetIdempotencyKey()) {
		return nil, status.Error(codes.InvalidArgument, "invalid conversation, client message ID, or idempotency key")
	}
	content, ok := r.GetContent().GetContent().(*common.MessageContent_Text)
	if !ok || !utf8.ValidString(content.Text) || strings.TrimSpace(content.Text) == "" || len(content.Text) > 8000 {
		return nil, status.Error(codes.InvalidArgument, "message must contain 1 to 8000 bytes of text")
	}
	return content, nil
}

func (s *Server) sendToSQL(ctx context.Context, actor string, r *pb.SendMessageRequest, content *common.MessageContent_Text) (*pb.SendMessageResponse, error) {
	conversation, clientID := r.GetConversationId(), r.GetClientMessageId()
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

const conversationQuery = `
SELECT p.conversation_id, IF(p.first_user_id = ?, p.second_user_id, p.first_user_id),
	IF(p.first_user_id = ?, p.first_read_sequence, p.second_read_sequence),
	IF(p.first_user_id = ?, p.second_read_sequence, p.first_read_sequence), p.latest_sequence, p.activity_at,
	m.message_id, m.sender_id, m.client_message_id, m.content_text, m.accepted_at
FROM interaction_pairs p
LEFT JOIN interaction_messages m ON m.conversation_id = p.conversation_id AND m.message_sequence = p.latest_sequence
WHERE (p.first_user_id = ? OR p.second_user_id = ?) AND p.conversation_id IS NOT NULL
  AND NOT p.first_blocked AND NOT p.second_blocked`

const conversationPageQuery = conversationQuery + `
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
	if s.store != nil {
		return s.distributedConversations(ctx, actor, cursor, limit)
	}
	rows, err := s.db.QueryContext(ctx, conversationPageQuery, actor, actor, actor, actor, actor, cursor.at, cursor.id, limit+1)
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
		summary, activityAt, err := scanSummary(rows)
		if err != nil {
			return nil, storageError(ctx, err)
		}
		result.Conversations = append(result.Conversations, summary)
		last = pageCursor{at: activityAt, id: summary.ConversationId}
	}
	if err := rows.Err(); err != nil {
		return nil, storageError(ctx, err)
	}
	return result, nil
}

func scanSummary(row rowScanner) (*common.ConversationSummary, time.Time, error) {
	summary := &common.ConversationSummary{Peer: &common.PublicProfile{}}
	var activityAt time.Time
	var messageID, sender, clientID, text sql.NullString
	var acceptedAt sql.NullTime
	err := row.Scan(&summary.ConversationId, &summary.Peer.UserId, &summary.ReadSequence, &summary.PeerReadSequence, &summary.LatestSequence,
		&activityAt, &messageID, &sender, &clientID, &text, &acceptedAt)
	if err == nil && messageID.Valid {
		summary.LatestMessage = &common.ChatMessage{
			MessageId: messageID.String, ConversationId: summary.ConversationId, SenderUserId: sender.String,
			ClientMessageId: clientID.String, Sequence: summary.LatestSequence, Content: textContent(text.String),
			AcceptedAt: timestamppb.New(acceptedAt.Time),
		}
	}
	return summary, activityAt, err
}

func (s *Server) distributedConversations(ctx context.Context, actor string, cursor pageCursor, limit int) (*inbox.ListConversationsResponse, error) {
	heads, err := s.store.ConversationHeads(ctx, actor)
	if err != nil {
		return nil, storageError(ctx, err)
	}
	delivered, err := s.store.PeerDeliveries(ctx, actor)
	if err != nil {
		return nil, storageError(ctx, err)
	}
	reads, err := s.store.ReadPositions(ctx, actor)
	if err != nil {
		return nil, storageError(ctx, err)
	}
	rows, err := s.db.QueryContext(ctx, conversationQuery, actor, actor, actor, actor, actor)
	if err != nil {
		return nil, storageError(ctx, err)
	}
	defer rows.Close()
	type entry struct {
		summary *common.ConversationSummary
		cursor  pageCursor
	}
	var entries []entry
	for rows.Next() {
		summary, at, err := scanSummary(rows)
		if err != nil {
			return nil, storageError(ctx, err)
		}
		id := summary.GetConversationId()
		summary.ReadSequence = max(summary.ReadSequence, reads[id].Own)
		summary.PeerReadSequence = max(summary.PeerReadSequence, reads[id].Peer)
		summary.PeerDeliveredSequence = max(delivered[id], summary.GetPeerReadSequence())
		if projected := heads[id]; projected.GetSequence() > summary.GetLatestSequence() {
			summary.LatestMessage, summary.LatestSequence = projected, projected.GetSequence()
			if accepted := projected.GetAcceptedAt().AsTime(); accepted.After(at) {
				at = accepted
			}
		}
		if at.Before(cursor.at) || (at.Equal(cursor.at) && id < cursor.id) {
			entries = append(entries, entry{summary, pageCursor{at, id}})
		}
	}
	if err := rows.Err(); err != nil {
		return nil, storageError(ctx, err)
	}
	sort.Slice(entries, func(i, j int) bool {
		a, b := entries[i].cursor, entries[j].cursor
		if a.at.Equal(b.at) {
			return a.id > b.id
		}
		return a.at.After(b.at)
	})
	result := &inbox.ListConversationsResponse{}
	for _, match := range entries[:min(len(entries), limit)] {
		result.Conversations = append(result.Conversations, match.summary)
	}
	if len(entries) > limit {
		result.NextCursor = encodeCursor(entries[limit-1].cursor.at, entries[limit-1].cursor.id)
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
	limit := pageSize(r.GetLimit())
	if r.GetAfterSequence() < p.latest {
		if err := getLegacyMessages(ctx, tx, conversation, r.GetAfterSequence(), limit, result); err != nil {
			return nil, storageError(ctx, err)
		}
	}
	if s.store == nil {
		return result, nil
	}
	_ = tx.Rollback()
	latest, err := s.store.Latest(ctx, conversation)
	if err != nil {
		return nil, storageError(ctx, err)
	}
	result.HighWatermark = max(result.HighWatermark, latest.GetSequence())
	after := max(r.GetAfterSequence(), p.latest)
	if !result.HasMore && latest.GetSequence() > after {
		remaining := limit - len(result.Messages)
		page, err := s.store.Messages(ctx, conversation, after, remaining+1)
		if err != nil {
			return nil, storageError(ctx, err)
		}
		result.HasMore = len(page) > remaining
		result.Messages = append(result.Messages, page[:min(len(page), remaining)]...)
	}
	return result, nil
}

func getLegacyMessages(ctx context.Context, tx *sql.Tx, conversation string, after uint64, limit int, result *inbox.GetMessagesResponse) error {
	rows, err := tx.QueryContext(ctx, "SELECT "+messageColumns+`
		FROM interaction_messages WHERE conversation_id = ? AND message_sequence > ?
		ORDER BY message_sequence LIMIT ?`, conversation, after, limit+1)
	if err != nil {
		return err
	}
	defer rows.Close()
	for rows.Next() {
		if len(result.Messages) == limit {
			result.HasMore = true
			break
		}
		message, err := scanMessage(rows, conversation)
		if err != nil {
			return err
		}
		result.Messages = append(result.Messages, message)
	}
	return rows.Err()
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
	if s.store != nil {
		return s.markDistributedRead(ctx, actor, r)
	}
	var changed bool
	var peer string
	result, err := write(ctx, s.db, actor, "mark-read", r.GetIdempotencyKey(), r, &inbox.MarkReadResponse{}, func(tx *sql.Tx, response *inbox.MarkReadResponse) error {
		p, err := loadConversation(ctx, tx, actor, conversation, true)
		if err != nil {
			return err
		}
		read := min(r.GetReadSequence(), p.latest)
		if actor == p.firstID {
			peer = p.secondID
			changed = read > p.firstRead
			p.firstRead = max(p.firstRead, read)
			response.ReadSequence = p.firstRead
		} else {
			peer = p.firstID
			changed = read > p.secondRead
			p.secondRead = max(p.secondRead, read)
			response.ReadSequence = p.secondRead
		}
		if !changed {
			return nil
		}
		_, err = tx.ExecContext(ctx, `
			UPDATE interaction_pairs SET first_read_sequence = ?, second_read_sequence = ?
			WHERE conversation_id = ?`, p.firstRead, p.secondRead, conversation)
		return err
	})
	if err == nil && changed {
		s.announceConversation(conversation, actor, peer)
	}
	return result, err
}

func (s *Server) markDistributedRead(ctx context.Context, actor string, r *inbox.MarkReadRequest) (*inbox.MarkReadResponse, error) {
	if !requestKeyPattern.MatchString(r.GetIdempotencyKey()) {
		return nil, status.Error(codes.InvalidArgument, "invalid idempotency key")
	}
	conversation := r.GetConversationId()
	p, err := authorizedPair(s.db.QueryRowContext(ctx, pairColumns+" WHERE conversation_id = ?", conversation), actor)
	if err != nil {
		return nil, storageError(ctx, err)
	}
	legacyRead, peer := p.firstRead, p.secondID
	if actor == p.secondID {
		legacyRead, peer = p.secondRead, p.firstID
	}
	latest, err := s.store.Latest(ctx, conversation)
	if err != nil {
		return nil, storageError(ctx, err)
	}
	previous, err := s.store.ReadPosition(ctx, actor, conversation)
	if err != nil {
		return nil, storageError(ctx, err)
	}
	read := min(r.GetReadSequence(), max(p.latest, latest.GetSequence()))
	previous = max(previous, legacyRead)
	if read <= previous {
		return &inbox.MarkReadResponse{ReadSequence: previous}, nil
	}
	if err := s.store.MarkRead(ctx, actor, peer, conversation, read); err != nil {
		return nil, storageError(ctx, err)
	}
	s.announceConversation(conversation, actor, peer)
	return &inbox.MarkReadResponse{ReadSequence: read}, nil
}
