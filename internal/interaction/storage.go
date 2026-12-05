package interaction

import (
	"bytes"
	"context"
	"crypto/sha256"
	"database/sql"
	"errors"
	"time"

	common "github.com/99xiangqin/dating-shared/gen/dating/common/v1"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"
)

// The request lock and the business update commit together. A retry can replay the
// original response even if the relationship has changed since the first request.
func write[T proto.Message](ctx context.Context, db *sql.DB, actor, operation, key string, request proto.Message, response T, apply func(*sql.Tx, T) error) (T, error) {
	var empty T
	if !requestKeyPattern.MatchString(key) {
		return empty, status.Error(codes.InvalidArgument, "invalid idempotency key")
	}
	payload, err := (proto.MarshalOptions{Deterministic: true}).Marshal(request)
	if err != nil {
		return empty, status.Error(codes.InvalidArgument, "invalid request")
	}
	hash := sha256.Sum256(payload)
	tx, err := db.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelReadCommitted})
	if err != nil {
		return empty, storageError(ctx, err)
	}
	defer tx.Rollback()
	_, err = tx.ExecContext(ctx, `
		INSERT INTO interaction_requests (actor_id, operation, request_key, payload_hash)
		VALUES (?, ?, ?, ?) ON DUPLICATE KEY UPDATE request_key = request_key`,
		actor, operation, key, hash[:])
	if err != nil {
		return empty, storageError(ctx, err)
	}
	var storedHash, storedResponse []byte
	var completed bool
	err = tx.QueryRowContext(ctx, `
		SELECT payload_hash, response, completed FROM interaction_requests
		WHERE actor_id = ? AND operation = ? AND request_key = ? FOR UPDATE`,
		actor, operation, key).Scan(&storedHash, &storedResponse, &completed)
	if err != nil {
		return empty, storageError(ctx, err)
	}
	if !bytes.Equal(storedHash, hash[:]) {
		return empty, status.Error(codes.AlreadyExists, "idempotency key already used with another request")
	}
	if completed {
		if err := proto.Unmarshal(storedResponse, response); err != nil {
			return empty, storageError(ctx, err)
		}
		return response, nil
	}
	if err := apply(tx, response); err != nil {
		return empty, storageError(ctx, err)
	}
	encoded, err := proto.Marshal(response)
	if err != nil {
		return empty, storageError(ctx, err)
	}
	_, err = tx.ExecContext(ctx, `
		UPDATE interaction_requests SET response = ?, completed = TRUE
		WHERE actor_id = ? AND operation = ? AND request_key = ?`,
		encoded, actor, operation, key)
	if err == nil {
		err = tx.Commit()
	}
	if err != nil {
		return empty, storageError(ctx, err)
	}
	return response, nil
}

func storageError(ctx context.Context, err error) error {
	if _, ok := status.FromError(err); ok {
		return err
	}
	if ctx.Err() != nil {
		return status.FromContextError(ctx.Err()).Err()
	}
	return status.Error(codes.Internal, "interaction storage error")
}

type pair struct {
	firstID, secondID             string
	firstLiked, secondLiked       bool
	firstBlocked, secondBlocked   bool
	conversation                  sql.NullString
	latest, firstRead, secondRead uint64
}

func (p pair) blocked() bool { return p.firstBlocked || p.secondBlocked }

const pairColumns = `
	SELECT first_user_id, second_user_id, first_liked, second_liked, first_blocked, second_blocked,
		conversation_id, latest_sequence, first_read_sequence, second_read_sequence
	FROM interaction_pairs`

func scanPair(row *sql.Row) (pair, error) {
	var p pair
	err := row.Scan(&p.firstID, &p.secondID, &p.firstLiked, &p.secondLiked, &p.firstBlocked, &p.secondBlocked,
		&p.conversation, &p.latest, &p.firstRead, &p.secondRead)
	return p, err
}

func ensurePair(ctx context.Context, tx *sql.Tx, first, second string) (pair, error) {
	_, err := tx.ExecContext(ctx, `
		INSERT INTO interaction_pairs (first_user_id, second_user_id) VALUES (?, ?)
		ON DUPLICATE KEY UPDATE first_user_id = first_user_id`, first, second)
	if err != nil {
		return pair{}, err
	}
	return scanPair(tx.QueryRowContext(ctx, pairColumns+" WHERE first_user_id = ? AND second_user_id = ? FOR UPDATE", first, second))
}

func loadConversation(ctx context.Context, tx *sql.Tx, actor, conversation string, lock bool) (pair, error) {
	query := pairColumns + " WHERE conversation_id = ?"
	if lock {
		query += " FOR UPDATE"
	}
	return authorizedPair(tx.QueryRowContext(ctx, query, conversation), actor)
}

func loadConversationForShare(ctx context.Context, tx *sql.Tx, actor, conversation string) (pair, error) {
	return authorizedPair(tx.QueryRowContext(ctx, pairColumns+" WHERE conversation_id = ? FOR SHARE", conversation), actor)
}

func authorizedPair(row *sql.Row, actor string) (pair, error) {
	p, err := scanPair(row)
	if errors.Is(err, sql.ErrNoRows) {
		return pair{}, status.Error(codes.NotFound, "conversation unavailable")
	}
	if err != nil {
		return pair{}, err
	}
	if p.blocked() || (p.firstID != actor && p.secondID != actor) {
		return pair{}, status.Error(codes.NotFound, "conversation unavailable")
	}
	return p, nil
}

const messageColumns = "message_id, sender_id, client_message_id, message_sequence, content_text, accepted_at"

type rowScanner interface {
	Scan(...any) error
}

func scanMessage(row rowScanner, conversationID string) (*common.ChatMessage, error) {
	message := &common.ChatMessage{ConversationId: conversationID}
	var text string
	var acceptedAt time.Time
	if err := row.Scan(&message.MessageId, &message.SenderUserId, &message.ClientMessageId, &message.Sequence, &text, &acceptedAt); err != nil {
		return nil, err
	}
	message.Content = textContent(text)
	message.AcceptedAt = timestamppb.New(acceptedAt)
	return message, nil
}

func textContent(text string) *common.MessageContent {
	return &common.MessageContent{Content: &common.MessageContent_Text{Text: text}}
}
