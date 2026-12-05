package interaction

import (
	"context"
	"crypto/rand"
	"database/sql"
	"encoding/base64"
	"encoding/hex"
	"regexp"
	"strings"
	"time"

	"github.com/99xiangqin/dating-shared/chatstore"
	common "github.com/99xiangqin/dating-shared/gen/dating/common/v1"
	inbox "github.com/99xiangqin/dating-shared/gen/dating/inbox/v1"
	pb "github.com/99xiangqin/dating-shared/gen/dating/interaction/v1"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/timestamppb"
)

// Server uses a shared transaction boundary for matching and inbox operations.
type Server struct {
	pb.UnimplementedInteractionServiceServer
	inbox.UnimplementedInboxServiceServer
	db    *sql.DB
	chat  *chatPipeline
	store *chatstore.Store
}

func NewServer(db *sql.DB) *Server { return &Server{db: db} }

var (
	userIDPattern       = regexp.MustCompile("^[A-Za-z0-9_-]{1,64}$")
	conversationPattern = regexp.MustCompile("^[0-9a-f]{32}$")
	requestKeyPattern   = regexp.MustCompile("^[A-Za-z0-9._:-]{1,128}$")
)

func (s *Server) caller(ctx context.Context) (string, error) {
	users := metadata.ValueFromIncomingContext(ctx, "x-user-id")
	if len(users) != 1 || !userIDPattern.MatchString(users[0]) {
		return "", status.Error(codes.Unauthenticated, "authenticated user required")
	}
	if s.db == nil {
		return "", status.Error(codes.Unavailable, "interaction storage unavailable")
	}
	return users[0], nil
}

func (s *Server) Like(ctx context.Context, r *pb.LikeRequest) (*pb.LikeResponse, error) {
	actor, err := s.caller(ctx)
	if err != nil {
		return nil, err
	}
	target := r.GetTargetUserId()
	if !userIDPattern.MatchString(target) || target == actor {
		return nil, status.Error(codes.InvalidArgument, "invalid target user")
	}
	var matchedConversation string
	result, err := write(ctx, s.db, actor, "like", r.GetIdempotencyKey(), r, &pb.LikeResponse{}, func(tx *sql.Tx, response *pb.LikeResponse) error {
		first, second := orderedPair(actor, target)
		p, err := ensurePair(ctx, tx, first, second)
		if err != nil {
			return err
		}
		if p.blocked() {
			return status.Error(codes.PermissionDenied, "interaction unavailable")
		}
		if p.conversation.Valid {
			response.Matched, response.ConversationId = true, p.conversation.String
			return nil
		}
		p.firstLiked = p.firstLiked || actor == first
		p.secondLiked = p.secondLiked || actor == second
		if !p.firstLiked || !p.secondLiked {
			_, err := tx.ExecContext(ctx, "UPDATE interaction_pairs SET first_liked = ?, second_liked = ? WHERE first_user_id = ? AND second_user_id = ?",
				p.firstLiked, p.secondLiked, first, second)
			return err
		}

		match, conversation := newID(), newID()
		now := time.Now().UTC().Truncate(time.Microsecond)
		_, err = tx.ExecContext(ctx, "UPDATE interaction_pairs SET first_liked = TRUE, second_liked = TRUE, match_id = ?, conversation_id = ?, matched_at = ?, activity_at = ? WHERE first_user_id = ? AND second_user_id = ?",
			match, conversation, now, now, first, second)
		if err == nil {
			response.Matched, response.ConversationId = true, conversation
			matchedConversation = conversation
		}
		return err
	})
	if err == nil {
		s.announceConversation(matchedConversation, actor, target)
	}
	return result, err
}

func (s *Server) Block(ctx context.Context, r *pb.BlockRequest) (*pb.BlockResponse, error) {
	actor, err := s.caller(ctx)
	if err != nil {
		return nil, err
	}
	target := r.GetTargetUserId()
	if !userIDPattern.MatchString(target) || target == actor {
		return nil, status.Error(codes.InvalidArgument, "invalid target user")
	}
	var changedConversation string
	result, err := write(ctx, s.db, actor, "block", r.GetIdempotencyKey(), r, &pb.BlockResponse{}, func(tx *sql.Tx, response *pb.BlockResponse) error {
		first, second := orderedPair(actor, target)
		p, err := ensurePair(ctx, tx, first, second)
		if err != nil {
			return err
		}
		if actor == first {
			if p.firstBlocked != r.GetBlocked() {
				changedConversation = p.conversation.String
			}
			p.firstBlocked = r.GetBlocked()
		} else {
			if p.secondBlocked != r.GetBlocked() {
				changedConversation = p.conversation.String
			}
			p.secondBlocked = r.GetBlocked()
		}
		if changedConversation != "" && s.store != nil {
			if err := s.store.CloseConversationAccess(ctx, changedConversation, newID(), p.latest); err != nil {
				return err
			}
		}
		_, err = tx.ExecContext(ctx, "UPDATE interaction_pairs SET first_blocked = ?, second_blocked = ? WHERE first_user_id = ? AND second_user_id = ?",
			p.firstBlocked, p.secondBlocked, first, second)
		response.Blocked = r.GetBlocked()
		return err
	})
	if err == nil {
		s.announceConversation(changedConversation, actor, target)
	}
	return result, err
}

func (s *Server) ListMatches(ctx context.Context, r *pb.ListMatchesRequest) (*pb.ListMatchesResponse, error) {
	actor, err := s.caller(ctx)
	if err != nil {
		return nil, err
	}
	cursor, err := parseCursor(r.GetCursor())
	if err != nil {
		return nil, err
	}
	limit := pageSize(r.GetLimit())
	rows, err := s.db.QueryContext(ctx, matchPageQuery, actor, actor, actor, cursor.at, cursor.id, limit+1)
	if err != nil {
		return nil, storageError(ctx, err)
	}
	defer rows.Close()
	result := &pb.ListMatchesResponse{}
	for rows.Next() {
		if len(result.Matches) == limit {
			last := result.Matches[limit-1]
			result.NextCursor = encodeCursor(last.MatchedAt.AsTime(), last.MatchId)
			break
		}
		var peer, matchID, conversationID string
		var matchedAt time.Time
		if err := rows.Scan(&peer, &matchID, &conversationID, &matchedAt); err != nil {
			return nil, storageError(ctx, err)
		}
		result.Matches = append(result.Matches, &pb.Match{
			MatchId: matchID, ConversationId: conversationID, Peer: &common.PublicProfile{UserId: peer},
			MatchedAt: timestamppb.New(matchedAt),
		})
	}
	if err := rows.Err(); err != nil {
		return nil, storageError(ctx, err)
	}
	return result, nil
}

const matchPageQuery = `
SELECT IF(first_user_id = ?, second_user_id, first_user_id), match_id, conversation_id, matched_at
FROM interaction_pairs
WHERE (first_user_id = ? OR second_user_id = ?) AND NOT first_blocked AND NOT second_blocked
  AND (matched_at, match_id) < (?, ?)
ORDER BY matched_at DESC, match_id DESC
LIMIT ?`

func orderedPair(a, b string) (string, string) {
	if a > b {
		return b, a
	}
	return a, b
}

func newID() string {
	var b [16]byte
	rand.Read(b[:])
	return hex.EncodeToString(b[:])
}

type pageCursor struct {
	at time.Time
	id string
}

const cursorTime = "2006-01-02T15:04:05.000000Z"

func parseCursor(raw string) (pageCursor, error) {
	if raw == "" {
		return pageCursor{at: time.Date(9999, time.December, 31, 23, 59, 59, 999999000, time.UTC), id: "g"}, nil
	}
	if len(raw) <= 96 {
		if decoded, err := base64.RawURLEncoding.DecodeString(raw); err == nil {
			stamp, id, _ := strings.Cut(string(decoded), "/")
			at, err := time.Parse(cursorTime, stamp)
			if err == nil && at.Year() >= 1000 && conversationPattern.MatchString(id) {
				return pageCursor{at: at, id: id}, nil
			}
		}
	}
	return pageCursor{}, status.Error(codes.InvalidArgument, "invalid cursor")
}

func encodeCursor(at time.Time, id string) string {
	return base64.RawURLEncoding.EncodeToString([]byte(at.UTC().Format(cursorTime) + "/" + id))
}

func pageSize(limit uint32) int {
	if limit == 0 {
		return 30
	}
	return int(min(limit, 100))
}
