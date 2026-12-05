package interaction

import (
	"context"
	"database/sql"
	"encoding/base64"
	"strings"

	common "github.com/99xiangqin/dating-shared/gen/dating/common/v1"
	pb "github.com/99xiangqin/dating-shared/gen/dating/interaction/v1"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

const likesPageQuery = `
SELECT peer_id, match_id, conversation_id
FROM (
	SELECT second_user_id AS peer_id, match_id, conversation_id
	FROM interaction_pairs
	WHERE first_user_id = ? AND second_user_id > ?
	  AND IF(?, second_liked, first_liked) AND NOT first_blocked AND NOT second_blocked
	UNION ALL
	SELECT first_user_id AS peer_id, match_id, conversation_id
	FROM interaction_pairs
	WHERE second_user_id = ? AND first_user_id > ?
	  AND IF(?, first_liked, second_liked) AND NOT first_blocked AND NOT second_blocked
) AS likes
ORDER BY peer_id
LIMIT ?`

func (s *Server) ListLikes(ctx context.Context, r *pb.ListLikesRequest) (*pb.ListLikesResponse, error) {
	actor, err := s.caller(ctx)
	if err != nil {
		return nil, err
	}
	direction := r.GetDirection()
	if direction != "incoming" && direction != "outgoing" {
		return nil, status.Error(codes.InvalidArgument, "direction must be incoming or outgoing")
	}
	peerCursor, err := parseLikesCursor(r.GetCursor(), direction)
	if err != nil {
		return nil, err
	}
	incoming := direction == "incoming"
	limit := pageSize(r.GetLimit())
	rows, err := s.db.QueryContext(ctx, likesPageQuery, actor, peerCursor, incoming, actor, peerCursor, incoming, limit+1)
	if err != nil {
		return nil, storageError(ctx, err)
	}
	defer rows.Close()

	result := &pb.ListLikesResponse{}
	for rows.Next() {
		if len(result.Likes) == limit {
			peerID := result.Likes[limit-1].GetPeer().GetUserId()
			result.NextCursor = base64.RawURLEncoding.EncodeToString([]byte(direction + "/" + peerID))
			break
		}
		var peer string
		var match, conversation sql.NullString
		if err := rows.Scan(&peer, &match, &conversation); err != nil {
			return nil, storageError(ctx, err)
		}
		result.Likes = append(result.Likes, &pb.Like{
			Peer: &common.PublicProfile{UserId: peer}, Matched: match.Valid,
			MatchId: match.String, ConversationId: conversation.String,
		})
	}
	if err := rows.Err(); err != nil {
		return nil, storageError(ctx, err)
	}
	return result, nil
}

func parseLikesCursor(raw, direction string) (string, error) {
	if raw == "" {
		return "", nil
	}
	if len(raw) <= base64.RawURLEncoding.EncodedLen(len("outgoing/")+64) {
		decoded, err := base64.RawURLEncoding.DecodeString(raw)
		if err == nil {
			cursorDirection, peerID, _ := strings.Cut(string(decoded), "/")
			if cursorDirection == direction && userIDPattern.MatchString(peerID) {
				return peerID, nil
			}
		}
	}
	return "", status.Error(codes.InvalidArgument, "invalid cursor")
}
