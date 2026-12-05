package interaction

import (
	"context"
	"database/sql"
	"os"
	"sync"
	"testing"
	"time"

	common "github.com/99xiangqin/dating-shared/gen/dating/common/v1"
	inbox "github.com/99xiangqin/dating-shared/gen/dating/inbox/v1"
	pb "github.com/99xiangqin/dating-shared/gen/dating/interaction/v1"
	_ "github.com/go-sql-driver/mysql"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

func TestMySQLMatchingAndChat(t *testing.T) {
	dsn := os.Getenv("INTERACTION_TEST_MYSQL_DSN")
	if dsn == "" {
		t.Skip("set INTERACTION_TEST_MYSQL_DSN with migration 000005 applied")
	}
	db, err := sql.Open("mysql", dsn)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	s := NewServer(db)
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	alice, bob, carol := "m-"+newID(), "b-"+newID(), "z-"+newID()
	incomingOnly, outgoingOnly, outsider := "i-"+newID(), "o-"+newID(), newID()
	user := func(id string) context.Context {
		return metadata.NewIncomingContext(ctx, metadata.Pairs("x-user-id", id))
	}
	defer func() {
		for _, statement := range []string{
			"DELETE m FROM interaction_messages m JOIN interaction_pairs p USING (conversation_id) WHERE p.first_user_id = ? OR p.second_user_id = ?",
			"DELETE FROM interaction_pairs WHERE first_user_id = ? OR second_user_id = ?",
		} {
			if _, err := db.Exec(statement, alice, alice); err != nil {
				t.Errorf("cleanup: %v", err)
			}
		}
		if _, err := db.Exec("DELETE FROM interaction_requests WHERE actor_id IN (?, ?, ?, ?, ?)", alice, bob, carol, incomingOnly, outsider); err != nil {
			t.Errorf("cleanup: %v", err)
		}
	}()
	like := func(actor, peer, key string) (*pb.LikeResponse, error) {
		return s.Like(user(actor), &pb.LikeRequest{TargetUserId: peer, IdempotencyKey: key})
	}

	var results [2]*pb.LikeResponse
	var errs [2]error
	var group sync.WaitGroup
	group.Go(func() { results[0], errs[0] = like(alice, bob, "like") })
	group.Go(func() { results[1], errs[1] = like(bob, alice, "like") })
	group.Wait()
	for _, err := range errs {
		if err != nil {
			t.Fatal(err)
		}
	}
	if results[0].Matched == results[1].Matched {
		t.Fatalf("expected exactly one request to complete the match, got %v", results)
	}
	conversation := results[0].ConversationId + results[1].ConversationId
	replayed, err := like(alice, bob, "like")
	if err != nil || !proto.Equal(replayed, results[0]) {
		t.Fatalf("like replay changed: %v %v", replayed, err)
	}
	if _, err := like(alice, carol, "like"); status.Code(err) != codes.AlreadyExists {
		t.Fatalf("reused key: %v", err)
	}
	if _, err := like(alice, carol, "like-carol"); err != nil {
		t.Fatal(err)
	}
	if match, err := like(carol, alice, "like"); err != nil || !match.GetMatched() || match.GetConversationId() == conversation {
		t.Fatalf("second match: %v %v", match, err)
	}
	firstPage, err := s.ListMatches(user(alice), &pb.ListMatchesRequest{Limit: 1})
	if err != nil || len(firstPage.GetMatches()) != 1 || firstPage.GetMatches()[0].GetPeer().GetUserId() != carol || firstPage.GetNextCursor() == "" {
		t.Fatalf("match page 1: %v %v", firstPage, err)
	}
	secondPage, err := s.ListMatches(user(alice), &pb.ListMatchesRequest{Limit: 1, Cursor: firstPage.NextCursor})
	if err != nil || len(secondPage.GetMatches()) != 1 || secondPage.GetMatches()[0].GetPeer().GetUserId() != bob || secondPage.GetNextCursor() != "" {
		t.Fatalf("match page 2: %v %v", secondPage, err)
	}
	if _, err := like(incomingOnly, alice, "like"); err != nil {
		t.Fatal(err)
	}
	if _, err := like(alice, outgoingOnly, "like-outgoing"); err != nil {
		t.Fatal(err)
	}
	listLikes := func(direction, cursor string, limit uint32) *pb.ListLikesResponse {
		t.Helper()
		page, err := s.ListLikes(user(alice), &pb.ListLikesRequest{Direction: direction, Cursor: cursor, Limit: limit})
		if err != nil {
			t.Fatal(err)
		}
		return page
	}
	for direction, oneWayPeer := range map[string]string{"incoming": incomingOnly, "outgoing": outgoingOnly} {
		page := listLikes(direction, "", 1)
		items := page.GetLikes()
		if len(items) != 1 || items[0].GetPeer().GetUserId() != bob || !items[0].GetMatched() ||
			items[0].GetMatchId() != secondPage.Matches[0].MatchId || items[0].GetConversationId() != conversation || page.GetNextCursor() == "" {
			t.Fatalf("%s likes page 1: %v", direction, page)
		}
		page = listLikes(direction, page.NextCursor, 2)
		items = page.GetLikes()
		if len(items) != 2 || items[0].GetPeer().GetUserId() != oneWayPeer || items[0].GetMatched() ||
			items[0].GetMatchId() != "" || items[0].GetConversationId() != "" || items[1].GetPeer().GetUserId() != carol ||
			!items[1].GetMatched() || page.GetNextCursor() != "" {
			t.Fatalf("%s likes page 2: %v", direction, page)
		}
	}
	if _, err := s.ListLikes(user(alice), &pb.ListLikesRequest{}); status.Code(err) != codes.InvalidArgument {
		t.Fatalf("missing likes direction: %v", err)
	}
	incomingCursor := listLikes("incoming", "", 1).GetNextCursor()
	if _, err := s.ListLikes(user(alice), &pb.ListLikesRequest{Direction: "outgoing", Cursor: incomingCursor}); status.Code(err) != codes.InvalidArgument {
		t.Fatalf("cursor accepted for wrong direction: %v", err)
	}
	send := func(actor, key, clientID, text string) (*pb.SendMessageResponse, error) {
		return s.SendMessage(user(actor), &pb.SendMessageRequest{
			ConversationId: conversation, IdempotencyKey: key, ClientMessageId: clientID, Content: textContent(text),
		})
	}
	if _, err := send(outsider, "send", "one", "private"); status.Code(err) != codes.NotFound {
		t.Fatalf("nonmember send: %v", err)
	}
	if _, err := s.GetMessages(user(outsider), &inbox.GetMessagesRequest{ConversationId: conversation}); status.Code(err) != codes.NotFound {
		t.Fatalf("nonmember history: %v", err)
	}
	var messages [2]*pb.SendMessageResponse
	group.Go(func() { messages[0], errs[0] = send(alice, "send", "one", "你好！") })
	group.Go(func() { messages[1], errs[1] = send(bob, "send", "one", "Hi!") })
	group.Wait()
	for _, err := range errs {
		if err != nil {
			t.Fatal(err)
		}
	}
	if got := messages[0].GetAcceptedMessage().GetSequence() + messages[1].GetAcceptedMessage().GetSequence(); got != 3 {
		t.Fatalf("message sequences: %v", messages)
	}
	duplicate, err := send(alice, "send-new-key", "one", "你好！")
	if err != nil || !proto.Equal(duplicate, messages[0]) {
		t.Fatalf("client message dedupe: %v %v", duplicate, err)
	}
	if _, err := send(alice, "send-conflict", "one", "edited"); status.Code(err) != codes.AlreadyExists {
		t.Fatalf("client message conflict: %v", err)
	}
	history, err := s.GetMessages(user(bob), &inbox.GetMessagesRequest{ConversationId: conversation, Limit: 1})
	if err != nil || !history.GetHasMore() || history.GetHighWatermark() != 2 || len(history.GetMessages()) != 1 || history.GetMessages()[0].GetSequence() != 1 {
		t.Fatalf("history first page: %v %v", history, err)
	}
	history, err = s.GetMessages(user(bob), &inbox.GetMessagesRequest{ConversationId: conversation, AfterSequence: 1})
	if err != nil || history.GetHasMore() || len(history.GetMessages()) != 1 || history.GetMessages()[0].GetSequence() != 2 {
		t.Fatalf("history second page: %v %v", history, err)
	}
	for key, sequence := range map[string]uint64{"read": 10, "earlier": 2} {
		marked, err := s.MarkRead(user(bob), &inbox.MarkReadRequest{ConversationId: conversation, ReadSequence: sequence, IdempotencyKey: key})
		if err != nil || marked.GetReadSequence() != 2 {
			t.Fatalf("mark read: %v %v", marked, err)
		}
	}
	marked, err := s.MarkRead(user(bob), &inbox.MarkReadRequest{ConversationId: conversation, ReadSequence: 1, IdempotencyKey: "out-of-order"})
	if err != nil || marked.GetReadSequence() != 2 {
		t.Fatalf("read sequence decreased: %v %v", marked, err)
	}
	list, err := s.ListConversations(user(bob), &inbox.ListConversationsRequest{})
	if err != nil || len(list.GetConversations()) != 1 {
		t.Fatalf("inbox list: %v %v", list, err)
	}
	summary := list.Conversations[0]
	if summary.GetPeer().GetUserId() != alice || summary.GetReadSequence() != 2 ||
		summary.GetLatestSequence() != 2 || !proto.Equal(summary.GetLatestMessage(), history.Messages[0]) {
		t.Fatalf("conversation summary: %v", summary)
	}
	if block, err := s.Block(user(bob), &pb.BlockRequest{TargetUserId: alice, Blocked: true, IdempotencyKey: "block"}); err != nil || !block.GetBlocked() {
		t.Fatalf("block: %v %v", block, err)
	}
	for direction, oneWayPeer := range map[string]string{"incoming": incomingOnly, "outgoing": outgoingOnly} {
		list := listLikes(direction, "", 0).GetLikes()
		if len(list) != 2 || list[0].GetPeer().GetUserId() != oneWayPeer || list[1].GetPeer().GetUserId() != carol {
			t.Fatalf("blocked peer present in %s likes: %v", direction, list)
		}
	}
	if _, err := s.GetMessages(user(alice), &inbox.GetMessagesRequest{ConversationId: conversation}); status.Code(err) != codes.NotFound {
		t.Fatalf("blocked history: %v", err)
	}
	if _, err := send(alice, "blocked", "two", "private"); status.Code(err) != codes.NotFound {
		t.Fatalf("blocked send: %v", err)
	}
	list, err = s.ListConversations(user(bob), &inbox.ListConversationsRequest{})
	if err != nil || len(list.GetConversations()) != 0 {
		t.Fatalf("blocked inbox list: %v %v", list, err)
	}
	if block, err := s.Block(user(bob), &pb.BlockRequest{TargetUserId: alice, IdempotencyKey: "unblock"}); err != nil || block.GetBlocked() {
		t.Fatalf("unblock: %v %v", block, err)
	}
	if reply, err := send(alice, "send-next", "two", "restored"); err != nil || reply.GetAcceptedMessage().GetSequence() != 3 {
		t.Fatalf("unblocked send: %v %v", reply, err)
	}
}

func TestSendMessageRejectsNonText(t *testing.T) {
	s := NewServer(&sql.DB{})
	ctx := metadata.NewIncomingContext(context.Background(), metadata.Pairs("x-user-id", "alice"))
	_, err := s.SendMessage(ctx, &pb.SendMessageRequest{
		ConversationId: newID(), ClientMessageId: "id", IdempotencyKey: "key",
		Content: &common.MessageContent{Content: &common.MessageContent_Image{Image: &common.ImageContent{ObjectKey: "image"}}},
	})
	if status.Code(err) != codes.InvalidArgument {
		t.Fatalf("non-text message: %v", err)
	}
}
