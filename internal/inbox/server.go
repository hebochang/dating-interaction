package inbox

import (
	"context"

	pb "github.com/99xiangqin/dating-shared/gen/dating/inbox/v1"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// Server is the inbox domain boundary. Business handlers are intentionally unimplemented.
type Server struct {
	pb.UnimplementedInboxServiceServer
}

func (*Server) ListConversations(context.Context, *pb.ListConversationsRequest) (*pb.ListConversationsResponse, error) {
	return nil, status.Error(codes.Unimplemented, "inbox.ListConversations is not implemented")
}

func (*Server) GetMessages(context.Context, *pb.GetMessagesRequest) (*pb.GetMessagesResponse, error) {
	return nil, status.Error(codes.Unimplemented, "inbox.GetMessages is not implemented")
}

func (*Server) MarkRead(context.Context, *pb.MarkReadRequest) (*pb.MarkReadResponse, error) {
	return nil, status.Error(codes.Unimplemented, "inbox.MarkRead is not implemented")
}
