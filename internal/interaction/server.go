package interaction

import (
	"context"

	pb "github.com/99xiangqin/dating-shared/gen/dating/interaction/v1"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// Server is the interaction domain boundary. Business handlers are intentionally unimplemented.
type Server struct {
	pb.UnimplementedInteractionServiceServer
}

func (*Server) Like(context.Context, *pb.LikeRequest) (*pb.LikeResponse, error) {
	return nil, status.Error(codes.Unimplemented, "interaction.Like is not implemented")
}

func (*Server) ListMatches(context.Context, *pb.ListMatchesRequest) (*pb.ListMatchesResponse, error) {
	return nil, status.Error(codes.Unimplemented, "interaction.ListMatches is not implemented")
}

func (*Server) Block(context.Context, *pb.BlockRequest) (*pb.BlockResponse, error) {
	return nil, status.Error(codes.Unimplemented, "interaction.Block is not implemented")
}

func (*Server) SendMessage(context.Context, *pb.SendMessageRequest) (*pb.SendMessageResponse, error) {
	return nil, status.Error(codes.Unimplemented, "interaction.SendMessage is not implemented")
}
