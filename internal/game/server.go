package game

import (
	"context"

	pb "github.com/99xiangqin/dating-shared/gen/dating/game/v1"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// Server 是游戏域边界。业务处理器有意暂不实现。
type Server struct {
	pb.UnimplementedGameServiceServer
}

func (*Server) CreateRoom(context.Context, *pb.CreateRoomRequest) (*pb.RoomView, error) {
	return nil, status.Error(codes.Unimplemented, "game.CreateRoom is not implemented")
}

func (*Server) SubmitAnswer(context.Context, *pb.SubmitAnswerRequest) (*pb.RoomView, error) {
	return nil, status.Error(codes.Unimplemented, "game.SubmitAnswer is not implemented")
}

func (*Server) GetRoom(context.Context, *pb.GetRoomRequest) (*pb.RoomView, error) {
	return nil, status.Error(codes.Unimplemented, "game.GetRoom is not implemented")
}
