package main

import (
	"github.com/99xiangqin/dating-interaction/internal/game"
	"github.com/99xiangqin/dating-interaction/internal/inbox"
	"github.com/99xiangqin/dating-interaction/internal/interaction"
	gamev1 "github.com/99xiangqin/dating-shared/gen/dating/game/v1"
	inboxv1 "github.com/99xiangqin/dating-shared/gen/dating/inbox/v1"
	interactionv1 "github.com/99xiangqin/dating-shared/gen/dating/interaction/v1"
	"github.com/99xiangqin/dating-shared/service"
	"google.golang.org/grpc"
)

func main() {
	service.RunRPC("interaction", register)
}

func register(server *grpc.Server) {
	interactionv1.RegisterInteractionServiceServer(server, &interaction.Server{})
	inboxv1.RegisterInboxServiceServer(server, &inbox.Server{})
	gamev1.RegisterGameServiceServer(server, &game.Server{})
}
