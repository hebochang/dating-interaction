package main

import (
	"github.com/99xiangqin/dating-interaction/internal/game"
	"github.com/99xiangqin/dating-interaction/internal/interaction"
	"github.com/99xiangqin/dating-shared/config"
	"github.com/99xiangqin/dating-shared/dependencies"
	gamev1 "github.com/99xiangqin/dating-shared/gen/dating/game/v1"
	inboxv1 "github.com/99xiangqin/dating-shared/gen/dating/inbox/v1"
	interactionv1 "github.com/99xiangqin/dating-shared/gen/dating/interaction/v1"
	"github.com/99xiangqin/dating-shared/service"
	"google.golang.org/grpc"
)

func main() {
	service.RunRPCWithClients("interaction", register)
}

func register(server *grpc.Server, _ config.Config, clients *dependencies.Clients) {
	interactionServer := interaction.NewServer(clients.DB)
	interactionv1.RegisterInteractionServiceServer(server, interactionServer)
	inboxv1.RegisterInboxServiceServer(server, interactionServer)
	gamev1.RegisterGameServiceServer(server, &game.Server{})
}
