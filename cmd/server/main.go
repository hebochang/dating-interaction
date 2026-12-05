package main

import (
	"context"
	"errors"
	"os"
	"strings"
	"time"

	"github.com/99xiangqin/dating-interaction/internal/game"
	"github.com/99xiangqin/dating-interaction/internal/interaction"
	"github.com/99xiangqin/dating-shared/chatstore"
	"github.com/99xiangqin/dating-shared/config"
	"github.com/99xiangqin/dating-shared/dependencies"
	gamev1 "github.com/99xiangqin/dating-shared/gen/dating/game/v1"
	inboxv1 "github.com/99xiangqin/dating-shared/gen/dating/inbox/v1"
	interactionv1 "github.com/99xiangqin/dating-shared/gen/dating/interaction/v1"
	"github.com/99xiangqin/dating-shared/service"
	"google.golang.org/grpc"
)

func main() {
	service.RunRPCWithSetup("interaction", prepare)
}

func register(server *grpc.Server, _ config.Config, clients *dependencies.Clients) {
	bind(server, interaction.NewServer(clients.DB))
}

func prepare(c config.Config, clients *dependencies.Clients) (func(*grpc.Server), func(), error) {
	interactionServer := interaction.NewServer(clients.DB)
	brokers := strings.TrimSpace(os.Getenv("CHAT_KAFKA_BROKERS"))
	if brokers == "" {
		return func(server *grpc.Server) { bind(server, interactionServer) }, nil, nil
	}
	if !c.Dependencies.Kafka.Enabled || clients.KafkaTransport == nil {
		return nil, nil, errors.New("enable the Kafka dependency to use distributed chat")
	}
	chatClients := *clients
	chatClients.Brokers = strings.Split(brokers, ",")
	for index, broker := range chatClients.Brokers {
		broker = strings.TrimSpace(broker)
		if broker == "" {
			return nil, nil, errors.New("empty distributed chat broker address")
		}
		chatClients.Brokers[index] = broker
	}
	open, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	store, err := chatstore.Open(open)
	cancel()
	if err != nil {
		return nil, nil, errors.New("distributed chat storage unavailable")
	}
	stopChat, err := interactionServer.EnableChat(context.Background(), &chatClients, store)
	if err != nil {
		store.Close()
		return nil, nil, err
	}
	return func(server *grpc.Server) { bind(server, interactionServer) }, func() {
		stopChat()
		store.Close()
	}, nil
}

func bind(server *grpc.Server, interactionServer *interaction.Server) {
	interactionv1.RegisterInteractionServiceServer(server, interactionServer)
	inboxv1.RegisterInboxServiceServer(server, interactionServer)
	gamev1.RegisterGameServiceServer(server, &game.Server{})
}
