package main

import (
	"context"
	"log"
	"net"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/vkarthikgourav/distributed-log-system/internal/transport"
	logpb "github.com/vkarthikgourav/distributed-log-system/proto"
	"google.golang.org/grpc"

	"github.com/vkarthikgourav/distributed-log-system/internal/storage"
)

func main() {

	listener, err := net.Listen("tcp", ":50051")

	if err != nil {
		log.Fatalf("Failed to listen: %v", err)
	}

	store, err := storage.NewStore("logs.jsonl")

	if err != nil {
		log.Fatalf("Failed to intialize storage: %v", err)
	}

	defer store.Close()

	grpcServer := grpc.NewServer()

	logpb.RegisterLogServiceServer(
		grpcServer, transport.NewLogServer(store),
	)

	ctx, stop := signal.NotifyContext(
		context.Background(),
		os.Interrupt,
		syscall.SIGTERM,
	)

	defer stop()

	go func() {
		<-ctx.Done()

		log.Println("Shutdown signal received")

		shutdownCtx, cancel := context.WithTimeout(
			context.Background(),
			10*time.Second,
		)

		defer cancel()

		done := make(chan struct{})

		go func() {
			grpcServer.GracefulStop()
			close(done)
		}()

		select {
		case <-done:
			log.Println("gRPC server stopped gracefully")
		case <-shutdownCtx.Done():
			log.Println("Gracefult shutdown timed out; forcing stop")
			grpcServer.Stop()
		}
	}()

	log.Println("LogGrid gRPC server running on port 50051")

	if err := grpcServer.Serve(listener); err != nil {
		log.Printf("gRPC server stopped: %v", err)
	}

}
