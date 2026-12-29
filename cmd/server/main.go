package main

import (
	"log"
	"net"

	"github.com/vkarthikgourav/distributed-log-system/internal/transport"
	logpb "github.com/vkarthikgourav/distributed-log-system/proto"
	"google.golang.org/grpc"
)

func main() {
	// Listen for incoming connections on port 50051.
	listener, err := net.Listen("tcp", ":50051")
	if err != nil {
		log.Fatalf("Failed to listen: %v", err)
	}

	// Creating a gRPC server.
	grpcServer := grpc.NewServer()

	// Register LogServer implementation.
	logpb.RegisterLogServiceServer(grpcServer, &transport.LogServer{})

	log.Println("LogGrid gRPC server running on port 50051")

	// Start accepting connections.
	if err := grpcServer.Serve(listener); err != nil {
		log.Fatalf("Failed to serve: %v", err)
	}
}
