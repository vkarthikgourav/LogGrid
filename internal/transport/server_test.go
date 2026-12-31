package transport

import (
	"context"
	"net"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/vkarthikgourav/distributed-log-system/internal/storage"
	logpb "github.com/vkarthikgourav/distributed-log-system/proto"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/test/bufconn"
)

func startTestServer(t *testing.T) (logpb.LogServiceClient, string) {
	t.Helper()

	listener := bufconn.Listen(1024 * 1024)

	path := filepath.Join(t.TempDir(), "logs.jsonl")

	store, err := storage.NewStore(path)
	if err != nil {
		t.Fatal(err)
	}

	server := grpc.NewServer()
	logpb.RegisterLogServiceServer(server, NewLogServer(store))

	go func() {
		_ = server.Serve(listener)
	}()

	ctx := context.Background()

	conn, err := grpc.DialContext(
		ctx,
		"bufnet",
		grpc.WithContextDialer(func(context.Context, string) (net.Conn, error) {
			return listener.Dial()
		}),
		grpc.WithTransportCredentials(insecure.NewCredentials()),
	)
	if err != nil {
		t.Fatal(err)
	}

	t.Cleanup(func() {
		conn.Close()
		server.Stop()
		listener.Close()
		store.Close()
	})

	return logpb.NewLogServiceClient(conn), path
}

func TestSendLogs(t *testing.T) {
	client, path := startTestServer(t)

	stream, err := client.SendLogs(context.Background())
	if err != nil {
		t.Fatal(err)
	}

	entries := []*logpb.LogEntry{
		{
			Timestamp: "2026-12-31 17:00:00",
			Level:     "INFO",
			Message:   "Server started",
		},
		{
			Timestamp: "2026-12-31 17:01:00",
			Level:     "ERROR",
			Message:   "Database failed",
		},
	}

	for _, entry := range entries {
		if err := stream.Send(entry); err != nil {
			t.Fatal(err)
		}
	}

	if err:=stream.CloseSend();err!=nil{
		t.Fatal(err)
	}

	response,err:=stream.CloseAndRecv()
	if err!=nil{
		t.Fatal(err)
	}

	if response.GetStatus() != "success" {
		t.Errorf("status = %q, want success", response.GetStatus())
	}

	if response.GetReceievedCount() != 2 {
		t.Errorf("received count = %d, want 2",
			response.GetReceievedCount())
	}

	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}

	if !strings.Contains(string(data), "Server started") {
		t.Error("Server started log was not persisted")
	}

	if !strings.Contains(string(data), "Database failed") {
		t.Error("Database failed log was not persisted")
	}
}

func TestSendEmptyLogs(t *testing.T) {
	client, _ := startTestServer(t)

	stream, err := client.SendLogs(context.Background())
	if err != nil {
		t.Fatal(err)
	}

	response, err := stream.CloseAndRecv()
	if err != nil {
		t.Fatal(err)
	}

	if response.GetStatus() != "success" {
		t.Errorf("status = %q, want success", response.GetStatus())
	}

	if response.GetReceievedCount() != 0 {
		t.Errorf("received count = %d, want 0",
			response.GetReceievedCount())
	}
}
