package transport

import (
	"io"
	"log"

	"github.com/vkarthikgourav/distributed-log-system/internal/storage"
	logpb "github.com/vkarthikgourav/distributed-log-system/proto"
	"google.golang.org/grpc"
)

type LogServer struct {
	logpb.UnimplementedLogServiceServer
	store *storage.Store
}

func NewLogServer(store *storage.Store) *LogServer {
	return &LogServer{
		store: store,
	}
}

func (s *LogServer) SendLogs(
	stream grpc.ClientStreamingServer[logpb.LogEntry, logpb.LogResponse],
) error {
	var count int32

	for {
		entry, err := stream.Recv()

		if err == io.EOF {
			break
		}

		if err != nil {
			return err
		}

		if entry == nil {
			continue
		}

		log.Printf("[Machine: %s] [Application: %s] [File: %s] [%s] %s: %s",
			entry.GetMachineId(),
			entry.GetApplicationId(),
			entry.GetFilePath(),
			entry.GetTimestamp(),
			entry.GetLevel(),
			entry.GetMessage(),
		)

		if err := s.store.Save(entry); err != nil {
			return err
		}

		count++
	}

	return stream.SendAndClose(&logpb.LogResponse{
		Status:         "success",
		ReceievedCount: count,
	})
}
