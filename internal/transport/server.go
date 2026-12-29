package transport

import (
	"io"
	"log"

	logpb "github.com/vkarthikgourav/distributed-log-system/proto"
	"google.golang.org/grpc"
)

type LogServer struct {
	logpb.UnimplementedLogServiceServer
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

		log.Printf("[%s] %s: %s",
			entry.GetTimestamp(),
			entry.GetLevel(),
			entry.GetMessage(),
		)

		count++
	}

	return stream.SendAndClose(&logpb.LogResponse{
		Status:         "success",
		ReceievedCount: count,
	})
}
