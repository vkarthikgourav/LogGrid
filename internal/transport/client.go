package transport

import (
	"context"
	"log"
	"time"

	logpb "github.com/vkarthikgourav/distributed-log-system/proto"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

type LogClient struct {
	client logpb.LogServiceClient
	conn   *grpc.ClientConn
}

func NewLogClient(address string) (*LogClient, error) {
	conn, err := grpc.NewClient(
		address, grpc.WithTransportCredentials(insecure.NewCredentials()),
	)

	if err != nil {
		return nil, err
	}

	client := logpb.NewLogServiceClient(conn)

	return &LogClient{
		client: client,
		conn:   conn,
	}, nil

}

func (c *LogClient) SendLogs(ctx context.Context, entries []*logpb.LogEntry) error {
	stream, err := c.client.SendLogs(ctx)

	if err != nil {
		return err
	}

	for _, entry := range entries {
		if err := stream.Send(entry); err != nil {
			return err
		}
	}

	_, err = stream.CloseAndRecv()
	return err
}

func (c *LogClient) SendLogsWithRetry(ctx context.Context, entries []*logpb.LogEntry) error {
	maxAttempts := 3
	var err error

	for attempt := 1; attempt <= maxAttempts; attempt++ {
		sendCtx, cancel := context.WithTimeout(
			ctx,
			5*time.Second,
		)

		err = c.SendLogs(sendCtx, entries)
		cancel()

		if err == nil {
			return nil
		}
		log.Printf("Batch attempt %d failed: %v", attempt, err)

		if attempt < maxAttempts {
			delay := time.Duration(1<<(attempt-1)) * time.Second
			timer := time.NewTimer(delay)

			select {
			case <-ctx.Done():
				timer.Stop()
				return ctx.Err()

			case <-timer.C:
			}
		}
	}

	return err

}

func (c *LogClient) Close() error {
	return c.conn.Close()
}
