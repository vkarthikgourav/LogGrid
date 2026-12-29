package transport

import (
	"context"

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

func (c *LogClient) Close() error {
	return c.conn.Close()
}
