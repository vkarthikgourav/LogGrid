package main

import (
	"context"
	"log"
	"time"

	"github.com/vkarthikgourav/distributed-log-system/internal/collector"
	"github.com/vkarthikgourav/distributed-log-system/internal/processor"
	"github.com/vkarthikgourav/distributed-log-system/internal/transport"
	logpb "github.com/vkarthikgourav/distributed-log-system/proto"
)

func main() {
	log.Println("Starting Log Collector")

	jobs := make(chan string, 100)

	client, err := transport.NewLogClient("localhost:50051")
	if err != nil {
		log.Fatal(err)
	}
	defer client.Close()

	processor.StartWorkers(3, jobs, func(line string) {
		entry, err := collector.ParseLine(line)
		if err != nil {
			log.Println(err)
			return
		}

		protoEntry := &logpb.LogEntry{
			Timestamp: entry.Timestamp,
			Level:     entry.Level,
			Message:   entry.Message,
		}

		err = client.SendLogs(
			context.Background(),
			[]*logpb.LogEntry{protoEntry},
		)

		if err != nil {
			log.Println("Failed to send log: ", err)
		}
	})

	err = collector.WatchLogFile(
		"sample.log",
		time.Second,
		func(line string) {
			jobs <- line
		},
	)

	if err != nil {
		log.Fatal(err)
	}
}
