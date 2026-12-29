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

	log.Println("Starting LogGrid Agent")

	client, err := transport.NewLogClient("localhost:50051")

	if err != nil {
		log.Fatal(err)
	}
	defer client.Close()

	jobs := make(chan string, 100)
	logEntries := make(chan *logpb.LogEntry, 100)

	go func() {
		const batchSize = 10

		ticker := time.NewTicker(2 * time.Second)
		defer ticker.Stop()

		batch := make([]*logpb.LogEntry, 0, batchSize)

		flush := func() {
			if len(batch) == 0 {
				return
			}

			ctx, cancel := context.WithTimeout(
				context.Background(),
				5*time.Second,
			)

			err := client.SendLogs(ctx, batch)
			cancel()

			if err != nil {
				log.Println("Failed to send batch:", err)
			} else {
				log.Printf("Sent batch of %d logs", len(batch))
			}

			batch = make([]*logpb.LogEntry, 0, batchSize)

		}

		for {
			select {
			case entry := <-logEntries:
				batch = append(batch, entry)

				if len(batch) >= batchSize {
					flush()
				}

			case <-ticker.C:
				flush()
			}
		}
	}()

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

		logEntries <- protoEntry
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
