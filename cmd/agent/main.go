package main

import (
	"context"
	"flag"
	"log"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/vkarthikgourav/distributed-log-system/internal/collector"
	"github.com/vkarthikgourav/distributed-log-system/internal/processor"
	"github.com/vkarthikgourav/distributed-log-system/internal/transport"
	logpb "github.com/vkarthikgourav/distributed-log-system/proto"
)

func main() {

	hostname, err := os.Hostname()

	if err != nil {
		log.Fatal("Unable to get hostname: ", err)
	}

	machineID := flag.String("machine", hostname, "Machine identifier")
	applicationID := flag.String("app", "default-app", "Application identifier")
	logFile := flag.String("file", "sample.log", "Path to log file")
	serverAdress := flag.String("server", "locahost:50051", "Central server address")

	flag.Parse()

	log.Println("Starting LogGrid Agent")
	log.Println("Machine:", *machineID)
	log.Println("Application: ", *applicationID)
	log.Println("Log file: ", *logFile)
	log.Println("Server: ", *serverAdress)

	log.Println("Starting LogGrid Agent")

	ctx, stop := signal.NotifyContext(
		context.Background(),
		os.Interrupt,
		syscall.SIGTERM,
	)

	defer stop()

	client, err := transport.NewLogClient(*serverAdress)

	if err != nil {
		log.Fatal(err)
	}
	defer client.Close()

	jobs := make(chan string, 100)
	logEntries := make(chan *logpb.LogEntry, 100)

	batcherDone := make(chan struct{})

	go func() {
		defer close(batcherDone)

		const batchSize = 10

		ticker := time.NewTicker(2 * time.Second)
		defer ticker.Stop()

		batch := make([]*logpb.LogEntry, 0, batchSize)

		flush := func() {
			if len(batch) == 0 {
				return
			}

			sendCtx, cancel := context.WithTimeout(
				context.Background(),
				20*time.Second,
			)

			err := client.SendLogsWithRetry(sendCtx, batch)
			cancel()

			if err != nil {
				log.Println("Batch sending failed; retaining batch for retry", err)
				return
			}

			log.Printf("Successfully sent batch of %d logs", len(batch))
			batch = make([]*logpb.LogEntry, 0, batchSize)

		}

		for {
			select {
			case entry, ok := <-logEntries:
				if !ok {
					flush()
					return
				}
				batch = append(batch, entry)

				if len(batch) >= batchSize {
					flush()
				}

			case <-ticker.C:
				flush()
			}
		}
	}()

	workersDone := processor.StartWorkers(3, jobs, func(line string) {
		entry, err := collector.ParseLine(line)

		if err != nil {
			log.Println(err)
			return
		}

		protoEntry := &logpb.LogEntry{
			Timestamp:     entry.Timestamp,
			Level:         entry.Level,
			Message:       entry.Message,
			MachineId:     *machineID,
			ApplicationId: *applicationID,
			FilePath:      *logFile,
		}

		logEntries <- protoEntry
	})

	err = collector.WatchLogFile(
		ctx,
		*logFile,
		time.Second,
		func(line string) {
			jobs <- line
		},
	)

	if err != nil {
		log.Println("Log watcher stopped: ", err)
	}

	close(jobs)
	workersDone.Wait()

	close(logEntries)

	<-batcherDone

	log.Println("LogGrid Agent shut down gracefully")
}
