package main

import (
	"fmt"
	"log"
	"time"

	"github.com/vkarthikgourav/distributed-log-system/internal/collector"
	"github.com/vkarthikgourav/distributed-log-system/internal/processor"
)

func main() {
	fmt.Println("Starting Log Collector")

	jobs := make(chan string, 100)

	processor.StartWorkers(3, jobs, func(line string) {

		fmt.Println("START: ",line)
		time.Sleep(2 * time.Second)
		fmt.Println("DONE:", line)

		entry, err := collector.ParseLine(line)

		if err != nil {
			log.Println(err)
			return
		}

		fmt.Printf(
			"[%s] %s: %s\n",
			entry.Timestamp,
			entry.Level,
			entry.Message,
		)
		
	})

	err := collector.WatchLogFile(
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
