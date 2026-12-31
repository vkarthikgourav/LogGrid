package processor

import (
	"sync/atomic"
	"testing"
)

func TestStartWorkers(t *testing.T) {
	jobs := make(chan string, 5)

	var processed atomic.Int32

	workersDone := StartWorkers(3, jobs, func(line string) {
		processed.Add(1)
	})

	for i := 0; i < 5; i++ {
		jobs <- "test log"
	}

	close(jobs)

	workersDone.Wait()

	if got := processed.Load(); got != 5 {
		t.Errorf("processed %d jobs, want 5", got)
	}
}
