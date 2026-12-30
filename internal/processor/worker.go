package processor

import "sync"

func StartWorkers(
	workerCount int,
	jobs <-chan string,
	handler func(string),
) *sync.WaitGroup {

	var wg sync.WaitGroup
	wg.Add(workerCount)

	for i := 0; i < workerCount; i++ {
		go func() {
			defer wg.Done()

			for line := range jobs {
				handler(line)
			}
		}()
	}

	return &wg
}
