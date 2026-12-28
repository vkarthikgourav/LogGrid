package processor

func StartWorkers(workerCount int, jobs <-chan string, handler func(string)) {
	for i := 0; i < workerCount; i++ {
		go func() {
			for line := range jobs {
				handler(line)
			}
		}()
	}
}
