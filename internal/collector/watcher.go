package collector

import (
	"io"
	"os"
	"strings"
	"time"
)

func WatchLogFile(path string, interval time.Duration, onLine func(string)) error {
	var offset int64

	for {
		file, err := os.Open(path)

		if err != nil {
			return err
		}

		info, err := file.Stat()

		if err != nil {
			file.Close()
			return err
		}

		if info.Size() < offset {
			offset = 0
		}

		_, err = file.Seek(offset, io.SeekStart)
		if err != nil {
			file.Close()
			return err
		}

		data, err := io.ReadAll(file)
		file.Close()

		if err != nil {
			return err
		}

		lastNewline := strings.LastIndex(string(data), "\n")

		if lastNewline >= 0 {
			content := string(data[:lastNewline+1])
			lines := strings.Split(content, "\n")

			for _, line := range lines {
				if line != "" {
					onLine(strings.TrimSuffix(line, "\r"))
				}
			}

			offset += int64(lastNewline + 1)
		}

		time.Sleep(interval)
	}
}
