package collector

import (
	"fmt"
	"strings"

	"github.com/vkarthikgourav/distributed-log-system/internal/logentry"
)

func ParseLine(line string) (logentry.LogEntry, error) {
	fields := strings.Fields(line)

	if len(fields) < 4 {
		return logentry.LogEntry{}, fmt.Errorf("invalid log entry: %s", line)
	}

	entry := logentry.LogEntry{
		Timestamp: fields[0] + " " + fields[1],
		Level:     fields[2],
		Message:   strings.Join(fields[3:], " "),
	}

	return entry, nil

}
