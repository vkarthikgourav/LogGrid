package storage

import (
	"os"
	"sync"

	logpb "github.com/vkarthikgourav/distributed-log-system/proto"
	"google.golang.org/protobuf/encoding/protojson"
)

type Store struct {
	mu   sync.Mutex
	file *os.File
}

func NewStore(path string) (*Store, error) {
	file, err := os.OpenFile(
		path, os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0644)

	if err != nil {
		return nil, err
	}

	return &Store{file: file}, nil
}

func (s *Store) Save(entry *logpb.LogEntry) error {
	s.mu.Lock()
	defer s.mu.Unlock()

	data, err := protojson.Marshal(entry)

	if err != nil {
		return err
	}
	data = append(data, '\n')

	_, err = s.file.Write(data)
	return err
}

func (s *Store) Close() error {
	s.mu.Lock()
	defer s.mu.Unlock()

	return s.file.Close()
}
