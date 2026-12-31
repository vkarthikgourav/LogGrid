package storage

import (
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"

	logpb "github.com/vkarthikgourav/distributed-log-system/proto"
)

func TestStoreSave(t *testing.T) {
	path := filepath.Join(t.TempDir(), "logs.jsonl")

	store, err := NewStore(path)
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()

	entry := &logpb.LogEntry{
		Timestamp: "2026-12-31 17:00:00",
		Level:     "INFO",
		Message:   "Server started",
	}

	if err := store.Save(entry); err != nil {
		t.Fatal(err)
	}

	if err := store.Close(); err != nil {
		t.Fatal(err)
	}

	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}

	var saved logpb.LogEntry
	if err := json.Unmarshal(
		[]byte(strings.TrimSpace(string(data))),
		&saved,
	); err != nil {
		t.Fatal(err)
	}

	if saved.GetMessage() != "Server started" {
		t.Errorf("message = %q, want Server started", saved.GetMessage())
	}
}

func TestStoreSaveMultipleEntries(t *testing.T) {
	path := filepath.Join(t.TempDir(), "logs.jsonl")

	store, err := NewStore(path)
	if err != nil {
		t.Fatal(err)
	}

	entries := []*logpb.LogEntry{
		{Level: "INFO", Message: "First log"},
		{Level: "ERROR", Message: "Second log"},
	}

	for _, entry := range entries {
		if err := store.Save(entry); err != nil {
			t.Fatal(err)
		}
	}

	if err := store.Close(); err != nil {
		t.Fatal(err)
	}

	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}

	lines := strings.Split(strings.TrimSpace(string(data)), "\n")

	if len(lines) != 2 {
		t.Errorf("saved %d lines, want 2", len(lines))
	}
}

func TestStoreConcurrentWrites(t *testing.T) {
	path := filepath.Join(t.TempDir(), "logs.jsonl")

	store, err := NewStore(path)
	if err != nil {
		t.Fatal(err)
	}

	var wg sync.WaitGroup

	for i := 0; i < 20; i++ {
		wg.Add(1)

		go func(i int) {
			defer wg.Done()

			entry := &logpb.LogEntry{
				Level:   "INFO",
				Message: "Concurrent log",
			}

			if err := store.Save(entry); err != nil {
				t.Errorf("Save failed: %v", err)
			}
		}(i)
	}

	wg.Wait()

	if err := store.Close(); err != nil {
		t.Fatal(err)
	}

	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}

	lines := strings.Split(strings.TrimSpace(string(data)), "\n")

	if len(lines) != 20 {
		t.Errorf("saved %d entries, want 20", len(lines))
	}
}
