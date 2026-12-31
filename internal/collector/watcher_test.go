package collector

import (
	"context"
	"os"
	"path/filepath"
	"testing"
	"time"
)

func TestWatchFileDetectsAppendedLine(t *testing.T){
	path:=filepath.Join(t.TempDir(),"test.log")

	if err:=os.WriteFile(path, []byte(""),0644);err!=nil{
		t.Fatal(err)
	}

	ctx,cancel:=context.WithCancel(context.Background())
	defer cancel()

	lines:=make(chan string, 1)
	done:=make(chan error, 1)

	go func(){
		done<-WatchLogFile(ctx,path,20*time.Millisecond, func(line string){
			lines<-line
		})
	}()

	time.Sleep(50 * time.Millisecond)

	file, err:=os.OpenFile(path, os.O_APPEND | os.O_WRONLY, 0644)
	if err!=nil{
		t.Fatal(err)
	}

	_,err=file.WriteString("2026-12-31 16:00:00 ERROR Test failure\n")
	file.Close()

	if err!=nil{
		t.Fatal(err)
	}

	select{
	case got :=<-lines:
		want:="2026-12-31 16:00:00 ERROR Test failure"
		if got!=want{
			t.Errorf("got %q, want %q", got, want)
		}
	case <-time.After(2*time.Second):
		t.Fatal("watcher did not detect appended line")
	}

	cancel()

	select {
	case err:=<-done:
		if err!=nil{
			t.Errorf("watcher returned error: %v", err)
		}

	case <-time.After(time.Second):
		t.Fatal("wacther did not stop after cancellation")
	}
}

func TestWatchFileWaitsForCompleteLine(t *testing.T) {
	path := filepath.Join(t.TempDir(), "test.log")
	if err := os.WriteFile(path, []byte(""), 0644); err != nil {
		t.Fatal(err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	lines := make(chan string, 1)
	done := make(chan error, 1)

	go func() {
		done <- WatchLogFile(ctx, path, 20*time.Millisecond, func(line string) {
			lines <- line
		})
	}()

	time.Sleep(50 * time.Millisecond)

	file, err := os.OpenFile(path, os.O_APPEND|os.O_WRONLY, 0644)
	if err != nil {
		t.Fatal(err)
	}

	_, err = file.WriteString("2026-12-31 16:10:00 ERROR Database")
	file.Close()
	if err != nil {
		t.Fatal(err)
	}

	select {
	case got := <-lines:
		t.Fatalf("received incomplete line: %q", got)
	case <-time.After(100 * time.Millisecond):
		// Correct: incomplete lines should not be emitted.
	}

	file, err = os.OpenFile(path, os.O_APPEND|os.O_WRONLY, 0644)
	if err != nil {
		t.Fatal(err)
	}

	_, err = file.WriteString(" connection failed\n")
	file.Close()
	if err != nil {
		t.Fatal(err)
	}

	select {
	case got := <-lines:
		want := "2026-12-31 16:10:00 ERROR Database connection failed"
		if got != want {
			t.Errorf("got %q, want %q", got, want)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("watcher did not emit completed line")
	}

	cancel()
	<-done
}

func TestWatchFileDetectsMultipleLines(t *testing.T) {
	path := filepath.Join(t.TempDir(), "test.log")
	if err := os.WriteFile(path, []byte(""), 0644); err != nil {
		t.Fatal(err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	lines := make(chan string, 2)
	done := make(chan error, 1)

	go func() {
		done <- WatchLogFile(ctx, path, 20*time.Millisecond, func(line string) {
			lines <- line
		})
	}()

	time.Sleep(50 * time.Millisecond)

	content := "2026-12-31 16:20:00 INFO Server started\n" +
		"2026-12-31 16:21:00 ERROR Connection failed\n"

	if err := os.WriteFile(path, []byte(content), 0644); err != nil {
		t.Fatal(err)
	}

	expected := []string{
		"2026-12-31 16:20:00 INFO Server started",
		"2026-12-31 16:21:00 ERROR Connection failed",
	}

	for _, want := range expected {
		select {
		case got := <-lines:
			if got != want {
				t.Errorf("got %q, want %q", got, want)
			}
		case <-time.After(2 * time.Second):
			t.Fatalf("watcher did not emit: %q", want)
		}
	}

	cancel()
	<-done
}

func TestWatchFileDetectsTruncation(t *testing.T) {
	path := filepath.Join(t.TempDir(), "test.log")

	if err := os.WriteFile(path, []byte(""), 0644); err != nil {
		t.Fatal(err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	lines := make(chan string, 2)
	done := make(chan error, 1)

	go func() {
		done <- WatchLogFile(ctx, path, 20*time.Millisecond, func(line string) {
			lines <- line
		})
	}()

	time.Sleep(50 * time.Millisecond)

	appendLog := func(content string) {
		file, err := os.OpenFile(path, os.O_APPEND|os.O_WRONLY, 0644)
		if err != nil {
			t.Fatal(err)
		}
		defer file.Close()

		if _, err := file.WriteString(content + "\n"); err != nil {
			t.Fatal(err)
		}
	}

	appendLog("2026-12-31 16:30:00 INFO First entry")

	select {
	case got := <-lines:
		if got != "2026-12-31 16:30:00 INFO First entry" {
			t.Fatalf("unexpected first entry: %q", got)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("first entry not detected")
	}

	// Simulate the application clearing its log file.
	if err := os.WriteFile(path, []byte(""), 0644); err != nil {
		t.Fatal(err)
	}

	time.Sleep(50 * time.Millisecond)

	appendLog("2026-12-31 16:31:00 INFO Entry after truncation")

	select {
	case got := <-lines:
		want := "2026-12-31 16:31:00 INFO Entry after truncation"
		if got != want {
			t.Errorf("got %q, want %q", got, want)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("watcher did not detect entry after truncation")
	}

	cancel()
	<-done
}