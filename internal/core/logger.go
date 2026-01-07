package core

import (
	"fmt"
	"os"
	"sync"
	"time"
)

var Log *AsyncLogger

type LogEntry struct {
	Context string
	Err     error
	Time    time.Time
	IsFatal bool
}

type AsyncLogger struct {
	ch   chan LogEntry
	wg   sync.WaitGroup
	file *os.File
	mu   sync.Mutex
}

func InitLogger(filename string) {
	f, err := os.OpenFile(filename, os.O_APPEND|os.O_CREATE|os.O_WRONLY, 0644)
	if err != nil {
		fmt.Printf("Failed to open log: %v\n", err)
		os.Exit(1)
	}

	Log = &AsyncLogger{
		ch:   make(chan LogEntry, 100),
		file: f,
	}

	Log.wg.Add(1)
	go Log.process()
}

func (l *AsyncLogger) process() {
	defer l.wg.Done()
	for entry := range l.ch {
		ts := entry.Time.Format(time.RFC3339)
		msg := fmt.Sprintf("[%s] %s: %v\n", ts, entry.Context, entry.Err)
		l.file.WriteString(msg)

		if entry.IsFatal {
			l.file.Sync()
			l.file.Close()
			fmt.Printf("\nFATAL ERROR: %s - %v\n", entry.Context, entry.Err)
			os.Exit(1)
		}
	}
}

func (l *AsyncLogger) Error(ctx string, err error) {
	select {
	case l.ch <- LogEntry{Context: ctx, Err: err, Time: time.Now()}:
	default:
		fmt.Println("Log buffer full, dropping error:", ctx)
	}
}

func (l *AsyncLogger) Fatal(ctx string, err error) {
	l.ch <- LogEntry{Context: ctx, Err: err, Time: time.Now(), IsFatal: true}
	time.Sleep(100 * time.Millisecond)
}

func CloseLogger() {
	if Log != nil {
		close(Log.ch)
		Log.wg.Wait()
		Log.file.Close()
	}
}
