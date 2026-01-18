/*
Title: High-Throughput Log Aggregator
Description: A log ingestion service that processes large volumes of log events efficiently.

Requirements
Input: stream of log lines 
Each log line format:
```
  <timestamp>|<level>|<service>|<message>
  ```
Example:
```
    2026-01-15T12:01:02Z|INFO|auth|user logged in
    ```

  ### Functional Requirements

1. Parse log lines
2. Count logs per service per level
3. Support concurrent processing
4. Be able to handle millions of log lines without loading everything into memory
5. Return aggregated stats

*/

package main

import (
	"bufio"
	"context"
	"fmt"
	"io"
	"os"
	"strings"
	"sync"
)

type LogEntry struct {
	Timestamp string
	Level     string
	Service   string
	Message   string
}

func ParseLogLine(line string) (*LogEntry, error) {
	parts := strings.SplitN(line, "|", 4)
	if len(parts) != 4 {
		return nil, fmt.Errorf("invalid log format")
	}

	return &LogEntry{
		Timestamp: parts[0],
		Level:     parts[1],
		Service:   parts[2],
		Message:   parts[3],
	}, nil
}

type Aggregator struct {
	mu     sync.Mutex
	counts map[string]map[string]int
}

func NewAggregator() *Aggregator {
	return &Aggregator{
		counts: make(map[string]map[string]int),
	}
}

func (a *Aggregator) Add(entry *LogEntry) {
	a.mu.Lock()
	defer a.mu.Unlock()

	service := entry.Service
	level := entry.Level

	if _, ok := a.counts[service]; !ok {
		a.counts[service] = make(map[string]int)
	}
	a.counts[service][level]++
}

func AggregateLogs(
	ctx context.Context,
	r io.Reader,
	workers int,
) (map[string]map[string]int, error) {

	lineCh := make(chan string, workers*4)
	agg := NewAggregator()

	var wg sync.WaitGroup

	// Worker pool
	wg.Add(workers)
	for i := 0; i < workers; i++ {
		go func() {
			defer wg.Done()

			for {
				select {
				case <-ctx.Done():
					return
				case line, ok := <-lineCh:
					if !ok {
						return
					}

					entry, err := ParseLogLine(line)
					if err != nil {
						// Skip malformed lines
						continue
					}
					agg.Add(entry)
				}
			}
		}()
	}

	// Reader (single goroutine, I/O bound)
	scanner := bufio.NewScanner(r)

	// Increase max token size (important for logs)
	const maxLineSize = 1024 * 1024 // 1MB
	buf := make([]byte, 0, 64*1024)
	scanner.Buffer(buf, maxLineSize)

	for scanner.Scan() {
		select {
		case <-ctx.Done():
			close(lineCh)
			wg.Wait()
			return nil, ctx.Err()
		case lineCh <- scanner.Text():
		}
	}

	close(lineCh)
	wg.Wait()

	if err := scanner.Err(); err != nil {
		return nil, err
	}

	return agg.counts, nil
}

func main() {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	file, err := os.Open("logs.txt")
	if err != nil {
		panic(err)
	}
	defer file.Close()

	workers := 8

	result, err := AggregateLogs(ctx, file, workers)
	if err != nil {
		fmt.Println("aggregation failed:", err)
		return
	}

	fmt.Println(result)
}



