// Naive and non scalable solution.
package main 

import (
	"bufio"
	"context"
	"fmt"
	"io"
	"os"
	"strings"
)

type LogEntry struct {
	Timestamp 	string
	Level 		string
	Service 	string 
	Message 	string
}

func ParseLogLine(line string) (*LogEntry, error) {
	parts := strings.SplitN(line, "|", 4)

	if len(parts) != 4 {
		return nil, fmt.Errorf("invalid log format")
	}

	return &LogEntry{
		Timestamp:	parts[0],
		Level: 		parts[1],
		Service: 	parts[2],
		Message: 	parts[3],
	}, nil
}

func AggregateLogs(
    ctx context.Context,
    r io.Reader,
    workers int,
) (map[string]map[string]int, error) {
	var logs []LogEntry

	scanner := bufio.NewScanner(r)

	for scanner.Scan() {
		line := scanner.Text()	

		entry, err := ParseLogLine(line)
		if err != nil {
			panic(err)
		}

		logs = append(logs, *entry)
	}

	if err := scanner.Err(); err != nil {
		panic(err)
	}

	result := make(map[string]map[string]int) 

	for _, log := range logs {
		level := 	log.Level
		service := 	log.Service

		if _, ok := result[service]; !ok {
			result[service] = make(map[string]int)
		}

		result[service][level]++
	}

	return result, nil
}

func main() {
	ctx := context.Background()

	file, err := os.Open("logs.txt")	
	if err != nil {
		panic(err)
	}
	defer file.Close()

	workers := 5
	
	res, _ := AggregateLogs(ctx, file, workers)

	fmt.Println(res)
}


