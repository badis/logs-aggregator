package main

import (
	"bufio"
	"fmt"
	"math/rand"
	"os"
	"time"
)

func main() {
	const (
		totalLines = 1_000_000_0
		outputFile = "logs.txt"
	)

	levels := []string{"INFO", "DEBUG", "ERROR", "WARN"}
	services := []string{"auth", "cart", "shipping", "billing", "search"}

	startTime := time.Date(2026, 1, 15, 0, 0, 0, 0, time.UTC)
	rng := rand.New(rand.NewSource(time.Now().UnixNano()))

	file, err := os.Create(outputFile)
	if err != nil {
		panic(err)
	}
	defer file.Close()

	// Large buffer for high throughput (1MB)
	writer := bufio.NewWriterSize(file, 1<<20)
	defer writer.Flush()

	for i := 1; i <= totalLines; i++ {
		ts := startTime.Add(time.Duration(i) * time.Second).Format(time.RFC3339)
		level := levels[rng.Intn(len(levels))]
		service := services[rng.Intn(len(services))]

		// Write directly to buffer (no intermediate strings)
		fmt.Fprintf(
			writer,
			"%s|%s|%s|user logged in %d\n",
			ts, level, service, i,
		)
	}
}



