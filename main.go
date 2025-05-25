package main

import (
	"fmt"
	"io"
	"os"
	"runtime"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"
)

const (
	batchSize     = 1000        // number of lines to process in each batch.
	topURLsCount  = 10          // number of top URLs to track and fixed to 10.
	two           = 2           // constant for comparison operations.
	initialBuffer = 64 * 1024   // initial buffer size (64KB).
	chunkSize     = 1024 * 1024 // maximum buffer size (1MB).
)

// URLValue represents URL and its associated value.
type URLValue struct {
	URL   string
	Value int64
}

// TopURLs keeps top URLs.
type TopURLs struct {
	urls []URLValue
	mu   sync.Mutex
}

// NewTopURLs creates and returns an instance of TopURLs.
func NewTopURLs() *TopURLs {
	return &TopURLs{
		urls: make([]URLValue, 0, topURLsCount),
	}
}

// AddURL adds a URL value and handles cases.
func (t *TopURLs) AddURL(urlValue URLValue) {
	t.mu.Lock()
	defer t.mu.Unlock()

	// If we haven't filled the slice yet, just append and sort.
	if len(t.urls) < topURLsCount {
		t.urls = append(t.urls, urlValue)
		sort.Slice(t.urls, func(i, j int) bool {
			return t.urls[i].Value > t.urls[j].Value
		})

		return
	}

	// If the new value is larger than the smallest in our top list, replace it.
	if urlValue.Value > t.urls[len(t.urls)-1].Value {
		// Replace the smallest value.
		t.urls[len(t.urls)-1] = urlValue
		// Sort slice again.
		sort.Slice(t.urls, func(i, j int) bool {
			return t.urls[i].Value > t.urls[j].Value
		})
	}
}

// GetTopURLs returns a copy for to prevent external modification of the top URLs.
func (t *TopURLs) GetTopURLs() []URLValue {
	t.mu.Lock()
	defer t.mu.Unlock()

	result := make([]URLValue, len(t.urls))
	copy(result, t.urls)

	return result
}

// processBatch processes a batch of lines and sends results to the channel.
func processBatch(batch []string, results chan<- URLValue, wg *sync.WaitGroup) {
	defer wg.Done()

	for _, line := range batch {
		line = strings.TrimSpace(line)
		if line == "" {
			continue
		}

		// Split by whitespace and take the last part as value.
		parts := strings.Fields(line)
		if len(parts) < two {
			continue // skip malformed lines.
		}

		// The URL is everything except the last part.
		url := strings.Join(parts[:len(parts)-1], " ")
		valueStr := parts[len(parts)-1]

		value, err := strconv.ParseInt(valueStr, 10, 64)
		if err != nil {
			continue // skip lines with invalid values.
		}

		results <- URLValue{URL: url, Value: value}
	}
}

func main() {
	startTime := time.Now()

	if len(os.Args) < two {
		fmt.Fprintln(os.Stderr, "Usage: go run main.go <path_to_text_data>")
		os.Exit(1)
	}

	filePath := os.Args[1]

	file, err := os.Open(filePath)
	if err != nil {
		fmt.Fprintf(os.Stderr, "Error opening file: %v\n", err)
		os.Exit(1)
	}
	defer file.Close()

	// Initialize the top URLs structure.
	topURLs := NewTopURLs()

	// Set up concurrency and use avaliable cpus.
	maxWorkers := runtime.GOMAXPROCS(runtime.NumCPU())
	fmt.Fprintln(os.Stdout, "number of available threads: ", maxWorkers)

	// Channels for batch processing.
	batches := make(chan []string, maxWorkers)
	results := make(chan URLValue, batchSize)

	var workersWG, resultWG sync.WaitGroup
	workersWG.Add(maxWorkers)

	// Start batch processing workers.
	for range maxWorkers {
		go func() {
			defer workersWG.Done()

			for batch := range batches {
				var batchWG sync.WaitGroup
				batchWG.Add(1)
				processBatch(batch, results, &batchWG)
				batchWG.Wait()
			}
		}()
	}

	// Start result collector.
	resultWG.Add(1)

	go func() {
		defer resultWG.Done()

		for urlValue := range results {
			topURLs.AddURL(urlValue)
		}
	}()

	// read file in chunks.
	readBuffer := make([]byte, chunkSize)
	currentBatch := make([]string, 0, batchSize)
	remainder := "" // store partial line between chunks.

	for {
		// read next chunk from file.
		n, err := file.Read(readBuffer)
		if n > 0 {
			// combine remainder with new data and split into lines.
			data := remainder + string(readBuffer[:n])
			lines := strings.Split(data, "\n")
			// if not EOF, save last partial line as remainder.
			if err != io.EOF {
				remainder = lines[len(lines)-1]
				lines = lines[:len(lines)-1]
			} else {
				remainder = "" // no remainder on EOF.
			}
			// process complete lines.
			for _, line := range lines {
				line = strings.TrimSpace(line)
				if line == "" {
					continue
				}

				currentBatch = append(currentBatch, line)
				if len(currentBatch) >= batchSize {
					batchCopy := make([]string, len(currentBatch))
					copy(batchCopy, currentBatch)
					batches <- batchCopy

					currentBatch = currentBatch[:0]
				}
			}
		}

		if err == io.EOF {
			break
		}

		if err != nil {
			fmt.Fprintf(os.Stderr, "error reading file: %v\n", err.Error())
			return
		}
	}

	// Process remaining lines.
	if len(currentBatch) > 0 {
		batchCopy := make([]string, len(currentBatch))
		copy(batchCopy, currentBatch)
		batches <- batchCopy
	}

	// Close channels and wait for completion.
	close(batches)
	workersWG.Wait() // Wait for all workers to complete.
	close(results)
	resultWG.Wait() // Wait for result collection to complete.

	// Print top 10 URLs.
	topResults := topURLs.GetTopURLs()
	for _, uv := range topResults {
		fmt.Println(uv.URL)
	}

	elapsed := time.Since(startTime)
	fmt.Fprintf(os.Stdout, "\nExection time: %.3f\n", elapsed.Seconds())
}
