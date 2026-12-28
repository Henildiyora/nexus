// Command loadtest sends concurrent writes and cached reads across multiple
// tenants using API keys supplied via NEXUS_API_KEYS (comma-separated).
package main

import (
	"context"
	"fmt"
	"log"
	"math/rand"
	"os"
	"sort"
	"strings"
	"sync"
	"time"

	statestorepb "github.com/Henildiyora/nexus/internal/pb/statestore"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"
	"google.golang.org/protobuf/types/known/structpb"
)

const requestsPerTenant = 20

type result struct {
	keyIndex int
	duration time.Duration
	err      error
}

func withAPIKey(ctx context.Context, apiKey string) context.Context {
	return metadata.AppendToOutgoingContext(ctx, "authorization", "bearer "+apiKey)
}

func loadAPIKeys() []string {
	raw := os.Getenv("NEXUS_API_KEYS")
	if raw == "" {
		log.Fatal("NEXUS_API_KEYS (comma-separated API keys) is required")
	}
	var keys []string
	for _, part := range strings.Split(raw, ",") {
		k := strings.TrimSpace(part)
		if k != "" {
			keys = append(keys, k)
		}
	}
	if len(keys) == 0 {
		log.Fatal("NEXUS_API_KEYS contained no usable keys")
	}
	return keys
}

func main() {
	apiKeys := loadAPIKeys()

	conn, err := grpc.NewClient("localhost:50051", grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		log.Fatalf("failed to connect: %v", err)
	}
	defer conn.Close()

	client := statestorepb.NewStateStoreServiceClient(conn)

	var wg sync.WaitGroup
	resultsChan := make(chan result, len(apiKeys)*requestsPerTenant)
	sessionsByKey := make(map[int][]string)
	var sessionsMu sync.Mutex

	startTime := time.Now()

	for idx, apiKey := range apiKeys {
		wg.Add(1)
		go func(keyIndex int, key string) {
			defer wg.Done()

			for r := 0; r < requestsPerTenant; r++ {
				ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
				authCtx := withAPIKey(ctx, key)

				stateStruct, _ := structpb.NewStruct(map[string]interface{}{
					"request_num": r,
					"note":        "load test entry",
				})

				start := time.Now()
				resp, err := client.CreateSession(authCtx, &statestorepb.CreateSessionRequest{
					AgentId: fmt.Sprintf("agent-%d", r),
					State:   stateStruct,
				})
				duration := time.Since(start)
				cancel()

				resultsChan <- result{keyIndex: keyIndex, duration: duration, err: err}
				if err == nil {
					sessionsMu.Lock()
					sessionsByKey[keyIndex] = append(sessionsByKey[keyIndex], resp.Session.Id)
					sessionsMu.Unlock()
				}
			}
		}(idx, apiKey)
	}

	wg.Wait()
	close(resultsChan)
	totalDuration := time.Since(startTime)

	// Phase 2: repeated reads of the same session per key to test caching.
	fmt.Println("\n=== Read Load Test (cache effectiveness) ===")
	var readDurations []time.Duration
	var readMu sync.Mutex
	var readWg sync.WaitGroup

	for keyIndex, ids := range sessionsByKey {
		if len(ids) == 0 {
			continue
		}
		sessionID := ids[0]
		key := apiKeys[keyIndex]

		readWg.Add(1)
		go func(k, id string) {
			defer readWg.Done()
			for i := 0; i < 20; i++ {
				ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
				start := time.Now()
				_, err := client.GetSession(withAPIKey(ctx, k), &statestorepb.GetSessionRequest{
					Id: id,
				})
				dur := time.Since(start)
				cancel()

				if err == nil {
					readMu.Lock()
					readDurations = append(readDurations, dur)
					readMu.Unlock()
				}
			}
		}(key, sessionID)
	}

	readWg.Wait()
	sort.Slice(readDurations, func(i, j int) bool { return readDurations[i] < readDurations[j] })

	if len(readDurations) > 0 {
		fmt.Printf("Read requests: %d\n", len(readDurations))
		fmt.Printf("Read latency p50: %v\n", percentile(readDurations, 50))
		fmt.Printf("Read latency p95: %v\n", percentile(readDurations, 95))
		fmt.Printf("Read latency p99: %v\n", percentile(readDurations, 99))
		fmt.Printf("Read latency max: %v\n", readDurations[len(readDurations)-1])
	}

	var durations []time.Duration
	errorCount, successCount := 0, 0
	for res := range resultsChan {
		if res.err != nil {
			errorCount++
			fmt.Printf("ERROR (key[%d]): %v\n", res.keyIndex, res.err)
		} else {
			successCount++
			durations = append(durations, res.duration)
		}
	}
	sort.Slice(durations, func(i, j int) bool { return durations[i] < durations[j] })

	fmt.Println("\n=== Load Test Results ===")
	fmt.Printf("Total requests: %d\n", len(apiKeys)*requestsPerTenant)
	fmt.Printf("Successful: %d, Failed: %d\n", successCount, errorCount)
	fmt.Printf("Total wall-clock time: %v\n", totalDuration)
	fmt.Printf("Throughput: %.2f requests/sec\n", float64(successCount)/totalDuration.Seconds())
	if len(durations) > 0 {
		fmt.Printf("Latency p50: %v\n", percentile(durations, 50))
		fmt.Printf("Latency p95: %v\n", percentile(durations, 95))
		fmt.Printf("Latency p99: %v\n", percentile(durations, 99))
		fmt.Printf("Latency max: %v\n", durations[len(durations)-1])
	}

	fmt.Println("\n=== Isolation Check Under Concurrency ===")
	verifyIsolation(client, apiKeys, sessionsByKey)
}

func percentile(sorted []time.Duration, p int) time.Duration {
	idx := (p * len(sorted)) / 100
	if idx >= len(sorted) {
		idx = len(sorted) - 1
	}
	return sorted[idx]
}

func verifyIsolation(client statestorepb.StateStoreServiceClient, apiKeys []string, sessionsByKey map[int][]string) {
	if len(apiKeys) < 2 || len(sessionsByKey[0]) == 0 {
		fmt.Println("Provide at least 2 API keys (for 2 different tenants) to test isolation")
		return
	}
	sessionFromFirst := sessionsByKey[0][rand.Intn(len(sessionsByKey[0]))]

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	_, err := client.GetSession(withAPIKey(ctx, apiKeys[1]), &statestorepb.GetSessionRequest{
		Id: sessionFromFirst,
	})
	if err != nil {
		fmt.Println("PASS: second key correctly could NOT access first key's session under concurrent load")
	} else {
		fmt.Println("!!! FAIL: isolation broken under concurrency")
	}
}
