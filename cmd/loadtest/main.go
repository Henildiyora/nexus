package main

import (
	"context"
	"fmt"
	"log"
	"math/rand"
	"sort"
	"sync"
	"time"

	statestorepb "github.com/Henildiyora/nexus/internal/pb/statestore"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/protobuf/types/known/structpb"
)

const (
	numTenants        = 10 // simulates 10 different tenants
	requestsPerTenant = 20 // each tenant fires 20 requests
	// Total load = numTenants * requestsPerTenant concurrent-ish requests
)

// result captures one request's outcome for later analysis
type result struct {
	tenantID string
	duration time.Duration
	err      error
}

func main() {
	conn, err := grpc.NewClient("localhost:50051", grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		log.Fatalf("failed to connect: %v", err)
	}
	defer conn.Close()

	client := statestorepb.NewStateStoreServiceClient(conn)

	var wg sync.WaitGroup
	resultsChan := make(chan result, numTenants*requestsPerTenant)

	// Track which session IDs belong to which tenant, so we can verify
	// isolation afterward (no tenant should ever be able to read another's data)
	sessionsByTenant := make(map[string][]string)
	var sessionsMu sync.Mutex

	startTime := time.Now()

	// Launch numTenants goroutines, each simulating one tenant hammering
	// the service concurrently with every other tenant — this is the
	// real-world scenario your project doc describes ("hundreds of agents
	// running simultaneously for different users")
	for t := 0; t < numTenants; t++ {
		tenantID := fmt.Sprintf("loadtest-tenant-%d", t)
		wg.Add(1)

		go func(tenantID string) {
			defer wg.Done()

			for r := 0; r < requestsPerTenant; r++ {
				ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)

				stateStruct, _ := structpb.NewStruct(map[string]interface{}{
					"request_num": r,
					"note":        "load test entry",
				})

				start := time.Now()
				resp, err := client.CreateSession(ctx, &statestorepb.CreateSessionRequest{
					AgentId:  fmt.Sprintf("agent-%d", r),
					TenantId: tenantID,
					State:    stateStruct,
				})
				duration := time.Since(start)
				cancel()

				resultsChan <- result{tenantID: tenantID, duration: duration, err: err}

				if err == nil {
					sessionsMu.Lock()
					sessionsByTenant[tenantID] = append(sessionsByTenant[tenantID], resp.Session.Id)
					sessionsMu.Unlock()
				}
			}
		}(tenantID)
	}

	wg.Wait()
	close(resultsChan)
	totalDuration := time.Since(startTime)

	// --- Phase 2: repeated reads of the SAME sessions, to test cache effectiveness ---
	fmt.Println("\n=== Read Load Test (cache effectiveness) ===")

	// Pick one real session ID per tenant from what we just created
	var readDurations []time.Duration
	var readMu sync.Mutex
	var readWg sync.WaitGroup

	for tenantID, ids := range sessionsByTenant {
		if len(ids) == 0 {
			continue
		}
		sessionID := ids[0] // reuse the SAME session repeatedly — this is what caching optimizes for

		readWg.Add(1)
		go func(tenantID, sessionID string) {
			defer readWg.Done()
			for i := 0; i < 20; i++ { // hit the same session 20 times per tenant
				ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
				start := time.Now()
				_, err := client.GetSession(ctx, &statestorepb.GetSessionRequest{
					Id:       sessionID,
					TenantId: tenantID,
				})
				dur := time.Since(start)
				cancel()

				if err == nil {
					readMu.Lock()
					readDurations = append(readDurations, dur)
					readMu.Unlock()
				}
			}
		}(tenantID, sessionID)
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

	// --- Collect and analyze results ---
	var durations []time.Duration
	errorCount := 0
	successCount := 0

	for res := range resultsChan {
		if res.err != nil {
			errorCount++
			fmt.Printf("ERROR (tenant=%s): %v\n", res.tenantID, res.err)
		} else {
			successCount++
			durations = append(durations, res.duration)
		}
	}

	sort.Slice(durations, func(i, j int) bool { return durations[i] < durations[j] })

	fmt.Println("\n=== Load Test Results ===")
	fmt.Printf("Total requests: %d\n", numTenants*requestsPerTenant)
	fmt.Printf("Successful: %d, Failed: %d\n", successCount, errorCount)
	fmt.Printf("Total wall-clock time: %v\n", totalDuration)
	fmt.Printf("Throughput: %.2f requests/sec\n", float64(successCount)/totalDuration.Seconds())

	if len(durations) > 0 {
		fmt.Printf("Latency p50: %v\n", percentile(durations, 50))
		fmt.Printf("Latency p95: %v\n", percentile(durations, 95))
		fmt.Printf("Latency p99: %v\n", percentile(durations, 99))
		fmt.Printf("Latency max: %v\n", durations[len(durations)-1])
	}

	// --- Cross-tenant isolation check under concurrency ---
	fmt.Println("\n=== Isolation Check Under Concurrency ===")
	verifyIsolation(client, sessionsByTenant)
}

func percentile(sorted []time.Duration, p int) time.Duration {
	idx := (p * len(sorted)) / 100
	if idx >= len(sorted) {
		idx = len(sorted) - 1
	}
	return sorted[idx]
}

// verifyIsolation picks a random session from tenant A and confirms tenant B
// genuinely cannot retrieve it — even after everything ran concurrently.
func verifyIsolation(client statestorepb.StateStoreServiceClient, sessionsByTenant map[string][]string) {
	tenants := make([]string, 0, len(sessionsByTenant))
	for t := range sessionsByTenant {
		tenants = append(tenants, t)
	}

	if len(tenants) < 2 {
		fmt.Println("Not enough tenants to test isolation")
		return
	}

	tenantA := tenants[0]
	tenantB := tenants[1]
	sessionFromA := sessionsByTenant[tenantA][rand.Intn(len(sessionsByTenant[tenantA]))]

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	_, err := client.GetSession(ctx, &statestorepb.GetSessionRequest{
		Id:       sessionFromA,
		TenantId: tenantB, // deliberately wrong tenant
	})

	if err != nil {
		fmt.Printf("PASS: tenant %s correctly could NOT access tenant %s's session under concurrent load\n", tenantB, tenantA)
	} else {
		fmt.Printf("!!! FAIL: isolation broken under concurrency — tenant %s accessed tenant %s's data\n", tenantB, tenantA)
	}
}
