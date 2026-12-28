// Command testclient exercises Nexus gRPC RPCs against localhost:50051 using
// an API key from NEXUS_API_KEY (and optionally NEXUS_API_KEY_OTHER to verify
// cross-tenant isolation before deletion).
package main

import (
	"context"
	"fmt"
	"log"
	"os"
	"time"

	statestorepb "github.com/Henildiyora/nexus/internal/pb/statestore"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"
	"google.golang.org/protobuf/types/known/structpb"
)

func withAPIKey(ctx context.Context, apiKey string) context.Context {
	return metadata.AppendToOutgoingContext(ctx, "authorization", "bearer "+apiKey)
}

func main() {
	apiKey := os.Getenv("NEXUS_API_KEY")
	if apiKey == "" {
		log.Fatal("NEXUS_API_KEY is required (create one with: go run ./cmd/apikeys create -tenant <tenant>)")
	}
	otherAPIKey := os.Getenv("NEXUS_API_KEY_OTHER")

	conn, err := grpc.NewClient("localhost:50051", grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		log.Fatalf("failed to connect: %v", err)
	}
	defer conn.Close()

	client := statestorepb.NewStateStoreServiceClient(conn)

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	authCtx := withAPIKey(ctx, apiKey)

	// 1. CreateSession (tenant derived from API key)
	stateStruct, err := structpb.NewStruct(map[string]interface{}{
		"note":  "created via grpc test client",
		"stage": 1,
	})
	if err != nil {
		log.Fatalf("failed to build struct: %v", err)
	}

	createResp, err := client.CreateSession(authCtx, &statestorepb.CreateSessionRequest{
		AgentId: "agent-grpc-test",
		State:   stateStruct,
	})
	if err != nil {
		log.Fatalf("CreateSession failed: %v", err)
	}
	fmt.Printf("Created session: %s (tenant=%s)\n", createResp.Session.Id, createResp.Session.TenantId)

	// 2. GetSession
	getResp, err := client.GetSession(authCtx, &statestorepb.GetSessionRequest{
		Id: createResp.Session.Id,
	})
	if err != nil {
		log.Fatalf("GetSession failed: %v", err)
	}
	fmt.Printf("Fetched session: %+v\n", getResp.Session)

	// 3. ListSessionsByTenant
	listResp, err := client.ListSessionsByTenant(authCtx, &statestorepb.ListSessionsByTenantRequest{})
	if err != nil {
		log.Fatalf("ListSessionsByTenant failed: %v", err)
	}
	fmt.Printf("Tenant has %d sessions (via gRPC)\n", len(listResp.Sessions))

	// 4. Optional cross-tenant read check BEFORE deleting the session
	if otherAPIKey != "" {
		otherCtx := withAPIKey(ctx, otherAPIKey)
		if resp, err := client.GetSession(otherCtx, &statestorepb.GetSessionRequest{Id: createResp.Session.Id}); err != nil {
			fmt.Println("Correctly blocked cross-tenant read:", err)
		} else {
			log.Fatalf("ISOLATION FAILED — other tenant read session: %+v", resp.Session)
		}
	}

	// 5. UpdateSession
	newStateStruct, err := structpb.NewStruct(map[string]interface{}{
		"note":  "updated via gRPC client",
		"stage": 2,
	})
	if err != nil {
		log.Fatalf("failed to build struct: %v", err)
	}

	updateResp, err := client.UpdateSession(authCtx, &statestorepb.UpdateSessionRequest{
		Id:    createResp.Session.Id,
		State: newStateStruct,
	})
	if err != nil {
		log.Fatalf("UpdateSession failed: %v", err)
	}
	fmt.Printf("UpdatedSession successfully: %+v\n", updateResp.Session)

	ctx2, cancel2 := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel2()
	authCtx2 := withAPIKey(ctx2, apiKey)

	// 6. GetSessionAsOf
	time.Sleep(11 * time.Second)
	asOfResp, err := client.GetSessionAsOf(authCtx2, &statestorepb.GetSessionAsOfRequest{
		Id:       createResp.Session.Id,
		Interval: "10 seconds",
	})
	if err != nil {
		log.Fatalf("GetSessionAsOf failed: %v", err)
	}
	fmt.Printf("Session ~10s ago: %+v\n", asOfResp.Session)

	// 7. Bad interval format should be rejected
	if _, err = client.GetSessionAsOf(authCtx2, &statestorepb.GetSessionAsOfRequest{
		Id:       createResp.Session.Id,
		Interval: "5; DROP TABLE agent_sessions;",
	}); err != nil {
		fmt.Println("Correctly rejected malicious interval:", err)
	}

	// 8. DeleteSession
	deleteResp, err := client.DeleteSession(authCtx2, &statestorepb.DeleteSessionRequest{
		Id: createResp.Session.Id,
	})
	if err != nil {
		log.Fatalf("DeleteSession failed: %v", err)
	}
	fmt.Printf("Delete success: %v\n", deleteResp.Sucess)

	// Confirm deletion (must not come back from cache)
	if _, err = client.GetSession(authCtx2, &statestorepb.GetSessionRequest{
		Id: createResp.Session.Id,
	}); err != nil {
		fmt.Println("Correctly confirmed deletion via gRPC:", err)
	} else {
		log.Fatal("ERROR: deleted session was still returned!")
	}
}
