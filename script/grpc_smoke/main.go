// Command grpc_smoke submits one training job over gRPC, replays it, and
// waits for it to succeed, so the end to end run covers both transports.
package main

import (
	"context"
	"fmt"
	"os"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"

	atlasv1 "github.com/rajeev-chaurasia/atlas-control-plane/gen/atlas/v1"
)

func main() {
	addr, token, image, key := os.Args[1], os.Args[2], os.Args[3], os.Args[4]
	conn, err := grpc.NewClient(addr, grpc.WithTransportCredentials(insecure.NewCredentials()))
	check(err)
	c := atlasv1.NewJobsClient(conn)
	ctx := metadata.AppendToOutgoingContext(context.Background(), "authorization", "Bearer "+token)
	sp := &atlasv1.Spec{Kind: atlasv1.Kind_KIND_TRAINING, Name: "grpc", IdempotencyKey: key, Image: image,
		Command: []string{"python", "train.py"}, CpuMillis: 1000, MemoryMib: 768}
	r, err := c.Submit(ctx, &atlasv1.SubmitRequest{Spec: sp})
	check(err)
	again, err := c.Submit(ctx, &atlasv1.SubmitRequest{Spec: sp})
	check(err)
	if !again.Replayed || again.Job.Id != r.Job.Id {
		check(fmt.Errorf("replay returned %s, want %s", again.Job.Id, r.Job.Id))
	}
	for deadline := time.Now().Add(8 * time.Minute); time.Now().Before(deadline); time.Sleep(5 * time.Second) {
		j, err := c.Get(ctx, &atlasv1.GetRequest{Id: r.Job.Id})
		check(err)
		if j.State == "SUCCEEDED" {
			fmt.Printf("grpc job %s succeeded on attempt %d\n", j.Id, j.Attempt)
			return
		}
	}
	check(fmt.Errorf("grpc job did not succeed"))
}

func check(err error) {
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}
