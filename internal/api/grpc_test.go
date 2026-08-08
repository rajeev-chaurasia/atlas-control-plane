package api

import (
	"context"
	"net"
	"testing"

	"google.golang.org/genproto/googleapis/rpc/errdetails"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"google.golang.org/grpc/test/bufconn"

	atlasv1 "github.com/rajeev-chaurasia/atlas-control-plane/gen/atlas/v1"
)

func grpcClient(t *testing.T, srv *Server) atlasv1.JobsClient {
	lis := bufconn.Listen(1 << 20)
	g := grpc.NewServer(grpc.UnaryInterceptor(Interceptor))
	atlasv1.RegisterJobsServer(g, srv.GRPC())
	go g.Serve(lis)
	t.Cleanup(g.Stop)
	conn, err := grpc.NewClient("passthrough:///bufnet",
		grpc.WithContextDialer(func(context.Context, string) (net.Conn, error) { return lis.Dial() }),
		grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { conn.Close() })
	return atlasv1.NewJobsClient(conn)
}

func as(tok string) context.Context {
	return metadata.AppendToOutgoingContext(context.Background(), "authorization", "Bearer "+tok)
}

func pspec(key string) *atlasv1.Spec {
	return &atlasv1.Spec{Kind: atlasv1.Kind_KIND_TRAINING, Name: "mnist", IdempotencyKey: key, Gpus: 1, Image: "img:1"}
}

func TestGRPCSubmitReplayAndIsolation(t *testing.T) {
	srv, hs := setup(t, open)
	c := grpcClient(t, srv)
	r, err := c.Submit(as("tok-a"), &atlasv1.SubmitRequest{Spec: pspec("k")})
	if err != nil || r.Replayed || r.Job.Namespace != "tenant-a" {
		t.Fatalf("submit: %v %+v", err, r)
	}
	again, err := c.Submit(as("tok-a"), &atlasv1.SubmitRequest{Spec: pspec("k")})
	if err != nil || !again.Replayed || again.Job.Id != r.Job.Id {
		t.Fatalf("replay: %v %+v", err, again)
	}
	// The same job through HTTP: the transports share one store and one key space.
	if resp, v := do(t, "POST", hs.URL+"/v1/jobs", "tok-a", job("k")); resp.StatusCode != 200 || v.ID != r.Job.Id {
		t.Fatalf("http replay of a grpc submission: %d %+v", resp.StatusCode, v)
	}
	if _, err := c.Get(as("tok-b"), &atlasv1.GetRequest{Id: r.Job.Id}); status.Code(err) != codes.NotFound {
		t.Fatalf("other tenant read the job: %v", err)
	}
	if _, err := c.Submit(context.Background(), &atlasv1.SubmitRequest{Spec: pspec("x")}); status.Code(err) != codes.Unauthenticated {
		t.Fatalf("no token: %v", err)
	}
	bad := pspec("y")
	bad.Gpus = 99
	if _, err := c.Submit(as("tok-a"), &atlasv1.SubmitRequest{Spec: bad}); status.Code(err) != codes.InvalidArgument {
		t.Fatalf("invalid spec: %v", err)
	}
	if j, err := c.Cancel(as("tok-a"), &atlasv1.CancelRequest{Id: r.Job.Id}); err != nil || j.State != "CANCELLED" {
		t.Fatalf("cancel: %v %+v", err, j)
	}
}

func TestGRPCShedCarriesRetryInfo(t *testing.T) {
	srv, _ := setup(t, Config{MaxInflight: 8, MaxQueued: 1, Backpressure: true})
	srv.depth.Store(1)
	c := grpcClient(t, srv)
	_, err := c.Submit(as("tok-a"), &atlasv1.SubmitRequest{Spec: pspec("k")})
	st := status.Convert(err)
	if st.Code() != codes.ResourceExhausted {
		t.Fatalf("code %v", st.Code())
	}
	var retry *errdetails.RetryInfo
	for _, d := range st.Details() {
		if r, ok := d.(*errdetails.RetryInfo); ok {
			retry = r
		}
	}
	if retry == nil || retry.RetryDelay.AsDuration() <= 0 {
		t.Fatalf("no retry delay in %v", st.Details())
	}
}

// Both transports draw from one inflight budget, so saturating one sheds
// the other.
func TestTransportsShareTheInflightBudget(t *testing.T) {
	srv, _ := setup(t, Config{MaxInflight: 1, MaxQueued: 100, Backpressure: true})
	srv.slots <- struct{}{}
	defer srv.release()
	c := grpcClient(t, srv)
	if _, err := c.Submit(as("tok-a"), &atlasv1.SubmitRequest{Spec: pspec("k")}); status.Code(err) != codes.ResourceExhausted {
		t.Fatalf("grpc with no free slot: %v", err)
	}
}
