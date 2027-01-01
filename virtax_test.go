package virtax

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"errors"
	"io"
	"math/big"
	"net"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/connectivity"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"google.golang.org/grpc/test/bufconn"

	clusterpb "github.com/backburner036-prog/virtax-go/gen/clusterpb"
	clusterctlpb "github.com/backburner036-prog/virtax-go/gen/control/clusterpb"
	diskpb "github.com/backburner036-prog/virtax-go/gen/control/diskpb"
	hostpb "github.com/backburner036-prog/virtax-go/gen/control/hostpb"
	insidepb "github.com/backburner036-prog/virtax-go/gen/control/insidepb"
	machinectlpb "github.com/backburner036-prog/virtax-go/gen/control/machinepb"
	networkpb "github.com/backburner036-prog/virtax-go/gen/control/networkpb"
	pointpb "github.com/backburner036-prog/virtax-go/gen/control/pointpb"
	secretpb "github.com/backburner036-prog/virtax-go/gen/control/secretpb"
	zonepb "github.com/backburner036-prog/virtax-go/gen/control/zonepb"
	machinepb "github.com/backburner036-prog/virtax-go/gen/machinepb"
)

// --- fakes ---------------------------------------------------------------

type fakeCluster struct {
	clusterctlpb.UnimplementedClusterServer
	nodesCalls atomic.Int32
	noLeader   atomic.Int32 // refuse this many Nodes calls as leaderless
	auth       atomic.Value // last authorization metadata seen, string
}

func (f *fakeCluster) Nodes(ctx context.Context, _ *clusterctlpb.NodesRequest) (*clusterctlpb.NodesAnswer, error) {
	f.nodesCalls.Add(1)
	if md, ok := metadata.FromIncomingContext(ctx); ok {
		if vals := md.Get("authorization"); len(vals) > 0 {
			f.auth.Store(vals[0])
		}
	}
	if f.noLeader.Add(-1) >= 0 {
		// Exactly as a grpc-go server sends it: the detail message
		// itself to WithDetails, once. (Wrapping it in anypb.New first
		// would double-wrap the Any and hide client bugs.)
		st, _ := status.New(codes.Unavailable, "no control node leads").WithDetails(&clusterpb.NoLeader{})
		return nil, st.Err()
	}
	leader := "control-1"
	return &clusterctlpb.NodesAnswer{Leader: &leader}, nil
}

func (f *fakeCluster) Version(context.Context, *clusterctlpb.VersionRequest) (*clusterctlpb.VersionAnswer, error) {
	return &clusterctlpb.VersionAnswer{Build: "test-build", Rules: 8}, nil
}

type fakeMachine struct {
	machinectlpb.UnimplementedMachineServer
	phase atomic.Int32
}

func (f *fakeMachine) Create(context.Context, *machinectlpb.CreateRequest) (*clusterpb.Placed, error) {
	return &clusterpb.Placed{Id: "machine-1", Phase: machinepb.Phase_PHASE_RUNNING}, nil
}

func (f *fakeMachine) Get(_ context.Context, req *machinectlpb.GetRequest) (*clusterpb.Placed, error) {
	if req.Machine == "plain" {
		return nil, status.Error(codes.Internal, "boom")
	}
	if req.Machine == "missing" {
		st, _ := status.New(codes.NotFound, "no such machine").WithDetails(&machinepb.NoSuchMachine{Machine: req.Machine})
		return nil, st.Err()
	}
	return &clusterpb.Placed{Id: req.Machine, Phase: machinepb.Phase(f.phase.Load())}, nil
}

func (f *fakeMachine) List(_ context.Context, req *machinectlpb.ListRequest) (*machinectlpb.ListAnswer, error) {
	if req.Matching.GetName() == "boom" {
		return nil, status.Error(codes.Internal, "list boom")
	}
	return &machinectlpb.ListAnswer{Machines: []*clusterpb.Placed{{Id: "machine-1"}}}, nil
}

func (f *fakeMachine) Stop(_ context.Context, req *machinectlpb.StopRequest) (*clusterpb.Wanted, error) {
	return &clusterpb.Wanted{Machine: req.Machine, Wanted: machinepb.Phase_PHASE_STOPPED}, nil
}

func (f *fakeMachine) Remove(_ context.Context, req *machinectlpb.RemoveRequest) (*machinectlpb.RemoveAnswer, error) {
	return &machinectlpb.RemoveAnswer{Removed: req.Machine, Left: []string{"disk-1"}}, nil
}

type fakeDisk struct{ diskpb.UnimplementedDiskServer }

func (fakeDisk) FromImage(_ context.Context, req *diskpb.FromImageRequest) (*machinepb.Disk, error) {
	if strings.Contains(req.Image, "missing") {
		return &machinepb.Disk{Id: "disk-failed"}, nil
	}
	return &machinepb.Disk{Id: "disk-1", Name: req.Described.GetName()}, nil
}

func (fakeDisk) Copy(_ context.Context, req *diskpb.CopyRequest) (*machinepb.Disk, error) {
	return &machinepb.Disk{Id: "disk-copy-of-" + req.Disk}, nil
}

func (fakeDisk) FromUrl(_ context.Context, req *diskpb.FromUrlRequest) (*machinepb.Disk, error) {
	if strings.Contains(req.Url, "missing") {
		return &machinepb.Disk{Id: "disk-failed"}, nil
	}
	return &machinepb.Disk{Id: "disk-efi", Name: req.Described.GetName()}, nil
}

func (fakeDisk) Ready(_ context.Context, req *diskpb.ReadyRequest) (*machinepb.Disk, error) {
	if req.Disk == "disk-failed" {
		failed := "image not found"
		return &machinepb.Disk{Id: req.Disk, Failed: &failed}, nil
	}
	workdir, user, stop := "/srv", "www", "SIGTERM"
	return &machinepb.Disk{Id: req.Disk, Ready: true, Says: &machinepb.ImageSays{
		Image: "docker.io/library/nginx:1.29", Command: []string{"nginx"},
		Args: []string{"-g", "daemon off;"}, Env: map[string]string{"MODE": "prod"},
		Workdir: &workdir, User: &user, StopSignal: &stop,
	}}, nil
}

func (fakeDisk) List(_ context.Context, req *diskpb.ListRequest) (*diskpb.ListAnswer, error) {
	if req.Matching.GetName() == "boom" {
		return nil, status.Error(codes.Internal, "list boom")
	}
	return &diskpb.ListAnswer{Disks: []*machinepb.Disk{{Id: "disk-1"}}}, nil
}

type fakeNetwork struct {
	networkpb.UnimplementedNetworkServer
}

func (fakeNetwork) List(_ context.Context, req *networkpb.ListRequest) (*networkpb.ListAnswer, error) {
	if req.Matching.GetName() == "boom" {
		return nil, status.Error(codes.Internal, "list boom")
	}
	return &networkpb.ListAnswer{Networks: []*machinepb.Network{{Id: "net-1"}}}, nil
}

type fakePoint struct {
	pointpb.UnimplementedPointServer
}

func (fakePoint) Ready(_ context.Context, req *pointpb.ReadyRequest) (*machinepb.Point, error) {
	if req.Point == "failed" {
		failed := "capture lost"
		return &machinepb.Point{Id: req.Point, Failed: &failed}, nil
	}
	if req.Point == "noboot" {
		return &machinepb.Point{Id: req.Point, Ready: true, Disks: []*machinepb.PointDisk{
			{Name: "data", Disk: "disk-data"},
		}}, nil
	}
	return &machinepb.Point{Id: req.Point, Ready: true, Disks: []*machinepb.PointDisk{
		{Name: "boot", Disk: "disk-boot"}, {Name: "data", Disk: "disk-data"},
	}}, nil
}

func (fakePoint) List(_ context.Context, req *pointpb.ListRequest) (*pointpb.ListAnswer, error) {
	if req.Matching.GetName() == "boom" {
		return nil, status.Error(codes.Internal, "list boom")
	}
	return &pointpb.ListAnswer{Points: []*machinepb.Point{{Id: "point-1", Ready: true}}}, nil
}

type fakeHost struct{ hostpb.UnimplementedHostServer }

func (fakeHost) List(_ context.Context, req *hostpb.ListRequest) (*hostpb.ListAnswer, error) {
	if req.Matching.GetName() == "boom" {
		return nil, status.Error(codes.Internal, "list boom")
	}
	return &hostpb.ListAnswer{Hosts: []*clusterpb.Host{{Id: "host-1"}}}, nil
}

type fakeZone struct{ zonepb.UnimplementedZoneServer }

func (fakeZone) List(_ context.Context, req *zonepb.ListRequest) (*zonepb.ListAnswer, error) {
	if req.Matching.GetName() == "boom" {
		return nil, status.Error(codes.Internal, "list boom")
	}
	return &zonepb.ListAnswer{Zones: []*clusterpb.Zone{{Id: "zone-1"}}}, nil
}

type fakeSecret struct {
	secretpb.UnimplementedSecretServer
}

func (fakeSecret) ListStores(_ context.Context, req *secretpb.ListStoresRequest) (*secretpb.ListStoresAnswer, error) {
	if req.Matching.GetName() == "boom" {
		return nil, status.Error(codes.Internal, "list boom")
	}
	return &secretpb.ListStoresAnswer{Stores: []*machinepb.SecretStore{{Id: "store-1"}}}, nil
}

type fakeInside struct {
	insidepb.UnimplementedInsideServer
	sawEnd       atomic.Bool
	sawHalfClose atomic.Bool
}

func (f *fakeInside) Exec(stream insidepb.Inside_ExecServer) error {
	start, err := stream.Recv()
	if err != nil {
		return err
	}
	cmd := start.GetStart().GetExec().GetCommand()
	if err := stream.Send(&insidepb.Written{Written: &insidepb.Written_Output{
		Output: []byte(strings.Join(cmd, " ") + "\n"),
	}}); err != nil {
		return err
	}
	// Drain typed input until the caller ends it, half-closes, or goes away.
	for {
		req, err := stream.Recv()
		if err != nil {
			if err == io.EOF {
				f.sawHalfClose.Store(true)
			}
			break
		}
		if req.GetTyped().GetEnd() {
			f.sawEnd.Store(true)
			// Keep reading: End must also half-close, which arrives
			// as io.EOF on the next Recv.
			continue
		}
	}
	switch {
	case len(cmd) > 0 && cmd[0] == "signal":
		return stream.Send(&insidepb.Written{Written: &insidepb.Written_Exited{
			Exited: &insidepb.Exited{Exited: &insidepb.Exited_Signal{Signal: "SIGKILL"}},
		}})
	case len(cmd) > 0 && cmd[0] == "noexit":
		return nil // stream ends with no exit reported
	default:
		code := int32(0)
		return stream.Send(&insidepb.Written{Written: &insidepb.Written_Exited{
			Exited: &insidepb.Exited{Exited: &insidepb.Exited_Code{Code: code}},
		}})
	}
}

func (f *fakeInside) Logs(req *insidepb.LogsRequest, stream insidepb.Inside_LogsServer) error {
	if req.Machine == "missing" {
		st, _ := status.New(codes.NotFound, "no such machine").WithDetails(&machinepb.NoSuchMachine{Machine: req.Machine})
		return st.Err()
	}
	return stream.Send(&insidepb.Line{Line: "hello from " + req.Machine})
}

// --- harness -------------------------------------------------------------

type fakes struct {
	cluster *fakeCluster
	machine *fakeMachine
	inside  *fakeInside
}

func newTestClient(t *testing.T, dialOpts ...grpc.DialOption) (*Client, *fakes) {
	t.Helper()
	f := &fakes{cluster: &fakeCluster{}, machine: &fakeMachine{}, inside: &fakeInside{}}
	f.machine.phase.Store(int32(machinepb.Phase_PHASE_RUNNING))
	lis := bufconn.Listen(1 << 20)
	srv := grpc.NewServer()
	clusterctlpb.RegisterClusterServer(srv, f.cluster)
	machinectlpb.RegisterMachineServer(srv, f.machine)
	diskpb.RegisterDiskServer(srv, fakeDisk{})
	networkpb.RegisterNetworkServer(srv, fakeNetwork{})
	pointpb.RegisterPointServer(srv, fakePoint{})
	hostpb.RegisterHostServer(srv, fakeHost{})
	zonepb.RegisterZoneServer(srv, fakeZone{})
	secretpb.RegisterSecretServer(srv, fakeSecret{})
	insidepb.RegisterInsideServer(srv, f.inside)
	go srv.Serve(lis)
	t.Cleanup(srv.Stop)

	opts := []grpc.DialOption{
		grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) { return lis.DialContext(ctx) }),
		grpc.WithTransportCredentials(insecure.NewCredentials()),
	}
	conn, err := grpc.NewClient("passthrough:///bufnet", append(opts, dialOpts...)...)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { conn.Close() })
	client, err := NewClient("", withConn(conn))
	if err != nil {
		t.Fatal(err)
	}
	return client, f
}

// --- tests ---------------------------------------------------------------

func TestNewClientFromEnv(t *testing.T) {
	t.Setenv("VIRTAX_API", "control.example")
	t.Setenv("VIRTAX_API_KEY", "test-key")
	c, err := NewClient("", WithInsecurePlaintext())
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
}

func TestNewClientPlaintextAPIKeyRequiresOptIn(t *testing.T) {
	t.Setenv("VIRTAX_API_KEY", "")
	tests := []struct {
		name    string
		api     string
		opts    []Option
		wantErr bool
	}{
		{name: "plaintext with key", api: "api.example.com:7400", opts: []Option{WithAPIKey("test-key")}, wantErr: true},
		{name: "plaintext with key opt-in", api: "api.example.com:7400", opts: []Option{WithAPIKey("test-key"), WithInsecurePlaintext()}},
		{name: "plaintext without key", api: "api.example.com:7400", opts: []Option{WithAPIKey("")}},
		{name: "https with key", api: "https://api.example.com", opts: []Option{WithAPIKey("test-key")}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			c, err := NewClient(tt.api, tt.opts...)
			if tt.wantErr {
				if err == nil || !strings.Contains(err.Error(), "WithInsecurePlaintext") {
					t.Fatalf("NewClient() error = %v, want plaintext-key opt-in error", err)
				}
				return
			}
			if err != nil {
				t.Fatalf("NewClient() error = %v", err)
			}
			if err := c.Close(); err != nil {
				t.Fatal(err)
			}
		})
	}
}

func TestClientCloseLeavesBorrowedConnOpenAndClosesDialedConn(t *testing.T) {
	borrowed, err := grpc.NewClient("passthrough:///borrowed",
		grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	defer borrowed.Close()
	c, err := NewClient("", withConn(borrowed))
	if err != nil {
		t.Fatal(err)
	}
	if err := c.Close(); err != nil {
		t.Fatal(err)
	}
	if got := borrowed.GetState(); got == connectivity.Shutdown {
		t.Fatal("Client.Close shut down a borrowed connection")
	}

	c, err = NewClient("https://api.example.com")
	if err != nil {
		t.Fatal(err)
	}
	dialed := c.wire.single.(*grpc.ClientConn)
	if err := c.Close(); err != nil {
		t.Fatal(err)
	}
	if got := dialed.GetState(); got != connectivity.Shutdown {
		t.Fatalf("Client.Close left an SDK-dialed connection in state %s", got)
	}
}

func TestNewClientNoAPI(t *testing.T) {
	t.Setenv("VIRTAX_API", "")
	if _, err := NewClient(""); err == nil {
		t.Fatal("want error with no API given or set")
	}
}

func TestTargetOf(t *testing.T) {
	cases := []struct {
		api, target string
		tls         bool
		wantErr     bool
	}{
		{"control-1", "control-1:7400", false, false},
		{"10.0.0.5", "10.0.0.5:7400", false, false},
		{"host:9999", "host:9999", false, false},
		{"2001:db8::1", "[2001:db8::1]:7400", false, false},
		{"::1", "[::1]:7400", false, false},
		{"fe80::1%eth0", "[fe80::1%eth0]:7400", false, false},
		{"[2001:db8::1]", "[2001:db8::1]:7400", false, false},
		{"[2001:db8::1]:9999", "[2001:db8::1]:9999", false, false},
		{"https://api.example.com", "api.example.com:443", true, false},
		{"https://api.example.com:8443", "", false, true},
		{"http://api.example.com", "", false, true},
		{"a:b:c", "", false, true},
		{"host:", "", false, true},
		{"[2001:db8::1", "", false, true},
		{"", "", false, true},
	}
	for _, tc := range cases {
		target, tls, err := targetOf(tc.api)
		if tc.wantErr != (err != nil) || target != tc.target || tls != tc.tls {
			t.Errorf("targetOf(%q) = %q, %v, %v; want %q, %v, err=%v", tc.api, target, tls, err, tc.target, tc.tls, tc.wantErr)
		}
	}
}

func TestBearerMetadata(t *testing.T) {
	md, err := bearer{"sekret"}.GetRequestMetadata(context.Background())
	if err != nil || md["authorization"] != "Bearer sekret" {
		t.Fatalf("metadata = %v, %v", md, err)
	}
}

func TestServicesUnary(t *testing.T) {
	c, _ := newTestClient(t)
	ctx := context.Background()

	if v, err := c.Cluster.Version(ctx); err != nil || v.Build != "test-build" {
		t.Fatalf("Version = %v, %v", v, err)
	}
	if nodes, err := c.Cluster.Nodes(ctx); err != nil || nodes.GetLeader() != "control-1" {
		t.Fatalf("Nodes = %v, %v", nodes, err)
	}
	start, err := c.Image.OCI(ctx, "docker.io/library/nginx:1.29", Described("quick-start", nil))
	if err != nil || start.GetOci().GetDisk() != "disk-1" {
		t.Fatalf("Image.OCI = %v, %v", start, err)
	}
	placed, err := c.Machine.Create(ctx, start, Described("quick-start", nil))
	if err != nil || placed.Id != "machine-1" {
		t.Fatalf("Machine.Create = %v, %v", placed, err)
	}
	if list, err := c.Machine.List(ctx, nil); err != nil || len(list) != 1 {
		t.Fatalf("Machine.List = %v, %v", list, err)
	}
	if disks, err := c.Disk.List(ctx, nil); err != nil || len(disks) != 1 {
		t.Fatalf("Disk.List = %v, %v", disks, err)
	}
	if nets, err := c.Network.List(ctx, nil); err != nil || len(nets) != 1 {
		t.Fatalf("Network.List = %v, %v", nets, err)
	}
	if points, err := c.Point.List(ctx, nil); err != nil || len(points) != 1 {
		t.Fatalf("Point.List = %v, %v", points, err)
	}
	if hosts, err := c.Host.List(ctx, nil); err != nil || len(hosts) != 1 {
		t.Fatalf("Host.List = %v, %v", hosts, err)
	}
	if zones, err := c.Zone.List(ctx, nil); err != nil || len(zones) != 1 {
		t.Fatalf("Zone.List = %v, %v", zones, err)
	}
	if stores, err := c.Secret.ListStores(ctx, nil); err != nil || len(stores) != 1 {
		t.Fatalf("Secret.ListStores = %v, %v", stores, err)
	}
}

func TestInsideRunStreaming(t *testing.T) {
	c, _ := newTestClient(t)
	stdout, stderr, code, err := c.Inside.Run(context.Background(), "machine-1", "uname", "-a")
	if err != nil {
		t.Fatal(err)
	}
	if string(stdout) != "uname -a\n" || len(stderr) != 0 || code != 0 {
		t.Fatalf("stdout=%q stderr=%q code=%d", stdout, stderr, code)
	}
}

func TestErrorMapping(t *testing.T) {
	c, _ := newTestClient(t)
	_, err := c.Machine.Get(context.Background(), "missing")
	var ve *Error
	if !errors.As(err, &ve) {
		t.Fatalf("err = %T %v, want *Error", err, err)
	}
	if ve.Code != codes.NotFound || ve.Detail != "virtax.machine.NoSuchMachine" {
		t.Fatalf("Error = %+v", ve)
	}
}

func TestNoLeaderRetry(t *testing.T) {
	c, f := newTestClient(t)
	f.cluster.noLeader.Store(2)
	nodes, err := c.Cluster.Nodes(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if nodes.GetLeader() != "control-1" || f.cluster.nodesCalls.Load() != 3 {
		t.Fatalf("leader=%q calls=%d, want control-1 after 3 calls", nodes.GetLeader(), f.cluster.nodesCalls.Load())
	}
}

func TestWaitPhase(t *testing.T) {
	c, f := newTestClient(t)
	placed, err := c.Machine.WaitPhase(context.Background(), "machine-1", machinepb.Phase_PHASE_RUNNING, time.Second)
	if err != nil || placed.Phase != machinepb.Phase_PHASE_RUNNING {
		t.Fatalf("WaitPhase = %v, %v", placed, err)
	}
	f.machine.phase.Store(int32(machinepb.Phase_PHASE_STOPPED))
	if _, err := c.Machine.WaitPhase(context.Background(), "machine-1", machinepb.Phase_PHASE_RUNNING, 300*time.Millisecond); err == nil {
		t.Fatal("want timeout error")
	}
}

// The cluster refuses a start that leaves out size or inside
// (InvalidArgument: the request leaves out start.oci.size, seen live
// against virtax 0.1.24). Image.OCI must fill both: the Python SDK's
// default size, and what the image says to run.
func TestImageOCIFillsSizeAndInside(t *testing.T) {
	c, _ := newTestClient(t)
	start, err := c.Image.OCI(context.Background(), "docker.io/library/nginx:1.29", Described("web", nil))
	if err != nil {
		t.Fatal(err)
	}
	oci := start.GetOci()
	if oci == nil {
		t.Fatalf("start = %v, want OCI", start)
	}
	if oci.Disk != "disk-1" {
		t.Fatalf("disk = %q, want disk-1", oci.Disk)
	}
	if oci.Size.GetCpus() != 1 || oci.Size.GetMemory() != GiB {
		t.Fatalf("size = %+v, want 1 CPU / 1 GiB", oci.Size)
	}
	run := oci.Inside.GetRun()
	if run == nil || len(run.Command) != 1 || run.Command[0] != "nginx" {
		t.Fatalf("inside.run = %+v, want nginx from image says", run)
	}
	if len(run.Args) != 2 || run.GetWorkdir() != "/srv" || run.GetUser() != "www" || run.GetStopSignal() != "SIGTERM" {
		t.Fatalf("inside.run = %+v, want args/workdir/user/stop signal carried", run)
	}
	env := oci.Inside.GetEnvironment().GetEnv()
	if env["MODE"].GetValue() != "prod" {
		t.Fatalf("env = %v, want MODE=prod", env)
	}
}

func TestImageEFIFillsSize(t *testing.T) {
	c, _ := newTestClient(t)
	start, err := c.Image.EFI(context.Background(), "https://example.invalid/disk.raw", Described("efi", nil))
	if err != nil {
		t.Fatal(err)
	}
	efi := start.GetEfi()
	if efi == nil || efi.Disk != "disk-efi" {
		t.Fatalf("start = %v, want EFI from disk-efi", start)
	}
	if efi.Size.GetCpus() != 1 || efi.Size.GetMemory() != GiB {
		t.Fatalf("size = %+v, want 1 CPU / 1 GiB", efi.Size)
	}
}

func TestImageFailedDisk(t *testing.T) {
	c, _ := newTestClient(t)
	_, err := c.Image.OCI(context.Background(), "docker.io/library/missing:0", Described("web", nil))
	if err == nil || !strings.Contains(err.Error(), "image not found") {
		t.Fatalf("err = %v, want the disk failure surfaced", err)
	}
}

// An API failure without a detail message still maps to *Error, with an
// empty Detail and the gRPC code and message intact.
func TestErrorMappingNoDetail(t *testing.T) {
	c, _ := newTestClient(t)
	_, err := c.Machine.Get(context.Background(), "plain")
	var ve *Error
	if !errors.As(err, &ve) {
		t.Fatalf("err = %T %v, want *Error", err, err)
	}
	if ve.Code != codes.Internal || ve.Detail != "" || ve.Message != "boom" {
		t.Fatalf("Error = %+v", ve)
	}
	if IsNoLeader(err) {
		t.Fatal("plain internal error reported as no-leader")
	}
}

// A point start must carry a disk as well as the point (the cluster
// refuses start.point.disk left out, seen live). Image.Point copies
// the point's boot disk — not its data disks — and fills both.
func TestImagePointCopiesBootDisk(t *testing.T) {
	c, _ := newTestClient(t)
	start, err := c.Image.Point(context.Background(), "point-1", Described("restored", nil))
	if err != nil {
		t.Fatal(err)
	}
	from := start.GetPoint()
	if from == nil || from.Point != "point-1" {
		t.Fatalf("start = %v, want point point-1", start)
	}
	if from.Disk != "disk-copy-of-disk-boot" {
		t.Fatalf("disk = %q, want a copy of the boot disk", from.Disk)
	}
}

// The detail name must survive the real wire shape: a grpc-go server
// attaches the detail message itself with WithDetails, and Details()
// on the receiving side decodes it to the registered proto type, never
// *anypb.Any. wrapError reads the TypeUrl off the status proto instead.
func TestWrapErrorRealWireShape(t *testing.T) {
	st, err := status.New(codes.Unavailable, "no control node leads").WithDetails(&clusterpb.NoLeader{})
	if err != nil {
		t.Fatal(err)
	}
	wrapped := wrapError(st.Err())
	var ve *Error
	if !errors.As(wrapped, &ve) {
		t.Fatalf("wrapped = %T %v, want *Error", wrapped, wrapped)
	}
	if ve.Code != codes.Unavailable || ve.Detail != "virtax.cluster.NoLeader" {
		t.Fatalf("Error = %+v, want Unavailable / virtax.cluster.NoLeader", ve)
	}
	if !IsNoLeader(wrapped) {
		t.Fatal("IsNoLeader false for a real NoLeader status")
	}
	// Wrapping twice must not nest.
	if again := wrapError(wrapped); again != wrapped {
		t.Fatalf("wrapError(wrapError(err)) = %v, want the same error", again)
	}

	st, err = status.New(codes.NotFound, "no such machine").WithDetails(&machinepb.NoSuchMachine{Machine: "m-1"})
	if err != nil {
		t.Fatal(err)
	}
	wrapped = wrapError(st.Err())
	if !errors.As(wrapped, &ve) || ve.Detail != "virtax.machine.NoSuchMachine" {
		t.Fatalf("Error = %+v, want Detail virtax.machine.NoSuchMachine", ve)
	}
	if IsNoLeader(wrapped) {
		t.Fatal("NoSuchMachine reported as no-leader")
	}
}

// The bearer proof must arrive on a real RPC, not just exist as metadata.
func TestBearerMetadataOnRPC(t *testing.T) {
	c, f := newTestClient(t, grpc.WithPerRPCCredentials(bearer{"sekret"}))
	if _, err := c.Cluster.Nodes(context.Background()); err != nil {
		t.Fatal(err)
	}
	if got, _ := f.cluster.auth.Load().(string); got != "Bearer sekret" {
		t.Fatalf("authorization on the wire = %q, want %q", got, "Bearer sekret")
	}
}

// WithAPIKey("") is explicit: no key, even with VIRTAX_API_KEY set.
func TestWithAPIKeyExplicitEmpty(t *testing.T) {
	t.Setenv("VIRTAX_API_KEY", "env-key")

	var cfg config
	if got := cfg.resolveAPIKey(); got != "env-key" {
		t.Fatalf("no option: key = %q, want env-key", got)
	}
	WithAPIKey("")(&cfg)
	if got := cfg.resolveAPIKey(); got != "" {
		t.Fatalf("WithAPIKey(\"\"): key = %q, want empty (no env fallback)", got)
	}
	WithAPIKey("given")(&cfg)
	if got := cfg.resolveAPIKey(); got != "given" {
		t.Fatalf("WithAPIKey(given): key = %q, want given", got)
	}
}

// A command killed by a signal must not report exit code 0.
func TestInsideRunSignal(t *testing.T) {
	c, _ := newTestClient(t)
	stdout, _, code, err := c.Inside.Run(context.Background(), "machine-1", "signal")
	if code != -1 {
		t.Fatalf("code = %d, want -1 for a signalled command", code)
	}
	if err == nil || !strings.Contains(err.Error(), "SIGKILL") {
		t.Fatalf("err = %v, want it to name the signal", err)
	}
	if string(stdout) != "signal\n" {
		t.Fatalf("stdout = %q, want output collected before the kill", stdout)
	}
}

// A stream that ends without an exit is an error, not exit 0.
func TestInsideRunNoExit(t *testing.T) {
	c, _ := newTestClient(t)
	_, _, code, err := c.Inside.Run(context.Background(), "machine-1", "noexit")
	if code != -1 || err == nil {
		t.Fatalf("code=%d err=%v, want -1 and an error", code, err)
	}
}

// End sends the end marker and half-closes the stream.
func TestCommandEndHalfCloses(t *testing.T) {
	c, f := newTestClient(t)
	cmd, err := c.Inside.Exec(context.Background(), "machine-1", "cat")
	if err != nil {
		t.Fatal(err)
	}
	defer cmd.Close()
	if err := cmd.End(); err != nil {
		t.Fatal(err)
	}
	for {
		if _, err := cmd.Recv(); err == io.EOF {
			break
		} else if err != nil {
			t.Fatal(err)
		}
	}
	if !f.inside.sawEnd.Load() {
		t.Fatal("server never saw the end marker")
	}
	if !f.inside.sawHalfClose.Load() {
		t.Fatal("server never saw the half-close after End")
	}
}

// Close abandons a command: the stream's context is cancelled and a
// blocked Recv unblocks with an error instead of leaking.
func TestCommandCloseCancels(t *testing.T) {
	c, _ := newTestClient(t)
	cmd, err := c.Inside.Exec(context.Background(), "machine-1", "hang")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := cmd.Recv(); err != nil { // the command's first output
		t.Fatal(err)
	}
	if err := cmd.Close(); err != nil {
		t.Fatal(err)
	}
	if err := cmd.Close(); err != nil { // idempotent
		t.Fatal(err)
	}
	if _, err := cmd.Recv(); err == nil || err == io.EOF {
		t.Fatalf("Recv after Close = %v, want a cancellation error", err)
	}
}

type stubExecStream struct {
	grpc.ClientStream
	sendErr        error
	closeSendCalls atomic.Int32
}

func (s *stubExecStream) Send(*insidepb.ExecRequest) error { return s.sendErr }
func (s *stubExecStream) Recv() (*insidepb.Written, error) { return nil, io.EOF }
func (s *stubExecStream) CloseSend() error                 { s.closeSendCalls.Add(1); return nil }

type stubInsideClient struct {
	insidepb.InsideClient
	stream insidepb.Inside_ExecClient
	ctx    context.Context
}

func (s *stubInsideClient) Exec(ctx context.Context, _ ...grpc.CallOption) (insidepb.Inside_ExecClient, error) {
	s.ctx = ctx
	return s.stream, nil
}

// If sending the exec start fails, Exec closes the stream it opened.
func TestExecSendFailureClosesStream(t *testing.T) {
	stream := &stubExecStream{sendErr: status.Error(codes.Unavailable, "gone")}
	stub := &stubInsideClient{stream: stream}
	inside := &Inside{raw: stub}
	if _, err := inside.Exec(context.Background(), "machine-1", "uname"); err == nil {
		t.Fatal("want the send failure back")
	}
	if stream.closeSendCalls.Load() != 1 {
		t.Fatalf("CloseSend called %d times, want 1", stream.closeSendCalls.Load())
	}
	if stub.ctx.Err() == nil {
		t.Fatal("stream context not cancelled after the failed send")
	}
}

// Logs maps stream errors to *Error, detail name included.
func TestLogsErrorMapping(t *testing.T) {
	c, _ := newTestClient(t)
	stream, err := c.Inside.Logs(context.Background(), "missing")
	if err != nil {
		t.Fatal(err)
	}
	_, err = stream.Recv()
	var ve *Error
	if !errors.As(err, &ve) || ve.Code != codes.NotFound || ve.Detail != "virtax.machine.NoSuchMachine" {
		t.Fatalf("err = %v, want *Error NotFound / virtax.machine.NoSuchMachine", err)
	}

	stream, err = c.Inside.Logs(context.Background(), "machine-1")
	if err != nil {
		t.Fatal(err)
	}
	line, err := stream.Recv()
	if err != nil || line.GetLine() != "hello from machine-1" {
		t.Fatalf("line = %v, %v", line, err)
	}
	if _, err := stream.Recv(); err != io.EOF {
		t.Fatalf("second Recv = %v, want io.EOF", err)
	}
}

// TLS roots given through WithDialOptions must win over the default
// credentials: the server presents a self-signed certificate that only
// the caller's root pool trusts.
func TestTLSRootsViaDialOptions(t *testing.T) {
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	tmpl := &x509.Certificate{
		SerialNumber:          big.NewInt(1),
		Subject:               pkix.Name{CommonName: "localhost"},
		DNSNames:              []string{"localhost"},
		NotBefore:             time.Now().Add(-time.Hour),
		NotAfter:              time.Now().Add(time.Hour),
		IsCA:                  true,
		KeyUsage:              x509.KeyUsageCertSign | x509.KeyUsageDigitalSignature,
		ExtKeyUsage:           []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
		BasicConstraintsValid: true,
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, &key.PublicKey, key)
	if err != nil {
		t.Fatal(err)
	}
	certPEM := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der})
	keyDER, err := x509.MarshalECPrivateKey(key)
	if err != nil {
		t.Fatal(err)
	}
	keyPEM := pem.EncodeToMemory(&pem.Block{Type: "EC PRIVATE KEY", Bytes: keyDER})
	serverCert, err := tls.X509KeyPair(certPEM, keyPEM)
	if err != nil {
		t.Fatal(err)
	}
	pool := x509.NewCertPool()
	if !pool.AppendCertsFromPEM(certPEM) {
		t.Fatal("root pool rejected the test certificate")
	}

	lis := bufconn.Listen(1 << 20)
	srv := grpc.NewServer(grpc.Creds(credentials.NewTLS(&tls.Config{
		Certificates: []tls.Certificate{serverCert},
	})))
	clusterctlpb.RegisterClusterServer(srv, &fakeCluster{})
	go srv.Serve(lis)
	t.Cleanup(srv.Stop)

	client, err := NewClient("https://localhost",
		WithAPIKey(""),
		WithDialOptions(
			grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) {
				return lis.DialContext(ctx)
			}),
			grpc.WithTransportCredentials(credentials.NewTLS(&tls.Config{
				RootCAs:    pool,
				ServerName: "localhost",
			})),
		))
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if _, err := client.Cluster.Version(ctx); err != nil {
		t.Fatalf("Version over caller-rooted TLS: %v (dial options not overriding defaults?)", err)
	}
}

// --- leader following + event waits -------------------------------------

type leaderNode struct {
	clusterctlpb.UnimplementedClusterServer
	name       string
	leaderAt   string
	versionHit atomic.Int32
	breakNext  atomic.Int32 // refuse this many Version calls as a broken connection
}

func (n *leaderNode) Nodes(context.Context, *clusterctlpb.NodesRequest) (*clusterctlpb.NodesAnswer, error) {
	leader := "control-2"
	return &clusterctlpb.NodesAnswer{
		Leader: &leader,
		Controls: []*clusterpb.Control{
			{Name: "control-1", At: "10.0.0.1"},
			{Name: "control-2", At: n.leaderAt},
		},
	}, nil
}

func (n *leaderNode) Version(context.Context, *clusterctlpb.VersionRequest) (*clusterctlpb.VersionAnswer, error) {
	n.versionHit.Add(1)
	if n.breakNext.Add(-1) >= 0 {
		// A broken connection, not an API failure: Unavailable, no detail.
		return nil, status.Error(codes.Unavailable, "connection refused")
	}
	return &clusterctlpb.VersionAnswer{Build: n.name}, nil
}

func serveNode(t *testing.T, node *leaderNode) *bufconn.Listener {
	t.Helper()
	lis := bufconn.Listen(1 << 20)
	srv := grpc.NewServer()
	clusterctlpb.RegisterClusterServer(srv, node)
	go srv.Serve(lis)
	t.Cleanup(srv.Stop)
	return lis
}

func TestLeaderFollowing(t *testing.T) {
	one := &leaderNode{name: "control-1", leaderAt: "10.0.0.2"}
	two := &leaderNode{name: "control-2", leaderAt: "10.0.0.2"}
	lis := map[string]*bufconn.Listener{
		"10.0.0.1:7400": serveNode(t, one),
		"10.0.0.2:7400": serveNode(t, two),
	}
	client, err := NewClient("cluster.test",
		WithAPIKey(""),
		withResolve(func(_ context.Context, host string) ([]string, error) {
			if host == "cluster.test" {
				return []string{"10.0.0.1"}, nil
			}
			return []string{host}, nil
		}),
		withDial(func(target string) (*grpc.ClientConn, error) {
			l, ok := lis[target]
			if !ok {
				return nil, status.Errorf(codes.Unavailable, "no such node %s", target)
			}
			return grpc.NewClient("passthrough:///bufnet",
				grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) {
					return l.DialContext(ctx)
				}),
				grpc.WithTransportCredentials(insecure.NewCredentials()))
		}),
	)
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()

	// The first call finds the leader through control-1 and lands on it.
	ans, err := client.Cluster.Version(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if ans.Build != "control-2" || two.versionHit.Load() != 1 || one.versionHit.Load() != 0 {
		t.Fatalf("version answered by %q (hits one=%d two=%d), want leader control-2",
			ans.Build, one.versionHit.Load(), two.versionHit.Load())
	}

	// The leader's connection breaks: the call fails, the client moves
	// on and finds the leader again, and the next call succeeds.
	two.breakNext.Store(1)
	if _, err := client.Cluster.Version(context.Background()); err == nil {
		t.Fatal("broken leader connection: want error")
	}
	ans, err = client.Cluster.Version(context.Background())
	if err != nil {
		t.Fatalf("after leader break: %v", err)
	}
	if ans.Build != "control-2" {
		t.Fatalf("after leader break answered by %q, want control-2", ans.Build)
	}
}

type eventCluster struct {
	clusterctlpb.UnimplementedClusterServer
	machine *fakeMachine
}

func (e *eventCluster) Events(req *clusterctlpb.EventsRequest, stream clusterctlpb.Cluster_EventsServer) error {
	// The machine reaches running shortly after the stream opens,
	// told as a phase event at a shared position.
	time.Sleep(50 * time.Millisecond)
	e.machine.phase.Store(int32(machinepb.Phase_PHASE_RUNNING))
	to := machinepb.Phase_PHASE_RUNNING
	_ = stream.Send(&clusterctlpb.Event{At: 7, What: &clusterctlpb.Event_MachinePhase{
		MachinePhase: &clusterctlpb.MachinePhase{Machine: "machine-1", To: to},
	}})
	<-stream.Context().Done()
	return nil
}

func TestWaitPhaseFollowsEvents(t *testing.T) {
	fm := &fakeMachine{}
	fm.phase.Store(int32(machinepb.Phase_PHASE_STOPPED))
	// Re-register cluster with the event stream on a fresh server.
	lis := bufconn.Listen(1 << 20)
	srv := grpc.NewServer()
	clusterctlpb.RegisterClusterServer(srv, &eventCluster{machine: fm})
	machinectlpb.RegisterMachineServer(srv, fm)
	go srv.Serve(lis)
	defer srv.Stop()
	conn, err := grpc.NewClient("passthrough:///bufnet",
		grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) {
			return lis.DialContext(ctx)
		}),
		grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	client, err := NewClient("", WithAPIKey(""), withConn(conn))
	if err != nil {
		t.Fatal(err)
	}
	start := time.Now()
	placed, err := client.Machine.WaitPhase(context.Background(), "machine-1",
		machinepb.Phase_PHASE_RUNNING, 5*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	if placed.Phase != machinepb.Phase_PHASE_RUNNING {
		t.Fatalf("phase %s, want running", placed.Phase)
	}
	if took := time.Since(start); took > 2*time.Second {
		t.Fatalf("wait took %s; the event should wake it, not the 3s re-read", took)
	}
}
