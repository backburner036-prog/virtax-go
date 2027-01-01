package virtax

// Error-path and failure-mode tests for the hand-written layer: what a
// caller sees when streams break, images fail to build, waits time out,
// and leader following cannot reach or identify a leader. These pin the
// documented behavior (errors surface mapped, output collected so far is
// kept, a broken leader is left) rather than the happy paths already
// covered in virtax_test.go and services_test.go.

import (
	"context"
	"errors"
	"io"
	"net"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/connectivity"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/grpc/test/bufconn"

	clusterpb "github.com/backburner036-prog/virtax-go/gen/clusterpb"
	clusterctlpb "github.com/backburner036-prog/virtax-go/gen/control/clusterpb"
	diskpb "github.com/backburner036-prog/virtax-go/gen/control/diskpb"
	insidepb "github.com/backburner036-prog/virtax-go/gen/control/insidepb"
	machinectlpb "github.com/backburner036-prog/virtax-go/gen/control/machinepb"
	pointpb "github.com/backburner036-prog/virtax-go/gen/control/pointpb"
	machinepb "github.com/backburner036-prog/virtax-go/gen/machinepb"
)

// --- Inside: broken streams ----------------------------------------------

type queueExecStream struct {
	grpc.ClientStream
	items    []queueItem
	sendErr  error // fail every Send
	failSend int   // fail the Nth Send (1-based), 0 = never
	sends    int
}

type queueItem struct {
	written *insidepb.Written
	err     error
}

func (s *queueExecStream) Send(*insidepb.ExecRequest) error {
	s.sends++
	if s.sendErr != nil {
		return s.sendErr
	}
	if s.failSend > 0 && s.sends == s.failSend {
		return status.Error(codes.Unavailable, "send broke")
	}
	return nil
}

func (s *queueExecStream) Recv() (*insidepb.Written, error) {
	if len(s.items) == 0 {
		return nil, io.EOF
	}
	item := s.items[0]
	s.items = s.items[1:]
	return item.written, item.err
}

func (s *queueExecStream) CloseSend() error { return nil }

type queueInsideClient struct {
	insidepb.InsideClient
	stream  insidepb.Inside_ExecClient
	execErr error
	logsErr error
}

func (s *queueInsideClient) Exec(context.Context, ...grpc.CallOption) (insidepb.Inside_ExecClient, error) {
	return s.stream, s.execErr
}

func (s *queueInsideClient) Logs(context.Context, *insidepb.LogsRequest, ...grpc.CallOption) (insidepb.Inside_LogsClient, error) {
	return nil, s.logsErr
}

func writtenOutput(s string) queueItem {
	return queueItem{written: &insidepb.Written{Written: &insidepb.Written_Output{Output: []byte(s)}}}
}

func writtenErrors(s string) queueItem {
	return queueItem{written: &insidepb.Written{Written: &insidepb.Written_Errors{Errors: []byte(s)}}}
}

func writtenExit(code int32) queueItem {
	return queueItem{written: &insidepb.Written{Written: &insidepb.Written_Exited{
		Exited: &insidepb.Exited{Exited: &insidepb.Exited_Code{Code: code}},
	}}}
}

// A stream that cannot even be created, and a Logs stream refused at
// creation, surface as mapped *Error — not a half-open Command.
func TestInsideStreamCreationErrors(t *testing.T) {
	inside := &Inside{raw: &queueInsideClient{
		execErr: status.Error(codes.Unavailable, "no route"),
		logsErr: status.Error(codes.NotFound, "no such machine"),
	}}
	if _, err := inside.Exec(context.Background(), "m1", "uname"); err == nil {
		t.Fatal("Exec with a refused stream: want error")
	} else {
		var ve *Error
		if !errors.As(err, &ve) || ve.Code != codes.Unavailable {
			t.Fatalf("Exec err = %v, want *Error Unavailable", err)
		}
	}
	if _, err := inside.Logs(context.Background(), "m1"); err == nil {
		t.Fatal("Logs with a refused stream: want error")
	} else {
		var ve *Error
		if !errors.As(err, &ve) || ve.Code != codes.NotFound {
			t.Fatalf("Logs err = %v, want *Error NotFound", err)
		}
	}
	// Run reports the same failure with exit code -1, never a false 0.
	if _, _, code, err := inside.Run(context.Background(), "m1", "uname"); err == nil || code != -1 {
		t.Fatalf("Run code=%d err=%v, want -1 and the stream error", code, err)
	}
}

// Kept-command markers (Taken/Joined/Missed) are read past, stderr is
// flagged as errors, and a broken Recv surfaces mapped.
func TestCommandRecvVariants(t *testing.T) {
	stream := &queueExecStream{items: []queueItem{
		{written: &insidepb.Written{Written: &insidepb.Written_Taken{Taken: &insidepb.Taken{}}}},
		writtenErrors("warn\n"),
		writtenExit(3),
	}}
	cmd := &Command{stream: stream, cancel: func() {}}
	out, err := cmd.Recv()
	if err != nil || !out.Errors || string(out.Data) != "warn\n" {
		t.Fatalf("Recv past Taken = %+v, %v; want stderr warn", out, err)
	}
	out, err = cmd.Recv()
	if err != nil || out.Exited.GetCode() != 3 {
		t.Fatalf("Recv exit = %+v, %v; want code 3", out, err)
	}

	broken := &Command{stream: &queueExecStream{items: []queueItem{
		{err: status.Error(codes.Unavailable, "stream broke")},
	}}, cancel: func() {}}
	if _, err := broken.Recv(); err == nil {
		t.Fatal("Recv on a broken stream: want error")
	} else {
		var ve *Error
		if !errors.As(err, &ve) || ve.Code != codes.Unavailable {
			t.Fatalf("Recv err = %v, want *Error Unavailable", err)
		}
	}
}

// End failing to send the end marker surfaces the failure, and Run
// keeps stdout/stderr collected before a mid-stream break.
func TestCommandEndAndRunFailures(t *testing.T) {
	cmd := &Command{stream: &queueExecStream{
		sendErr: status.Error(codes.Unavailable, "gone"),
	}, cancel: func() {}}
	if err := cmd.End(); err == nil {
		t.Fatal("End with a broken send: want error")
	}

	// Start sends fine, the end marker (second Send) breaks.
	inside := &Inside{raw: &queueInsideClient{stream: &queueExecStream{failSend: 2}}}
	if _, _, code, err := inside.Run(context.Background(), "m1", "cat"); err == nil || code != -1 {
		t.Fatalf("Run with broken End code=%d err=%v, want -1 and error", code, err)
	}

	// Output, then the stream breaks before any exit: what was
	// collected is returned with the error.
	inside = &Inside{raw: &queueInsideClient{stream: &queueExecStream{items: []queueItem{
		writtenOutput("out\n"),
		writtenErrors("err\n"),
		{err: status.Error(codes.Unavailable, "broke mid-run")},
	}}}}
	stdout, stderr, code, err := inside.Run(context.Background(), "m1", "job")
	if err == nil || code != -1 {
		t.Fatalf("Run broken mid-stream code=%d err=%v, want -1 and error", code, err)
	}
	if string(stdout) != "out\n" || string(stderr) != "err\n" {
		t.Fatalf("Run kept stdout=%q stderr=%q, want both collected", stdout, stderr)
	}

	// A clean run separates stderr from stdout and reports the code.
	inside = &Inside{raw: &queueInsideClient{stream: &queueExecStream{items: []queueItem{
		writtenOutput("out\n"),
		writtenErrors("err\n"),
		writtenExit(7),
	}}}}
	stdout, stderr, code, err = inside.Run(context.Background(), "m1", "job")
	if err != nil || code != 7 || string(stdout) != "out\n" || string(stderr) != "err\n" {
		t.Fatalf("Run = %q %q %d %v, want out/err/7/nil", stdout, stderr, code, err)
	}
}

// --- Images: every build step can fail ------------------------------------

type stubDiskClient struct {
	diskpb.DiskClient
	fromErr  error
	readyErr error
	copyErr  error
	ready    *machinepb.Disk
}

func (s *stubDiskClient) FromImage(context.Context, *diskpb.FromImageRequest, ...grpc.CallOption) (*machinepb.Disk, error) {
	return &machinepb.Disk{Id: "disk-1"}, s.fromErr
}

func (s *stubDiskClient) FromUrl(context.Context, *diskpb.FromUrlRequest, ...grpc.CallOption) (*machinepb.Disk, error) {
	return &machinepb.Disk{Id: "disk-1"}, s.fromErr
}

func (s *stubDiskClient) Copy(context.Context, *diskpb.CopyRequest, ...grpc.CallOption) (*machinepb.Disk, error) {
	return &machinepb.Disk{Id: "disk-copy"}, s.copyErr
}

func (s *stubDiskClient) Ready(context.Context, *diskpb.ReadyRequest, ...grpc.CallOption) (*machinepb.Disk, error) {
	if s.ready != nil {
		return s.ready, s.readyErr
	}
	return &machinepb.Disk{Id: "disk-1", Ready: true}, s.readyErr
}

type stubPointClient struct {
	pointpb.PointClient
	readyErr error
	ready    *machinepb.Point
}

func (s *stubPointClient) Ready(context.Context, *pointpb.ReadyRequest, ...grpc.CallOption) (*machinepb.Point, error) {
	if s.ready != nil {
		return s.ready, s.readyErr
	}
	return &machinepb.Point{Id: "point-1", Ready: true, Disks: []*machinepb.PointDisk{
		{Name: "boot", Disk: "disk-boot"},
	}}, s.readyErr
}

func TestImageStepFailures(t *testing.T) {
	ctx := context.Background()
	boom := status.Error(codes.Internal, "boom")
	failedDisk := "build failed"
	cases := []struct {
		name string
		img  *Images
		call func(*Images) error
	}{
		{"OCI from-image refused", &Images{disk: &Disks{raw: &stubDiskClient{fromErr: boom}}},
			func(s *Images) error { _, err := s.OCI(ctx, "img", nil); return err }},
		{"OCI ready wait fails", &Images{disk: &Disks{raw: &stubDiskClient{readyErr: boom}}},
			func(s *Images) error { _, err := s.OCI(ctx, "img", nil); return err }},
		{"EFI from-url refused", &Images{disk: &Disks{raw: &stubDiskClient{fromErr: boom}}},
			func(s *Images) error { _, err := s.EFI(ctx, "https://example.invalid/d.raw", nil); return err }},
		{"EFI ready wait fails", &Images{disk: &Disks{raw: &stubDiskClient{readyErr: boom}}},
			func(s *Images) error { _, err := s.EFI(ctx, "https://example.invalid/d.raw", nil); return err }},
		{"Point ready wait fails", &Images{
			disk:  &Disks{raw: &stubDiskClient{}},
			point: &Points{raw: &stubPointClient{readyErr: boom}},
		}, func(s *Images) error { _, err := s.Point(ctx, "point-1", nil); return err }},
		{"Point boot copy refused", &Images{
			disk:  &Disks{raw: &stubDiskClient{copyErr: boom}},
			point: &Points{raw: &stubPointClient{}},
		}, func(s *Images) error { _, err := s.Point(ctx, "point-1", nil); return err }},
		{"Point boot copy fails to build", &Images{
			disk:  &Disks{raw: &stubDiskClient{ready: &machinepb.Disk{Id: "disk-copy", Failed: &failedDisk}}},
			point: &Points{raw: &stubPointClient{}},
		}, func(s *Images) error { _, err := s.Point(ctx, "point-1", nil); return err }},
	}
	for _, tc := range cases {
		if err := tc.call(tc.img); err == nil {
			t.Errorf("%s: want error, got nil", tc.name)
		}
	}
}

// --- WaitPhase / followEvents ---------------------------------------------

type stubMachineClient struct {
	machinectlpb.MachineClient
	placed *clusterpb.Placed
	err    error
}

func (s *stubMachineClient) Get(context.Context, *machinectlpb.GetRequest, ...grpc.CallOption) (*clusterpb.Placed, error) {
	return s.placed, s.err
}

func TestWaitPhaseGetErrorAndCancel(t *testing.T) {
	machines := &Machines{raw: &stubMachineClient{err: status.Error(codes.NotFound, "gone")}}
	if _, err := machines.WaitPhase(context.Background(), "m1", machinepb.Phase_PHASE_RUNNING, time.Second); err == nil {
		t.Fatal("WaitPhase with a failing Get: want error")
	}

	// The machine never reaches the phase and the context ends: the
	// last placement comes back with the timeout, not a bare error.
	machines = &Machines{raw: &stubMachineClient{
		placed: &clusterpb.Placed{Id: "m1", Phase: machinepb.Phase_PHASE_STOPPED},
	}}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	placed, err := machines.WaitPhase(ctx, "m1", machinepb.Phase_PHASE_RUNNING, 0)
	if err == nil || placed == nil || placed.Phase != machinepb.Phase_PHASE_STOPPED {
		t.Fatalf("WaitPhase cancelled = %v, %v; want last placement + error", placed, err)
	}
	if !strings.Contains(err.Error(), "still") {
		t.Fatalf("WaitPhase err = %v, want it to name the phases", err)
	}
}

type stubEventsStream struct {
	grpc.ClientStream
	events []*clusterctlpb.Event
	err    error
}

func (s *stubEventsStream) Recv() (*clusterctlpb.Event, error) {
	if len(s.events) == 0 {
		return nil, s.err
	}
	event := s.events[0]
	s.events = s.events[1:]
	return event, nil
}

type stubClusterClient struct {
	clusterctlpb.ClusterClient
	calls   atomic.Int32
	afters  []uint64
	streams []func() (clusterctlpb.Cluster_EventsClient, error)
}

func (s *stubClusterClient) Events(_ context.Context, req *clusterctlpb.EventsRequest, _ ...grpc.CallOption) (clusterctlpb.Cluster_EventsClient, error) {
	n := int(s.calls.Add(1)) - 1
	if req.After != nil {
		s.afters = append(s.afters, *req.After)
	}
	if n < len(s.streams) {
		return s.streams[n]()
	}
	return nil, status.Error(codes.Unavailable, "no stream")
}

// followEvents survives a refused stream and a broken one, resumes
// from just before the last position seen (events can share one), and
// stops when the context ends.
func TestFollowEventsResumesAndStops(t *testing.T) {
	cluster := &stubClusterClient{streams: []func() (clusterctlpb.Cluster_EventsClient, error){
		func() (clusterctlpb.Cluster_EventsClient, error) {
			return nil, status.Error(codes.Unavailable, "refused")
		},
		func() (clusterctlpb.Cluster_EventsClient, error) {
			return &stubEventsStream{
				events: []*clusterctlpb.Event{{At: 5}, {At: 5}},
				err:    status.Error(codes.Unavailable, "broke"),
			}, nil
		},
	}}
	machines := &Machines{cluster: cluster}
	ctx, cancel := context.WithCancel(context.Background())
	wake := make(chan struct{}, 8)
	done := make(chan struct{})
	go func() {
		machines.followEvents(ctx, "m1", wake)
		close(done)
	}()
	// Refused stream wakes the wait; the broken stream's events wake
	// it again; then the follower retries with after=4 (5-1).
	deadline := time.After(5 * time.Second)
	for cluster.calls.Load() < 3 {
		select {
		case <-deadline:
			t.Fatalf("followEvents made %d Events calls, want at least 3", cluster.calls.Load())
		case <-time.After(10 * time.Millisecond):
		}
	}
	cancel()
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("followEvents did not stop on context cancel")
	}
	if len(cluster.afters) == 0 || cluster.afters[len(cluster.afters)-1] != 4 {
		t.Fatalf("resume positions = %v, want last 4 (before shared position 5)", cluster.afters)
	}
	if len(wake) == 0 {
		t.Fatal("followEvents never woke the wait")
	}
}

// --- wire: resolution, dialing, leader following failures ------------------

func TestResolveHostFailure(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := resolveHost(ctx, "cluster.example"); err == nil {
		t.Fatal("resolveHost with a cancelled context: want error")
	}
}

func TestWireConnToCacheAndDialError(t *testing.T) {
	dials := atomic.Int32{}
	w := &wireConn{host: "cluster.test", port: ControlPort,
		dial: func(target string) (*grpc.ClientConn, error) {
			dials.Add(1)
			if strings.Contains(target, "10.0.0.9") {
				return nil, status.Error(codes.Unavailable, "refused")
			}
			return grpc.NewClient(target, grpc.WithTransportCredentials(insecure.NewCredentials()))
		}}
	defer w.close()
	first, err := w.connTo("10.0.0.1")
	if err != nil {
		t.Fatal(err)
	}
	again, err := w.connTo("10.0.0.1")
	if err != nil || again != first || dials.Load() != 1 {
		t.Fatalf("connTo cache: same=%v dials=%d err=%v, want cached after 1 dial", again == first, dials.Load(), err)
	}
	if _, err := w.connTo("10.0.0.9"); err == nil {
		t.Fatal("connTo with a failing dial: want error")
	}
}

func TestWirePickAndOpenFailures(t *testing.T) {
	w := &wireConn{host: "cluster.test", port: ControlPort}
	if _, err := w.pick(); err == nil {
		t.Fatal("pick with no known nodes: want error")
	}
	w.findLeader(context.Background()) // no node to ask: leaves leader unset
	if w.leader != "" {
		t.Fatalf("leader = %q, want unset", w.leader)
	}

	closed := &wireConn{host: "cluster.test", closed: true}
	if err := closed.open(context.Background()); err == nil {
		t.Fatal("open on a closed client: want error")
	}
	unresolvable := &wireConn{host: "cluster.test",
		resolve: func(context.Context, string) ([]string, error) { return nil, errors.New("nxdomain") }}
	if err := unresolvable.open(context.Background()); err == nil {
		t.Fatal("open with failing resolution: want error")
	}
	empty := &wireConn{host: "cluster.test",
		resolve: func(context.Context, string) ([]string, error) { return nil, nil }}
	if err := empty.open(context.Background()); err == nil {
		t.Fatal("open with no addresses: want error")
	}

	// Invoke and NewStream surface the open failure, and a pick
	// failure after a successful open.
	if err := closed.Invoke(context.Background(), "/x.Y/Z", nil, nil); err == nil {
		t.Fatal("Invoke on a closed client: want error")
	}
	if _, err := closed.NewStream(context.Background(), &grpc.StreamDesc{}, "/x.Y/Z"); err == nil {
		t.Fatal("NewStream on a closed client: want error")
	}
	opened := &wireConn{host: "cluster.test", port: ControlPort, opened: true}
	if err := opened.Invoke(context.Background(), "/x.Y/Z", nil, nil); err == nil {
		t.Fatal("Invoke with no known nodes: want error")
	}
	if _, err := opened.NewStream(context.Background(), &grpc.StreamDesc{}, "/x.Y/Z"); err == nil {
		t.Fatal("NewStream with no known nodes: want error")
	}

	// moveOn steps to the next known node when no leader is followed.
	stepper := &wireConn{known: []string{"10.0.0.1", "10.0.0.2"}}
	stepper.moveOn()
	if stepper.next != 1 {
		t.Fatalf("moveOn next = %d, want 1", stepper.next)
	}
}

type nodesNode struct {
	clusterctlpb.UnimplementedClusterServer
	answer *clusterctlpb.NodesAnswer
	err    error
}

func (n *nodesNode) Nodes(context.Context, *clusterctlpb.NodesRequest) (*clusterctlpb.NodesAnswer, error) {
	return n.answer, n.err
}

func wireToNode(t *testing.T, node clusterctlpb.ClusterServer,
	resolve func(context.Context, string) ([]string, error),
	dial func(string) (*grpc.ClientConn, error)) *wireConn {
	t.Helper()
	lis := bufconn.Listen(1 << 20)
	srv := grpc.NewServer()
	clusterctlpb.RegisterClusterServer(srv, node)
	go srv.Serve(lis)
	t.Cleanup(srv.Stop)
	if dial == nil {
		dial = func(string) (*grpc.ClientConn, error) {
			return grpc.NewClient("passthrough:///bufnet",
				grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) {
					return lis.DialContext(ctx)
				}),
				grpc.WithTransportCredentials(insecure.NewCredentials()))
		}
	}
	return &wireConn{host: "cluster.test", port: ControlPort,
		known: []string{"10.0.0.1"}, opened: true, resolve: resolve, dial: dial}
}

func leaderAnswer(at string) *clusterctlpb.NodesAnswer {
	leader := "control-2"
	return &clusterctlpb.NodesAnswer{
		Leader:   &leader,
		Controls: []*clusterpb.Control{{Name: "control-2", At: at}},
	}
}

// Every way findLeader can fail leaves calls going through the known
// nodes with no leader followed — never a wrong or half-set leader.
func TestFindLeaderFailures(t *testing.T) {
	ctx := context.Background()
	resolveSelf := func(_ context.Context, host string) ([]string, error) { return []string{host}, nil }

	cases := []struct {
		name    string
		node    clusterctlpb.ClusterServer
		resolve func(context.Context, string) ([]string, error)
		dial    func(string) (*grpc.ClientConn, error)
	}{
		{"Nodes refused", &nodesNode{err: status.Error(codes.Unavailable, "down")}, resolveSelf, nil},
		{"no leader named", &nodesNode{answer: &clusterctlpb.NodesAnswer{}}, resolveSelf, nil},
		{"leader not among controls", &nodesNode{answer: func() *clusterctlpb.NodesAnswer {
			leader := "ghost"
			return &clusterctlpb.NodesAnswer{Leader: &leader,
				Controls: []*clusterpb.Control{{Name: "control-1", At: "10.0.0.1"}}}
		}()}, resolveSelf, nil},
		{"leader address unresolvable", &nodesNode{answer: leaderAnswer("leader.invalid")},
			func(context.Context, string) ([]string, error) { return nil, errors.New("nxdomain") }, nil},
		{"leader address resolves empty", &nodesNode{answer: leaderAnswer("leader.test")},
			func(context.Context, string) ([]string, error) { return nil, nil }, nil},
	}
	for _, tc := range cases {
		w := wireToNode(t, tc.node, tc.resolve, tc.dial)
		w.findLeader(ctx)
		if w.leader != "" {
			t.Errorf("%s: leader = %q, want unset", tc.name, w.leader)
		}
		w.close()
	}

	// The leader's own address is not a known node and dialing it
	// fails: not followed.
	lis := bufconn.Listen(1 << 20)
	srv := grpc.NewServer()
	clusterctlpb.RegisterClusterServer(srv, &nodesNode{answer: leaderAnswer("10.0.0.9")})
	go srv.Serve(lis)
	t.Cleanup(srv.Stop)
	w := &wireConn{host: "cluster.test", port: ControlPort, known: []string{"10.0.0.1"}, opened: true,
		resolve: resolveSelf,
		dial: func(target string) (*grpc.ClientConn, error) {
			if strings.Contains(target, "10.0.0.9") {
				return nil, status.Error(codes.Unavailable, "refused")
			}
			return grpc.NewClient("passthrough:///bufnet",
				grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) {
					return lis.DialContext(ctx)
				}),
				grpc.WithTransportCredentials(insecure.NewCredentials()))
		}}
	w.findLeader(ctx)
	if w.leader != "" {
		t.Fatalf("unreachable leader followed: leader = %q, want unset", w.leader)
	}
	w.close()

	// The leader dials but never answers within the probe second
	// (behind a tunnel): not followed either.
	w = &wireConn{host: "cluster.test", port: ControlPort, known: []string{"10.0.0.1"}, opened: true,
		resolve: resolveSelf,
		dial: func(target string) (*grpc.ClientConn, error) {
			if strings.Contains(target, "10.0.0.9") {
				return grpc.NewClient("127.0.0.1:1",
					grpc.WithTransportCredentials(insecure.NewCredentials()))
			}
			return grpc.NewClient("passthrough:///bufnet",
				grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) {
					return lis.DialContext(ctx)
				}),
				grpc.WithTransportCredentials(insecure.NewCredentials()))
		}}
	w.findLeader(ctx)
	if w.leader != "" {
		t.Fatalf("silent leader followed: leader = %q, want unset", w.leader)
	}
	w.close()
}

// The NoLeader retry backs off (200ms doubling, capped at a second)
// and gives up promptly when the caller's context ends mid-pause.
func TestRetryBackoffAndContextCancel(t *testing.T) {
	st, _ := status.New(codes.Unavailable, "no control node leads").WithDetails(&clusterpb.NoLeader{})
	w := &wireConn{leaderWait: 30 * time.Second}
	calls := atomic.Int32{}
	ctx, cancel := context.WithTimeout(context.Background(), 1700*time.Millisecond)
	defer cancel()
	start := time.Now()
	err := w.retry(ctx, func() error {
		calls.Add(1)
		return st.Err()
	})
	if err == nil {
		t.Fatal("retry past context end: want error")
	}
	// Pauses 200+400+800 reach the cap branch before the context ends
	// during the capped 1s pause: a handful of calls, not a spin.
	if got := calls.Load(); got < 3 || got > 6 {
		t.Fatalf("retry made %d calls in %s, want backoff-paced few", got, time.Since(start))
	}
	if took := time.Since(start); took < 1400*time.Millisecond {
		t.Fatalf("retry gave up after %s, before the context ended", took)
	}
}

// Closing a client releases followed-node connections but not a borrowed
// single-endpoint connection.
func TestWireCloseRespectsConnectionOwnership(t *testing.T) {
	single, err := grpc.NewClient("127.0.0.1:1", grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	node, err := grpc.NewClient("127.0.0.1:2", grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	w := &wireConn{single: single, conns: map[string]*grpc.ClientConn{"10.0.0.1:7400": node}}
	if err := w.close(); err != nil {
		t.Fatal(err)
	}
	if err := w.close(); err != nil {
		t.Fatal(err)
	}
	if !w.closed || w.conns != nil {
		t.Fatal("close did not mark closed and drop conns")
	}
	if got := single.GetState(); got == connectivity.Shutdown {
		t.Fatal("close shut down a borrowed single-endpoint connection")
	}
	if got := node.GetState(); got != connectivity.Shutdown {
		t.Fatalf("close left an SDK-owned followed-node connection in state %s", got)
	}
}

// --- client construction failures ------------------------------------------

func TestNewClientAndWrapFailures(t *testing.T) {
	if _, err := NewClient("http://api.example.com"); err == nil {
		t.Fatal("NewClient with a non-API address: want error")
	}
	plain := errors.New("not a status")
	if got := wrapError(plain); got != plain {
		t.Fatalf("wrapError(plain) = %v, want it unchanged", got)
	}
	if got := wrapError(nil); got != nil {
		t.Fatalf("wrapError(nil) = %v, want nil", got)
	}
}
