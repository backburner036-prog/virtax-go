package virtax

import (
	"context"
	"fmt"
	"io"
	"testing"
	"time"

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

// The fakes in virtax_test.go grow the remaining wrapped RPCs here. Each
// echoes the request's identifying fields back, so a wrapper that fills
// the wrong field (or drops force/described/secrets) fails the test
// instead of silently calling the cluster with an empty request.

func (f *fakeCluster) Totals(context.Context, *clusterctlpb.TotalsRequest) (*clusterctlpb.Totals, error) {
	return &clusterctlpb.Totals{Workers: 2, Machines: 3, Cpus: 8}, nil
}

func (f *fakeCluster) Events(req *clusterctlpb.EventsRequest, stream clusterctlpb.Cluster_EventsServer) error {
	// Echo the filters in the event position so the test can see them.
	at := req.GetAfter()
	if req.GetFollow() {
		at += 100
	}
	if req.GetMachine() != "" {
		at += 10
	}
	if req.GetNode() != "" {
		at += 1
	}
	return stream.Send(&clusterctlpb.Event{At: at})
}

func wanted(machine string, phase machinepb.Phase) *clusterpb.Wanted {
	return &clusterpb.Wanted{Machine: machine, Wanted: phase}
}

func (f *fakeMachine) Start(_ context.Context, req *machinectlpb.StartRequest) (*clusterpb.Wanted, error) {
	return wanted(req.Machine, machinepb.Phase_PHASE_RUNNING), nil
}

func (f *fakeMachine) Pause(_ context.Context, req *machinectlpb.PauseRequest) (*clusterpb.Wanted, error) {
	return wanted(req.Machine, machinepb.Phase_PHASE_PAUSED), nil
}

func (f *fakeMachine) Resume(_ context.Context, req *machinectlpb.ResumeRequest) (*clusterpb.Wanted, error) {
	return wanted(req.Machine, machinepb.Phase_PHASE_RUNNING), nil
}

func (f *fakeMachine) Hibernate(_ context.Context, req *machinectlpb.HibernateRequest) (*clusterpb.Wanted, error) {
	return wanted(req.Machine, machinepb.Phase_PHASE_HIBERNATED), nil
}

func (f *fakeMachine) Wake(_ context.Context, req *machinectlpb.WakeRequest) (*clusterpb.Wanted, error) {
	return wanted(req.Machine, machinepb.Phase_PHASE_RUNNING), nil
}

func (f *fakeMachine) Capture(_ context.Context, req *machinectlpb.CaptureRequest) (*machinepb.Point, error) {
	return &machinepb.Point{Id: "point-of-" + req.Machine + "-" + req.Described.GetName()}, nil
}

func (fakeDisk) Create(_ context.Context, req *diskpb.CreateRequest) (*machinepb.Disk, error) {
	return &machinepb.Disk{Id: fmt.Sprintf("disk-%d-%s", req.Size, req.Described.GetName())}, nil
}

func (fakeDisk) Get(_ context.Context, req *diskpb.GetRequest) (*machinepb.Disk, error) {
	return &machinepb.Disk{Id: req.Disk}, nil
}

func (fakeDisk) Remove(_ context.Context, req *diskpb.RemoveRequest) (*diskpb.RemoveAnswer, error) {
	return &diskpb.RemoveAnswer{Removed: req.Disk}, nil
}

func (fakeNetwork) Create(_ context.Context, req *networkpb.CreateRequest) (*machinepb.Network, error) {
	return &machinepb.Network{Id: "net-" + req.Described.GetName()}, nil
}

func (fakeNetwork) Get(_ context.Context, req *networkpb.GetRequest) (*machinepb.Network, error) {
	return &machinepb.Network{Id: req.Network}, nil
}

func (fakeNetwork) Remove(_ context.Context, req *networkpb.RemoveRequest) (*networkpb.RemoveAnswer, error) {
	return &networkpb.RemoveAnswer{Removed: req.Network}, nil
}

func (fakePoint) Get(_ context.Context, req *pointpb.GetRequest) (*machinepb.Point, error) {
	return &machinepb.Point{Id: req.Point}, nil
}

func (fakePoint) Remove(_ context.Context, req *pointpb.RemoveRequest) (*pointpb.RemoveAnswer, error) {
	return &pointpb.RemoveAnswer{Removed: req.Point}, nil
}

func (fakeHost) Get(_ context.Context, req *hostpb.GetRequest) (*clusterpb.Host, error) {
	return &clusterpb.Host{Id: req.Host}, nil
}

func (fakeHost) Remove(_ context.Context, req *hostpb.RemoveRequest) (*hostpb.RemoveAnswer, error) {
	return &hostpb.RemoveAnswer{Removed: req.Host}, nil
}

func (fakeZone) Create(_ context.Context, req *zonepb.CreateRequest) (*clusterpb.Zone, error) {
	return &clusterpb.Zone{Id: "zone-" + req.Domain + "-" + req.Described.GetName()}, nil
}

func (fakeZone) Get(_ context.Context, req *zonepb.GetRequest) (*clusterpb.Zone, error) {
	return &clusterpb.Zone{Id: req.Zone}, nil
}

func (fakeZone) Remove(_ context.Context, req *zonepb.RemoveRequest) (*zonepb.RemoveAnswer, error) {
	return &zonepb.RemoveAnswer{Removed: req.Zone}, nil
}

func (fakeSecret) CreateStore(_ context.Context, req *secretpb.CreateStoreRequest) (*machinepb.SecretStore, error) {
	return &machinepb.SecretStore{Id: fmt.Sprintf("store-%s-%d", req.Described.GetName(), len(req.Secrets))}, nil
}

func (fakeSecret) GetStore(_ context.Context, req *secretpb.GetStoreRequest) (*machinepb.SecretStore, error) {
	return &machinepb.SecretStore{Id: req.Store}, nil
}

func (fakeSecret) RemoveStore(_ context.Context, req *secretpb.RemoveStoreRequest) (*secretpb.RemoveStoreAnswer, error) {
	return &secretpb.RemoveStoreAnswer{Removed: req.Store}, nil
}

func TestDescribedAndMatching(t *testing.T) {
	d := Described("web", map[string]string{"tier": "front"}, "prod", "eu")
	if d.GetName() != "web" || d.GetLabels().GetLabels()["tier"] != "front" ||
		len(d.GetTags().GetTags()) != 2 {
		t.Fatalf("Described = %v", d)
	}
	empty := Described("", nil)
	if empty.Name != nil || empty.Labels != nil || empty.Tags != nil {
		t.Fatalf("Described empty = %v, want all unset", empty)
	}
	m := Matching("web", map[string]string{"tier": "front"}, "prod")
	if m.GetName() != "web" || m.GetLabels()["tier"] != "front" ||
		len(m.GetTags()) != 1 {
		t.Fatalf("Matching = %v", m)
	}
	if Matching("", nil).Name != nil {
		t.Fatal("Matching with no name must leave Name unset")
	}
}

func TestClusterTotalsAndEvents(t *testing.T) {
	c, _ := newTestClient(t)
	ctx := context.Background()
	totals, err := c.Cluster.Totals(ctx)
	if err != nil || totals.Workers != 2 || totals.Machines != 3 {
		t.Fatalf("Totals = %v, %v", totals, err)
	}
	after := uint64(5)
	stream, err := c.Cluster.Events(ctx, &after, true, "machine-1", "node-1")
	if err != nil {
		t.Fatal(err)
	}
	event, err := stream.Recv()
	if err != nil || event.At != 116 { // 5 + follow + machine + node
		t.Fatalf("Events first = %v, %v; want At 116", event, err)
	}
	if _, err := stream.Recv(); err != io.EOF {
		t.Fatalf("Events second Recv err = %v, want EOF", err)
	}
	// No filters: nothing is set on the request.
	stream, err = c.Cluster.Events(ctx, nil, false, "", "")
	if err != nil {
		t.Fatal(err)
	}
	if event, err := stream.Recv(); err != nil || event.At != 0 {
		t.Fatalf("Events unfiltered = %v, %v; want At 0", event, err)
	}
}

func TestMachinePhaseWrappers(t *testing.T) {
	c, _ := newTestClient(t)
	ctx := context.Background()
	phases := []struct {
		name string
		call func() (*clusterpb.Wanted, error)
		want machinepb.Phase
	}{
		{"Start", func() (*clusterpb.Wanted, error) { return c.Machine.Start(ctx, "m1") }, machinepb.Phase_PHASE_RUNNING},
		{"Stop", func() (*clusterpb.Wanted, error) { return c.Machine.Stop(ctx, "m1", true) }, machinepb.Phase_PHASE_STOPPED},
		{"Pause", func() (*clusterpb.Wanted, error) { return c.Machine.Pause(ctx, "m1") }, machinepb.Phase_PHASE_PAUSED},
		{"Resume", func() (*clusterpb.Wanted, error) { return c.Machine.Resume(ctx, "m1") }, machinepb.Phase_PHASE_RUNNING},
		{"Hibernate", func() (*clusterpb.Wanted, error) { return c.Machine.Hibernate(ctx, "m1") }, machinepb.Phase_PHASE_HIBERNATED},
		{"Wake", func() (*clusterpb.Wanted, error) { return c.Machine.Wake(ctx, "m1") }, machinepb.Phase_PHASE_RUNNING},
	}
	for _, tc := range phases {
		got, err := tc.call()
		if err != nil || got.Machine != "m1" || got.Wanted != tc.want {
			t.Errorf("%s = %v, %v; want m1 %s", tc.name, got, err, tc.want)
		}
	}
	point, err := c.Machine.Capture(ctx, "m1", Described("snap", nil))
	if err != nil || point.Id != "point-of-m1-snap" {
		t.Fatalf("Capture = %v, %v", point, err)
	}
	removed, err := c.Machine.Remove(ctx, "m1")
	if err != nil || removed.Removed != "m1" || len(removed.Left) != 1 {
		t.Fatalf("Machine.Remove = %v, %v", removed, err)
	}
}

func TestDiskNetworkPointHostZoneSecretWrappers(t *testing.T) {
	c, _ := newTestClient(t)
	ctx := context.Background()
	described := Described("thing", nil)

	disk, err := c.Disk.Create(ctx, 4096, described)
	if err != nil || disk.Id != "disk-4096-thing" {
		t.Fatalf("Disk.Create = %v, %v", disk, err)
	}
	if got, err := c.Disk.Get(ctx, "disk-9"); err != nil || got.Id != "disk-9" {
		t.Fatalf("Disk.Get = %v, %v", got, err)
	}
	if got, err := c.Disk.Remove(ctx, "disk-9"); err != nil || got.Removed != "disk-9" {
		t.Fatalf("Disk.Remove = %v, %v", got, err)
	}
	if got, err := c.Network.Create(ctx, described); err != nil || got.Id != "net-thing" {
		t.Fatalf("Network.Create = %v, %v", got, err)
	}
	if got, err := c.Network.Get(ctx, "net-9"); err != nil || got.Id != "net-9" {
		t.Fatalf("Network.Get = %v, %v", got, err)
	}
	if got, err := c.Network.Remove(ctx, "net-9"); err != nil || got.Removed != "net-9" {
		t.Fatalf("Network.Remove = %v, %v", got, err)
	}
	if got, err := c.Point.Get(ctx, "point-9"); err != nil || got.Id != "point-9" {
		t.Fatalf("Point.Get = %v, %v", got, err)
	}
	if got, err := c.Point.Remove(ctx, "point-9"); err != nil || got.Removed != "point-9" {
		t.Fatalf("Point.Remove = %v, %v", got, err)
	}
	if got, err := c.Host.Get(ctx, "host-9"); err != nil || got.Id != "host-9" {
		t.Fatalf("Host.Get = %v, %v", got, err)
	}
	if got, err := c.Host.Remove(ctx, "host-9"); err != nil || got.Removed != "host-9" {
		t.Fatalf("Host.Remove = %v, %v", got, err)
	}
	if got, err := c.Zone.Create(ctx, "example.com", described); err != nil || got.Id != "zone-example.com-thing" {
		t.Fatalf("Zone.Create = %v, %v", got, err)
	}
	if got, err := c.Zone.Get(ctx, "zone-9"); err != nil || got.Id != "zone-9" {
		t.Fatalf("Zone.Get = %v, %v", got, err)
	}
	if got, err := c.Zone.Remove(ctx, "zone-9"); err != nil || got.Removed != "zone-9" {
		t.Fatalf("Zone.Remove = %v, %v", got, err)
	}
	secrets := map[string][]byte{"token": []byte("value"), "other": []byte("x")}
	if got, err := c.Secret.CreateStore(ctx, secrets, described); err != nil || got.Id != "store-thing-2" {
		t.Fatalf("Secret.CreateStore = %v, %v", got, err)
	}
	if got, err := c.Secret.GetStore(ctx, "store-9"); err != nil || got.Id != "store-9" {
		t.Fatalf("Secret.GetStore = %v, %v", got, err)
	}
	if got, err := c.Secret.RemoveStore(ctx, "store-9"); err != nil || got.Removed != "store-9" {
		t.Fatalf("Secret.RemoveStore = %v, %v", got, err)
	}
	// List with a Matching filter reaches the server (fake ignores it,
	// but the wrapper must not drop or choke on it).
	if list, err := c.Machine.List(ctx, Matching("web", nil, "prod")); err != nil || len(list) != 1 {
		t.Fatalf("Machine.List matching = %v, %v", list, err)
	}
}

func TestCommandWriteAndSignal(t *testing.T) {
	c, f := newTestClient(t)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	cmd, err := c.Inside.Exec(ctx, "machine-1", "cat")
	if err != nil {
		t.Fatal(err)
	}
	defer cmd.Close()
	out, err := cmd.Recv()
	if err != nil || string(out.Data) != "cat\n" {
		t.Fatalf("first Recv = %q, %v", out.Data, err)
	}
	if err := cmd.Write([]byte("hello\n")); err != nil {
		t.Fatalf("Write: %v", err)
	}
	if err := cmd.Signal(insidepb.Signal_SIGNAL_INT); err != nil {
		t.Fatalf("Signal: %v", err)
	}
	if err := cmd.End(); err != nil {
		t.Fatalf("End: %v", err)
	}
	for {
		out, err := cmd.Recv()
		if err == io.EOF {
			break
		}
		if err != nil {
			t.Fatal(err)
		}
		if out.Exited != nil && out.Exited.GetCode() != 0 {
			t.Fatalf("exit code = %d, want 0", out.Exited.GetCode())
		}
	}
	if !f.inside.sawEnd.Load() || !f.inside.sawHalfClose.Load() {
		t.Fatal("server did not see End + half-close")
	}
}

func TestWithLeaderWaitOption(t *testing.T) {
	c, err := NewClient("control.example", WithLeaderWait(250*time.Millisecond))
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
}

// A list failure must surface as an error with no partial result, for
// every wrapped List — never an empty list that looks like "none".
func TestListErrorsPropagate(t *testing.T) {
	c, _ := newTestClient(t)
	ctx := context.Background()
	boom := Matching("boom", nil)
	lists := map[string]func() error{
		"Machine": func() error { _, err := c.Machine.List(ctx, boom); return err },
		"Disk":    func() error { _, err := c.Disk.List(ctx, boom); return err },
		"Network": func() error { _, err := c.Network.List(ctx, boom); return err },
		"Point":   func() error { _, err := c.Point.List(ctx, boom); return err },
		"Host":    func() error { _, err := c.Host.List(ctx, boom); return err },
		"Zone":    func() error { _, err := c.Zone.List(ctx, boom); return err },
		"Secret":  func() error { _, err := c.Secret.ListStores(ctx, boom); return err },
	}
	for name, call := range lists {
		if err := call(); err == nil {
			t.Errorf("%s.List(boom) = nil error, want the API failure", name)
		}
	}
}

func TestImageFailurePaths(t *testing.T) {
	c, _ := newTestClient(t)
	ctx := context.Background()
	if _, err := c.Image.EFI(ctx, "https://example.invalid/missing.raw", Described("efi", nil)); err == nil {
		t.Fatal("EFI from a failed disk: want error")
	}
	if _, err := c.Image.Point(ctx, "failed", Described("x", nil)); err == nil {
		t.Fatal("Point from a failed point: want error")
	}
	if _, err := c.Image.Point(ctx, "noboot", Described("x", nil)); err == nil {
		t.Fatal("Point with no boot disk: want error")
	}
}

func TestHostPortOf(t *testing.T) {
	cases := []struct {
		api  string
		host string
		port int
		ok   bool
	}{
		{"https://api.example.com", "", 0, false},
		{"control-1", "control-1", ControlPort, true},
		{"control-1:9999", "control-1", 9999, true},
		{"10.0.0.5", "10.0.0.5", ControlPort, true},
		{"[2001:db8::1]", "2001:db8::1", ControlPort, true},
		{"[2001:db8::1]:9999", "2001:db8::1", 9999, true},
		{"[2001:db8::1", "", 0, false},
		{"host:notaport", "host:notaport", ControlPort, true},
	}
	for _, tc := range cases {
		host, port, ok := hostPortOf(tc.api)
		if host != tc.host || port != tc.port || ok != tc.ok {
			t.Errorf("hostPortOf(%q) = %q, %d, %v; want %q, %d, %v",
				tc.api, host, port, ok, tc.host, tc.port, tc.ok)
		}
	}
}

func TestResolveHostAndErrorString(t *testing.T) {
	addrs, err := resolveHost(context.Background(), "127.0.0.1")
	if err != nil || len(addrs) != 1 || addrs[0] != "127.0.0.1" {
		t.Fatalf("resolveHost(IP) = %v, %v", addrs, err)
	}
	addrs, err = resolveHost(context.Background(), "localhost")
	if err != nil || len(addrs) == 0 {
		t.Fatalf("resolveHost(localhost) = %v, %v", addrs, err)
	}
	withDetail := &Error{Code: 5, Detail: "virtax.machine.NoSuchMachine", Message: "gone"}
	if got := withDetail.Error(); got != "virtax: virtax.machine.NoSuchMachine (NotFound): gone" {
		t.Fatalf("Error() = %q", got)
	}
	plain := &Error{Code: 13, Message: "boom"}
	if got := plain.Error(); got != "virtax: Internal: boom" {
		t.Fatalf("Error() plain = %q", got)
	}
	if err := (&Client{}).Close(); err != nil {
		t.Fatalf("Close on a client with no wire = %v, want nil", err)
	}
}
