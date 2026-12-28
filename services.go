package virtax

import (
	"context"
	"fmt"
	"time"

	clusterpb "github.com/backburner036-prog/virtax-go/gen/clusterpb"
	clusterctlpb "github.com/backburner036-prog/virtax-go/gen/control/clusterpb"
	diskpb "github.com/backburner036-prog/virtax-go/gen/control/diskpb"
	hostpb "github.com/backburner036-prog/virtax-go/gen/control/hostpb"
	machinectlpb "github.com/backburner036-prog/virtax-go/gen/control/machinepb"
	networkpb "github.com/backburner036-prog/virtax-go/gen/control/networkpb"
	pointpb "github.com/backburner036-prog/virtax-go/gen/control/pointpb"
	secretpb "github.com/backburner036-prog/virtax-go/gen/control/secretpb"
	zonepb "github.com/backburner036-prog/virtax-go/gen/control/zonepb"
	machinepb "github.com/backburner036-prog/virtax-go/gen/machinepb"
)

// Described builds the name/labels/tags a thing is given, the way the
// Python SDK's name=, labels= and tags= arguments do.
func Described(name string, labels map[string]string, tags ...string) *machinepb.Described {
	d := &machinepb.Described{}
	if name != "" {
		d.Name = &name
	}
	if len(labels) > 0 {
		d.Labels = &machinepb.Labels{Labels: labels}
	}
	if len(tags) > 0 {
		d.Tags = &machinepb.Tags{Tags: tags}
	}
	return d
}

// Matching narrows a list by name, labels and tags.
func Matching(name string, labels map[string]string, tags ...string) *machinepb.Matching {
	m := &machinepb.Matching{Labels: labels, Tags: tags}
	if name != "" {
		m.Name = &name
	}
	return m
}

// Clusters is the cluster itself: its nodes, leader, version and totals.
type Clusters struct{ raw clusterctlpb.ClusterClient }

// Nodes lists the control nodes and members, and names the leader.
func (s *Clusters) Nodes(ctx context.Context) (*clusterctlpb.NodesAnswer, error) {
	return s.raw.Nodes(ctx, &clusterctlpb.NodesRequest{})
}

// Version reports the build and rules the cluster runs.
func (s *Clusters) Version(ctx context.Context) (*clusterctlpb.VersionAnswer, error) {
	return s.raw.Version(ctx, &clusterctlpb.VersionRequest{})
}

// Totals reports what the cluster as a whole has and uses.
func (s *Clusters) Totals(ctx context.Context) (*clusterctlpb.Totals, error) {
	return s.raw.Totals(ctx, &clusterctlpb.TotalsRequest{})
}

// Events follows the cluster event stream: machine phase changes,
// disk and point readiness, node joins, leader elections. With follow
// the stream stays open for new events; after resumes past a position
// (Event.At) already seen; machine and node narrow it to one thing.
// The caller owns the stream and should cancel ctx to end it.
func (s *Clusters) Events(ctx context.Context, after *uint64, follow bool, machine, node string) (clusterctlpb.Cluster_EventsClient, error) {
	req := &clusterctlpb.EventsRequest{After: after, Follow: &follow}
	if machine != "" {
		req.Machine = &machine
	}
	if node != "" {
		req.Node = &node
	}
	return s.raw.Events(ctx, req)
}

// Machines is the machines of the cluster.
type Machines struct {
	raw     machinectlpb.MachineClient
	cluster clusterctlpb.ClusterClient // the event stream waits follow
}

// Create starts a machine from start (an OCI image disk, an EFI disk, or a
// point) and answers when the cluster has taken it, before it runs. Use
// WaitPhase to wait for it to run.
func (s *Machines) Create(ctx context.Context, start *machinepb.Start, described *machinepb.Described) (*clusterpb.Placed, error) {
	return s.raw.Create(ctx, &machinectlpb.CreateRequest{Start: start, Described: described})
}

// Get reads one machine by id.
func (s *Machines) Get(ctx context.Context, machine string) (*clusterpb.Placed, error) {
	return s.raw.Get(ctx, &machinectlpb.GetRequest{Machine: machine})
}

// List lists machines, narrowed by matching when given.
func (s *Machines) List(ctx context.Context, matching *machinepb.Matching) ([]*clusterpb.Placed, error) {
	ans, err := s.raw.List(ctx, &machinectlpb.ListRequest{Matching: matching})
	if err != nil {
		return nil, err
	}
	return ans.Machines, nil
}

// Start, Stop, Pause, Resume, Hibernate and Wake ask for a phase; each
// answers what is wanted, and WaitPhase waits for it to be so.
func (s *Machines) Start(ctx context.Context, machine string) (*clusterpb.Wanted, error) {
	return s.raw.Start(ctx, &machinectlpb.StartRequest{Machine: machine})
}

func (s *Machines) Stop(ctx context.Context, machine string, force bool) (*clusterpb.Wanted, error) {
	return s.raw.Stop(ctx, &machinectlpb.StopRequest{Machine: machine, Force: &force})
}

func (s *Machines) Pause(ctx context.Context, machine string) (*clusterpb.Wanted, error) {
	return s.raw.Pause(ctx, &machinectlpb.PauseRequest{Machine: machine})
}

func (s *Machines) Resume(ctx context.Context, machine string) (*clusterpb.Wanted, error) {
	return s.raw.Resume(ctx, &machinectlpb.ResumeRequest{Machine: machine})
}

func (s *Machines) Hibernate(ctx context.Context, machine string) (*clusterpb.Wanted, error) {
	return s.raw.Hibernate(ctx, &machinectlpb.HibernateRequest{Machine: machine})
}

func (s *Machines) Wake(ctx context.Context, machine string) (*clusterpb.Wanted, error) {
	return s.raw.Wake(ctx, &machinectlpb.WakeRequest{Machine: machine})
}

// Capture takes a point of a machine.
func (s *Machines) Capture(ctx context.Context, machine string, described *machinepb.Described) (*machinepb.Point, error) {
	return s.raw.Capture(ctx, &machinectlpb.CaptureRequest{Machine: machine, Described: described})
}

// Remove removes a machine; its disks stay, and are named in the answer.
func (s *Machines) Remove(ctx context.Context, machine string) (*machinectlpb.RemoveAnswer, error) {
	return s.raw.Remove(ctx, &machinectlpb.RemoveRequest{Machine: machine})
}

// WaitPhase waits until a machine is in phase, the context ends, or
// timeout passes (zero waits on the context alone). Like the Python
// SDK's waits it follows the cluster event stream about the machine,
// opened before the machine is first read so no change slips between
// the read and the stream, and re-reads the machine on each event and
// every few seconds beside the stream — a stream that broke between
// the ask and its first event is then found out at the next read. If
// the event stream cannot be opened at all, it falls back to reading
// every 250ms.
func (s *Machines) WaitPhase(ctx context.Context, machine string, phase machinepb.Phase, timeout time.Duration) (*clusterpb.Placed, error) {
	if timeout > 0 {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, timeout)
		defer cancel()
	}
	wake := make(chan struct{}, 1)
	if s.cluster != nil {
		go s.followEvents(ctx, machine, wake)
		// Give the stream a moment to start before the first read,
		// as the Python SDK opens its follower before asking.
		select {
		case <-wake:
		case <-time.After(100 * time.Millisecond):
		case <-ctx.Done():
		}
	}
	for {
		placed, err := s.Get(ctx, machine)
		if err != nil {
			return nil, err
		}
		if placed.Phase == phase {
			return placed, nil
		}
		select {
		case <-ctx.Done():
			return placed, fmt.Errorf("virtax: machine %s still %s, wanted %s: %w", machine, placed.Phase, phase, ctx.Err())
		case <-wake:
		case <-time.After(3 * time.Second):
		}
	}
}

// followEvents keeps an Events stream about one machine open until ctx
// ends, waking the wait on every event. A stream that ends or breaks
// is followed again from the position before the last event seen —
// several events can share one position, and after gives only those
// past it — after a short pause, as in the Python SDK.
func (s *Machines) followEvents(ctx context.Context, machine string, wake chan<- struct{}) {
	var after *uint64
	var last uint64
	seen := false
	for ctx.Err() == nil {
		follow := true
		stream, err := s.cluster.Events(ctx, &clusterctlpb.EventsRequest{
			After: after, Follow: &follow, Machine: &machine,
		})
		if err != nil {
			// No stream: wake the wait so it falls back to its
			// periodic re-reads, and try again shortly.
			select {
			case wake <- struct{}{}:
			default:
			}
			select {
			case <-ctx.Done():
				return
			case <-time.After(250 * time.Millisecond):
			}
			continue
		}
		for {
			event, err := stream.Recv()
			if err != nil {
				break
			}
			if !seen || event.At > last {
				last, seen = event.At, true
			}
			select {
			case wake <- struct{}{}:
			default:
			}
		}
		if seen {
			resume := last
			if resume > 0 {
				resume--
			}
			after = &resume
		}
		select {
		case <-ctx.Done():
			return
		case <-time.After(250 * time.Millisecond):
		}
	}
}

// Disks is the disks of the cluster.
type Disks struct{ raw diskpb.DiskClient }

// Create makes an empty disk of size bytes.
func (s *Disks) Create(ctx context.Context, size uint64, described *machinepb.Described) (*machinepb.Disk, error) {
	return s.raw.Create(ctx, &diskpb.CreateRequest{Size: size, Described: described})
}

// FromImage makes a boot disk from an OCI image reference such as
// "docker.io/library/nginx:1.29". It answers before the disk is ready;
// Ready waits.
func (s *Disks) FromImage(ctx context.Context, image string, described *machinepb.Described) (*machinepb.Disk, error) {
	return s.raw.FromImage(ctx, &diskpb.FromImageRequest{Image: image, Described: described})
}

// FromURL makes a boot disk from the raw disk image a URL serves.
func (s *Disks) FromURL(ctx context.Context, url string, described *machinepb.Described) (*machinepb.Disk, error) {
	return s.raw.FromUrl(ctx, &diskpb.FromUrlRequest{Url: url, Described: described})
}

// Copy copies a disk.
func (s *Disks) Copy(ctx context.Context, disk string, described *machinepb.Described) (*machinepb.Disk, error) {
	return s.raw.Copy(ctx, &diskpb.CopyRequest{Disk: disk, Described: described})
}

// Get reads one disk by id.
func (s *Disks) Get(ctx context.Context, disk string) (*machinepb.Disk, error) {
	return s.raw.Get(ctx, &diskpb.GetRequest{Disk: disk})
}

// List lists disks, narrowed by matching when given.
func (s *Disks) List(ctx context.Context, matching *machinepb.Matching) ([]*machinepb.Disk, error) {
	ans, err := s.raw.List(ctx, &diskpb.ListRequest{Matching: matching})
	if err != nil {
		return nil, err
	}
	return ans.Disks, nil
}

// Ready waits server-side until a disk is ready (or has failed).
func (s *Disks) Ready(ctx context.Context, disk string) (*machinepb.Disk, error) {
	return s.raw.Ready(ctx, &diskpb.ReadyRequest{Disk: disk})
}

// Remove removes a disk.
func (s *Disks) Remove(ctx context.Context, disk string) (*diskpb.RemoveAnswer, error) {
	return s.raw.Remove(ctx, &diskpb.RemoveRequest{Disk: disk})
}

// Images makes boot disks and waits for them in one call, answering what
// Machines.Create takes. It covers the OCI/EFI/point starts only; the
// Python SDK's wider image surface is not wrapped.
type Images struct {
	disk  *Disks
	point *Points
}

// OCI makes a boot disk from an OCI image and waits for it, answering an
// OCI start carrying what the image says to run.
func (s *Images) OCI(ctx context.Context, image string, described *machinepb.Described) (*machinepb.Start, error) {
	disk, err := s.disk.FromImage(ctx, image, described)
	if err != nil {
		return nil, err
	}
	ready, err := s.disk.Ready(ctx, disk.Id)
	if err != nil {
		return nil, err
	}
	if ready.Failed != nil {
		return nil, fmt.Errorf("virtax: disk %s could not be made: %s", ready.Id, ready.GetFailed())
	}
	// The cluster refuses a start without size and inside, so this
	// client fills both here: 1 processor and 1 GiB, and what the image
	// says to run copied into inside. That is this client's workaround,
	// not a port of the Python SDK: Python's image.oci fills no size
	// (machine.create fills it there) and does not send what the image
	// says, leaving the cluster to apply the image defaults.
	oci := &machinepb.FromOci{
		Disk: ready.Id,
		Size: &machinepb.Size{Cpus: 1, Memory: GiB},
	}
	if says := ready.GetSays(); says != nil {
		env := make(map[string]*machinepb.EnvValue, len(says.Env))
		for name, value := range says.Env {
			env[name] = &machinepb.EnvValue{EnvValue: &machinepb.EnvValue_Value{Value: value}}
		}
		oci.Inside = &machinepb.Inside{
			Run: &machinepb.Run{
				Command:    says.Command,
				Args:       says.Args,
				Workdir:    says.Workdir,
				User:       says.User,
				StopSignal: says.StopSignal,
			},
			Environment: &machinepb.Environment{Env: env},
		}
	}
	return &machinepb.Start{From: &machinepb.Start_Oci{Oci: oci}}, nil
}

// EFI makes a boot disk from a raw image URL and waits for it.
func (s *Images) EFI(ctx context.Context, url string, described *machinepb.Described) (*machinepb.Start, error) {
	disk, err := s.disk.FromURL(ctx, url, described)
	if err != nil {
		return nil, err
	}
	ready, err := s.disk.Ready(ctx, disk.Id)
	if err != nil {
		return nil, err
	}
	if ready.Failed != nil {
		return nil, fmt.Errorf("virtax: disk %s could not be made: %s", ready.Id, ready.GetFailed())
	}
	return &machinepb.Start{From: &machinepb.Start_Efi{Efi: &machinepb.FromEfi{
		Disk: ready.Id,
		Size: &machinepb.Size{Cpus: 1, Memory: GiB},
	}}}, nil
}

// Point answers a start that carries on from a capture point: it waits
// for the point, copies the point's boot disk, waits for the copy, and
// fills both halves of FromPoint — the cluster refuses a point start
// that leaves out start.point.disk, as it refuses an OCI start without
// size. Mirrors the Python SDK's image.point.
func (s *Images) Point(ctx context.Context, point string, described *machinepb.Described) (*machinepb.Start, error) {
	ready, err := s.point.Ready(ctx, point)
	if err != nil {
		return nil, err
	}
	if ready.Failed != nil {
		return nil, fmt.Errorf("virtax: point %s could not be kept: %s", ready.Id, ready.GetFailed())
	}
	boot := ""
	for _, disk := range ready.Disks {
		if disk.Name == "boot" {
			boot = disk.Disk
			break
		}
	}
	if boot == "" {
		return nil, fmt.Errorf("virtax: point %s has no boot disk", ready.Id)
	}
	copy, err := s.disk.Copy(ctx, boot, described)
	if err != nil {
		return nil, err
	}
	made, err := s.disk.Ready(ctx, copy.Id)
	if err != nil {
		return nil, err
	}
	if made.Failed != nil {
		return nil, fmt.Errorf("virtax: disk %s could not be made: %s", made.Id, made.GetFailed())
	}
	return &machinepb.Start{From: &machinepb.Start_Point{Point: &machinepb.FromPoint{
		Point: ready.Id, Disk: made.Id,
	}}}, nil
}

// Networks is the networks of the cluster.
type Networks struct{ raw networkpb.NetworkClient }

func (s *Networks) Create(ctx context.Context, described *machinepb.Described) (*machinepb.Network, error) {
	return s.raw.Create(ctx, &networkpb.CreateRequest{Described: described})
}

func (s *Networks) Get(ctx context.Context, network string) (*machinepb.Network, error) {
	return s.raw.Get(ctx, &networkpb.GetRequest{Network: network})
}

func (s *Networks) List(ctx context.Context, matching *machinepb.Matching) ([]*machinepb.Network, error) {
	ans, err := s.raw.List(ctx, &networkpb.ListRequest{Matching: matching})
	if err != nil {
		return nil, err
	}
	return ans.Networks, nil
}

func (s *Networks) Remove(ctx context.Context, network string) (*networkpb.RemoveAnswer, error) {
	return s.raw.Remove(ctx, &networkpb.RemoveRequest{Network: network})
}

// Points is the points (capture points) the cluster keeps of machines.
type Points struct{ raw pointpb.PointClient }

func (s *Points) Get(ctx context.Context, point string) (*machinepb.Point, error) {
	return s.raw.Get(ctx, &pointpb.GetRequest{Point: point})
}

func (s *Points) List(ctx context.Context, matching *machinepb.Matching) ([]*machinepb.Point, error) {
	ans, err := s.raw.List(ctx, &pointpb.ListRequest{Matching: matching})
	if err != nil {
		return nil, err
	}
	return ans.Points, nil
}

// Ready waits server-side until a point is ready (or has failed).
func (s *Points) Ready(ctx context.Context, point string) (*machinepb.Point, error) {
	return s.raw.Ready(ctx, &pointpb.ReadyRequest{Point: point})
}

func (s *Points) Remove(ctx context.Context, point string) (*pointpb.RemoveAnswer, error) {
	return s.raw.Remove(ctx, &pointpb.RemoveRequest{Point: point})
}

// Hosts is the hostnames routed into the cluster.
type Hosts struct{ raw hostpb.HostClient }

func (s *Hosts) Get(ctx context.Context, host string) (*clusterpb.Host, error) {
	return s.raw.Get(ctx, &hostpb.GetRequest{Host: host})
}

func (s *Hosts) List(ctx context.Context, matching *machinepb.Matching) ([]*clusterpb.Host, error) {
	ans, err := s.raw.List(ctx, &hostpb.ListRequest{Matching: matching})
	if err != nil {
		return nil, err
	}
	return ans.Hosts, nil
}

func (s *Hosts) Remove(ctx context.Context, host string) (*hostpb.RemoveAnswer, error) {
	return s.raw.Remove(ctx, &hostpb.RemoveRequest{Host: host})
}

// Zones is the DNS zones of the cluster.
type Zones struct{ raw zonepb.ZoneClient }

func (s *Zones) Create(ctx context.Context, domain string, described *machinepb.Described) (*clusterpb.Zone, error) {
	return s.raw.Create(ctx, &zonepb.CreateRequest{Domain: domain, Described: described})
}

func (s *Zones) Get(ctx context.Context, zone string) (*clusterpb.Zone, error) {
	return s.raw.Get(ctx, &zonepb.GetRequest{Zone: zone})
}

func (s *Zones) List(ctx context.Context, matching *machinepb.Matching) ([]*clusterpb.Zone, error) {
	ans, err := s.raw.List(ctx, &zonepb.ListRequest{Matching: matching})
	if err != nil {
		return nil, err
	}
	return ans.Zones, nil
}

func (s *Zones) Remove(ctx context.Context, zone string) (*zonepb.RemoveAnswer, error) {
	return s.raw.Remove(ctx, &zonepb.RemoveRequest{Zone: zone})
}

// Secrets is the secret stores of the cluster. Values go in; what comes
// back is only ever that a secret is there.
type Secrets struct{ raw secretpb.SecretClient }

func (s *Secrets) CreateStore(ctx context.Context, secrets map[string][]byte, described *machinepb.Described) (*machinepb.SecretStore, error) {
	return s.raw.CreateStore(ctx, &secretpb.CreateStoreRequest{Secrets: secrets, Described: described})
}

func (s *Secrets) GetStore(ctx context.Context, store string) (*machinepb.SecretStore, error) {
	return s.raw.GetStore(ctx, &secretpb.GetStoreRequest{Store: store})
}

func (s *Secrets) ListStores(ctx context.Context, matching *machinepb.Matching) ([]*machinepb.SecretStore, error) {
	ans, err := s.raw.ListStores(ctx, &secretpb.ListStoresRequest{Matching: matching})
	if err != nil {
		return nil, err
	}
	return ans.Stores, nil
}

func (s *Secrets) RemoveStore(ctx context.Context, store string) (*secretpb.RemoveStoreAnswer, error) {
	return s.raw.RemoveStore(ctx, &secretpb.RemoveStoreRequest{Store: store})
}
