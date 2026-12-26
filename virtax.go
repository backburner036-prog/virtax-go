// Package virtax is a Go client for the virtax control API: fast microVMs
// under one API. It mirrors the shape of the official Python SDK: one
// service per domain on Client, the endpoint and API key read from
// VIRTAX_API and VIRTAX_API_KEY when not given, calls refused because no
// control node leads retried while a leader is elected, and failures
// reported as *Error carrying the API's own detail name.
//
// The message types are the generated protobuf types under gen/, so every
// field of the API is reachable; the services here wrap the common calls,
// and Client.Raw exposes every generated gRPC client for the rest.
package virtax

import (
	"context"
	"errors"
	"fmt"
	"os"
	"strings"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/anypb"

	accesspb "github.com/backburner036-prog/virtax-go/gen/control/accesspb"
	certificatepb "github.com/backburner036-prog/virtax-go/gen/control/certificatepb"
	clusterctlpb "github.com/backburner036-prog/virtax-go/gen/control/clusterpb"
	diskpb "github.com/backburner036-prog/virtax-go/gen/control/diskpb"
	fspb "github.com/backburner036-prog/virtax-go/gen/control/fspb"
	gatewaypb "github.com/backburner036-prog/virtax-go/gen/control/gatewaypb"
	guestservicepb "github.com/backburner036-prog/virtax-go/gen/control/guest_servicepb"
	hostpb "github.com/backburner036-prog/virtax-go/gen/control/hostpb"
	hostservicepb "github.com/backburner036-prog/virtax-go/gen/control/host_servicepb"
	insidepb "github.com/backburner036-prog/virtax-go/gen/control/insidepb"
	issuerpb "github.com/backburner036-prog/virtax-go/gen/control/issuerpb"
	licensepb "github.com/backburner036-prog/virtax-go/gen/control/licensepb"
	machinectlpb "github.com/backburner036-prog/virtax-go/gen/control/machinepb"
	networkpb "github.com/backburner036-prog/virtax-go/gen/control/networkpb"
	pointpb "github.com/backburner036-prog/virtax-go/gen/control/pointpb"
	portpb "github.com/backburner036-prog/virtax-go/gen/control/portpb"
	rangepb "github.com/backburner036-prog/virtax-go/gen/control/rangepb"
	registrypb "github.com/backburner036-prog/virtax-go/gen/control/registrypb"
	secretpb "github.com/backburner036-prog/virtax-go/gen/control/secretpb"
	usagereportspb "github.com/backburner036-prog/virtax-go/gen/control/usage_reportspb"
	zonepb "github.com/backburner036-prog/virtax-go/gen/control/zonepb"
)

// Byte sizes, as in the Python SDK: 4*virtax.GiB is four gibibytes.
const (
	MiB = 1 << 20
	GiB = 1 << 30
)

// ControlPort is the port of the control API on every control node.
const ControlPort = 7400

// Error is a failure the API reported: the gRPC code for its class, the
// detail message's name for which failure it is (for example
// "virtax.machine.NoSuchDisk"), and the API's own words.
type Error struct {
	Code    codes.Code
	Detail  string
	Message string
	cause   error
}

func (e *Error) Error() string {
	if e.Detail != "" {
		return fmt.Sprintf("virtax: %s (%s): %s", e.Detail, e.Code, e.Message)
	}
	return fmt.Sprintf("virtax: %s: %s", e.Code, e.Message)
}

func (e *Error) Unwrap() error { return e.cause }

// IsNoLeader reports whether err is the API refusing a call because no
// control node leads right now. Such a call changed nothing; the client
// already retries it for the leader wait, so seeing this means the wait
// ran out.
func IsNoLeader(err error) bool {
	var ve *Error
	return errors.As(err, &ve) && ve.Code == codes.Unavailable && ve.Detail == "virtax.cluster.NoLeader"
}

func wrapError(err error) error {
	if err == nil {
		return nil
	}
	st, ok := status.FromError(err)
	if !ok {
		return err
	}
	ve := &Error{Code: st.Code(), Message: st.Message(), cause: err}
	for _, d := range st.Details() {
		if any, ok := d.(*anypb.Any); ok {
			ve.Detail = any.TypeUrl[strings.LastIndex(any.TypeUrl, "/")+1:]
			break
		}
	}
	return ve
}

// bearer carries the API key as the proof every call presents, the way the
// Python SDK does: an "authorization: Bearer <key>" metadata pair.
type bearer struct{ key string }

func (b bearer) GetRequestMetadata(context.Context, ...string) (map[string]string, error) {
	return map[string]string{"authorization": "Bearer " + b.key}, nil
}

// The control API inside a cluster is plaintext on ControlPort, so the
// proof must be allowed over it; an https endpoint still gets TLS.
func (b bearer) RequireTransportSecurity() bool { return false }

// wireConn retries calls the API refuses for want of a leader, with the
// same patience as the Python SDK: up to the leader wait, pausing 200ms
// and doubling to at most a second between tries.
type wireConn struct {
	inner      grpc.ClientConnInterface
	leaderWait time.Duration
}

func (w *wireConn) retry(ctx context.Context, call func() error) error {
	deadline := time.Now().Add(w.leaderWait)
	pause := 200 * time.Millisecond
	for {
		err := call()
		if err == nil || !IsNoLeader(wrapError(err)) {
			return wrapError(err)
		}
		if time.Until(deadline) < pause {
			return wrapError(err)
		}
		select {
		case <-ctx.Done():
			return wrapError(ctx.Err())
		case <-time.After(pause):
		}
		if pause < time.Second {
			pause *= 2
			if pause > time.Second {
				pause = time.Second
			}
		}
	}
}

func (w *wireConn) Invoke(ctx context.Context, method string, args, reply any, opts ...grpc.CallOption) error {
	return w.retry(ctx, func() error { return w.inner.Invoke(ctx, method, args, reply, opts...) })
}

func (w *wireConn) NewStream(ctx context.Context, desc *grpc.StreamDesc, method string, opts ...grpc.CallOption) (grpc.ClientStream, error) {
	var stream grpc.ClientStream
	err := w.retry(ctx, func() error {
		var err error
		stream, err = w.inner.NewStream(ctx, desc, method, opts...)
		return err
	})
	return stream, err
}

// Raw holds every generated gRPC client of the control API, for calls the
// wrapped services do not cover. They share the client's connection, auth
// and leader retry.
type Raw struct {
	Access           accesspb.AccessClient
	Certificate      certificatepb.CertificateClient
	Cluster          clusterctlpb.ClusterClient
	Disk             diskpb.DiskClient
	Fs               fspb.FsClient
	Gateway          gatewaypb.GatewayClient
	GuestService     guestservicepb.GuestServiceClient
	Host             hostpb.HostClient
	HostService      hostservicepb.HostServiceClient
	Inside           insidepb.InsideClient
	Issuer           issuerpb.IssuerClient
	License          licensepb.LicenseClient
	Machine          machinectlpb.MachineClient
	Network          networkpb.NetworkClient
	Point            pointpb.PointClient
	Port             portpb.PortClient
	Range            rangepb.RangeClient
	Registry         registrypb.RegistryCredentialClient
	Secret           secretpb.SecretClient
	UsageReports     usagereportspb.UsageReportsClient
	Zone             zonepb.ZoneClient
}

// Client is a client of one cluster's control API.
type Client struct {
	Cluster *Clusters
	Machine *Machines
	Disk    *Disks
	Image   *Images
	Network *Networks
	Point   *Points
	Host    *Hosts
	Zone    *Zones
	Secret  *Secrets
	Inside  *Inside
	Raw     Raw

	conn *grpc.ClientConn
}

// Option configures a Client.
type Option func(*config)

type config struct {
	apiKey     string
	leaderWait time.Duration
	dialOpts   []grpc.DialOption
	conn       grpc.ClientConnInterface // tests: a bufconn connection
}

// WithAPIKey sets the API key (or session token) every call carries,
// instead of VIRTAX_API_KEY.
func WithAPIKey(key string) Option { return func(c *config) { c.apiKey = key } }

// WithLeaderWait sets how long a call refused for want of a leader is
// retried before it fails. The default is ten seconds, as in the Python
// SDK; zero disables the retry.
func WithLeaderWait(d time.Duration) Option { return func(c *config) { c.leaderWait = d } }

// WithDialOptions adds gRPC dial options (TLS roots, interceptors, ...).
func WithDialOptions(opts ...grpc.DialOption) Option {
	return func(c *config) { c.dialOpts = append(c.dialOpts, opts...) }
}

func withConn(conn grpc.ClientConnInterface) Option {
	return func(c *config) { c.conn = conn }
}

// targetOf reads an API address the way the Python SDK does: an
// https://name is the API as the outside reaches it, over TLS on 443; a
// bare name or address is a control node, plaintext on ControlPort; a
// host:port is taken as given, plaintext.
func targetOf(api string) (target string, tls bool, err error) {
	if strings.HasPrefix(api, "https://") {
		host := strings.TrimSuffix(strings.TrimPrefix(api, "https://"), "/")
		if host == "" || strings.ContainsAny(host, "/:") {
			return "", false, fmt.Errorf("virtax: %q is not https:// and a name in DNS, written without a port or a path", api)
		}
		return host + ":443", true, nil
	}
	if strings.Contains(api, "://") {
		return "", false, fmt.Errorf("virtax: %q is not an API address (want a name, a host:port, or https://name)", api)
	}
	if strings.Contains(api, ":") {
		return api, false, nil
	}
	return fmt.Sprintf("%s:%d", api, ControlPort), false, nil
}

// NewClient connects to the control API at api, or at VIRTAX_API when api
// is empty. The API key comes from WithAPIKey or VIRTAX_API_KEY. Nothing
// is called until the first call.
func NewClient(api string, opts ...Option) (*Client, error) {
	cfg := config{leaderWait: 10 * time.Second}
	for _, o := range opts {
		o(&cfg)
	}
	if api == "" {
		api = os.Getenv("VIRTAX_API")
	}
	if api == "" && cfg.conn == nil {
		return nil, errors.New("virtax: no API was given, and VIRTAX_API is not set")
	}
	key := cfg.apiKey
	if key == "" {
		key = os.Getenv("VIRTAX_API_KEY")
	}

	var inner grpc.ClientConnInterface
	var conn *grpc.ClientConn
	if cfg.conn != nil {
		inner = cfg.conn
	} else {
		target, tls, err := targetOf(api)
		if err != nil {
			return nil, err
		}
		dialOpts := append([]grpc.DialOption{}, cfg.dialOpts...)
		if tls {
			dialOpts = append(dialOpts, grpc.WithTransportCredentials(credentials.NewTLS(nil)))
		} else {
			dialOpts = append(dialOpts, grpc.WithTransportCredentials(insecure.NewCredentials()))
		}
		if key != "" {
			dialOpts = append(dialOpts, grpc.WithPerRPCCredentials(bearer{key}))
		}
		conn, err = grpc.NewClient(target, dialOpts...)
		if err != nil {
			return nil, err
		}
		inner = conn
	}
	wire := &wireConn{inner: inner, leaderWait: cfg.leaderWait}

	c := &Client{conn: conn}
	c.Raw = Raw{
		Access:           accesspb.NewAccessClient(wire),
		Certificate:      certificatepb.NewCertificateClient(wire),
		Cluster:          clusterctlpb.NewClusterClient(wire),
		Disk:             diskpb.NewDiskClient(wire),
		Fs:               fspb.NewFsClient(wire),
		Gateway:          gatewaypb.NewGatewayClient(wire),
		GuestService:     guestservicepb.NewGuestServiceClient(wire),
		Host:             hostpb.NewHostClient(wire),
		HostService:      hostservicepb.NewHostServiceClient(wire),
		Inside:           insidepb.NewInsideClient(wire),
		Issuer:           issuerpb.NewIssuerClient(wire),
		License:          licensepb.NewLicenseClient(wire),
		Machine:          machinectlpb.NewMachineClient(wire),
		Network:          networkpb.NewNetworkClient(wire),
		Point:            pointpb.NewPointClient(wire),
		Port:             portpb.NewPortClient(wire),
		Range:            rangepb.NewRangeClient(wire),
		Registry:         registrypb.NewRegistryCredentialClient(wire),
		Secret:           secretpb.NewSecretClient(wire),
		UsageReports:     usagereportspb.NewUsageReportsClient(wire),
		Zone:             zonepb.NewZoneClient(wire),
	}
	c.Cluster = &Clusters{raw: c.Raw.Cluster}
	c.Machine = &Machines{raw: c.Raw.Machine}
	c.Disk = &Disks{raw: c.Raw.Disk}
	c.Network = &Networks{raw: c.Raw.Network}
	c.Point = &Points{raw: c.Raw.Point}
	c.Host = &Hosts{raw: c.Raw.Host}
	c.Zone = &Zones{raw: c.Raw.Zone}
	c.Secret = &Secrets{raw: c.Raw.Secret}
	c.Inside = &Inside{raw: c.Raw.Inside}
	c.Image = &Images{disk: c.Disk, point: c.Point}
	return c, nil
}

// Close releases the connection. A client built on a borrowed connection
// (tests) closes nothing.
func (c *Client) Close() error {
	if c.conn == nil {
		return nil
	}
	return c.conn.Close()
}
