package virtax

import (
	"context"
	"fmt"
	"net"
	"strconv"
	"strings"
	"sync"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/connectivity"
	"google.golang.org/grpc/status"

	clusterctlpb "github.com/backburner036-prog/virtax-go/gen/control/clusterpb"
)

// wireConn is the connection of one client, following the leader the
// way the Python SDK's wire does: a bare cluster name resolves to the
// control nodes' addresses, the leader is found once through Nodes
// (NodesAnswer.leader names a control, whose at is its address) and
// followed when its own address answers within a second — from behind
// a tunnel or proxy it may not, and calls then go on through the node
// that told of it. A connection that breaks without an API failure
// moves to another control node and finds the leader again. An
// https:// endpoint is one endpoint with nothing to follow.
//
// Calls refused because no control node leads (virtax.cluster.NoLeader)
// are retried with the Python SDK's patience: up to the leader wait,
// pausing 200ms and doubling to at most a second. That covers unary
// calls and the creation of a stream. A refusal that only surfaces
// later, on a stream's Send or Recv, is not retried — duplex exec in
// particular is never replayed, because what was already sent may
// have been carried out.
type wireConn struct {
	leaderWait time.Duration

	// single is one endpoint with nothing to follow; ownsSingle marks
	// whether this client created it or the caller supplied it.
	single      grpc.ClientConnInterface
	ownsSingle  bool

	host     string // cluster name or address to resolve
	port     int
	dialOpts []grpc.DialOption
	resolve  func(ctx context.Context, host string) ([]string, error)
	dial     func(target string) (*grpc.ClientConn, error)

	mu     sync.Mutex
	opened bool
	closed bool
	known  []string
	next   int
	leader string
	conns  map[string]*grpc.ClientConn
}

func resolveHost(ctx context.Context, host string) ([]string, error) {
	if isIP(host) {
		return []string{host}, nil
	}
	addrs, err := net.DefaultResolver.LookupIPAddr(ctx, host)
	if err != nil {
		return nil, err
	}
	out := make([]string, 0, len(addrs))
	for _, a := range addrs {
		out = append(out, a.IP.String())
	}
	return out, nil
}

func (w *wireConn) target(address string) string {
	return net.JoinHostPort(address, strconv.Itoa(w.port))
}

func (w *wireConn) connTo(address string) (grpc.ClientConnInterface, error) {
	target := w.target(address)
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.conns == nil {
		w.conns = map[string]*grpc.ClientConn{}
	}
	if conn, ok := w.conns[target]; ok {
		return conn, nil
	}
	dial := w.dial
	if dial == nil {
		dial = func(target string) (*grpc.ClientConn, error) {
			return grpc.NewClient(target, w.dialOpts...)
		}
	}
	conn, err := dial(target)
	if err != nil {
		return nil, err
	}
	w.conns[target] = conn
	return conn, nil
}

// pick is the connection a call goes through now: the leader's when
// followed, else the next known control node.
func (w *wireConn) pick() (grpc.ClientConnInterface, error) {
	if w.single != nil {
		return w.single, nil
	}
	w.mu.Lock()
	leader, known, next := w.leader, w.known, w.next
	w.mu.Unlock()
	if leader != "" {
		return w.connTo(leader)
	}
	if len(known) == 0 {
		return nil, fmt.Errorf("virtax: %s has no address", w.host)
	}
	return w.connTo(known[next%len(known)])
}

func (w *wireConn) open(ctx context.Context) error {
	if w.single != nil {
		return nil
	}
	w.mu.Lock()
	if w.closed {
		w.mu.Unlock()
		return fmt.Errorf("virtax: the client is closed")
	}
	if w.opened {
		w.mu.Unlock()
		return nil
	}
	w.mu.Unlock()

	resolve := w.resolve
	if resolve == nil {
		resolve = resolveHost
	}
	known, err := resolve(ctx, w.host)
	if err != nil || len(known) == 0 {
		return fmt.Errorf("virtax: %s has no address", w.host)
	}
	w.mu.Lock()
	w.known, w.opened = known, true
	w.mu.Unlock()
	w.findLeader(ctx)
	return nil
}

// findLeader asks a control node who leads and follows the leader's
// own address when it answers; any failure leaves calls going through
// the known nodes, as in the Python SDK.
func (w *wireConn) findLeader(ctx context.Context) {
	if w.single != nil {
		return
	}
	conn, err := w.pick()
	if err != nil {
		return
	}
	ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	var ans clusterctlpb.NodesAnswer
	err = w.retry(ctx, func() error {
		return conn.Invoke(ctx, "/virtax.control.cluster.Cluster/Nodes",
			&clusterctlpb.NodesRequest{}, &ans)
	})
	if err != nil || ans.Leader == nil {
		w.mu.Lock()
		w.leader = ""
		w.mu.Unlock()
		return
	}
	var at string
	for _, control := range ans.Controls {
		if control.Name == *ans.Leader {
			at = control.At
			break
		}
	}
	if at == "" {
		return
	}
	resolve := w.resolve
	if resolve == nil {
		resolve = resolveHost
	}
	found, err := resolve(ctx, at)
	if err != nil || len(found) == 0 {
		return
	}
	leader := found[0]
	w.mu.Lock()
	known := w.known
	w.mu.Unlock()
	for _, k := range known {
		if k == leader {
			w.mu.Lock()
			w.leader = leader
			w.mu.Unlock()
			return
		}
	}
	// Not one of the addresses the name resolved to: follow it only
	// when it answers within a second (it may be unreachable from
	// behind a tunnel or proxy).
	conn, err = w.connTo(leader)
	if err != nil {
		return
	}
	cc, ok := conn.(*grpc.ClientConn)
	if !ok {
		return
	}
	cc.Connect()
	probeCtx, cancel := context.WithTimeout(ctx, time.Second)
	defer cancel()
	for cc.GetState() != connectivity.Ready {
		if !cc.WaitForStateChange(probeCtx, cc.GetState()) {
			return
		}
	}
	w.mu.Lock()
	w.leader = leader
	w.mu.Unlock()
}

// moveOn leaves a leader that stopped answering, or steps to the next
// known control node.
func (w *wireConn) moveOn() {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.leader != "" {
		w.leader = ""
	} else {
		w.next++
	}
}

// connLost reports a failure that is not the API's own: Unavailable
// with no detail, the connection broke before it answered.
func connLost(err error) bool {
	st, ok := status.FromError(err)
	return ok && st.Code() == codes.Unavailable && len(st.Proto().GetDetails()) == 0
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
	if err := w.open(ctx); err != nil {
		return err
	}
	err := w.retry(ctx, func() error {
		conn, err := w.pick()
		if err != nil {
			return err
		}
		return conn.Invoke(ctx, method, args, reply, opts...)
	})
	if err != nil && w.single == nil && connLost(err) {
		w.moveOn()
		// Find the leader again, as a call made again would; bounded
		// so the failure still surfaces promptly.
		// Detached from the caller's cancellation so the leader is
		// still rediscovered for the next call; values carry over.
		findCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
		w.findLeader(findCtx)
		cancel()
	}
	return err
}

func (w *wireConn) NewStream(ctx context.Context, desc *grpc.StreamDesc, method string, opts ...grpc.CallOption) (grpc.ClientStream, error) {
	if err := w.open(ctx); err != nil {
		return nil, err
	}
	var stream grpc.ClientStream
	err := w.retry(ctx, func() error {
		conn, err := w.pick()
		if err != nil {
			return err
		}
		stream, err = conn.NewStream(ctx, desc, method, opts...)
		return err
	})
	if err != nil && w.single == nil && connLost(err) {
		w.moveOn()
	}
	return stream, err
}

func (w *wireConn) close() error {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.closed {
		return nil
	}
	w.closed = true
	var first error
	for _, conn := range w.conns {
		if err := conn.Close(); err != nil && first == nil {
			first = err
		}
	}
	w.conns = nil
	if w.ownsSingle && w.single != nil {
		if cc, ok := w.single.(*grpc.ClientConn); ok {
			if err := cc.Close(); err != nil && first == nil {
				first = err
			}
		}
		w.ownsSingle = false
	}
	return first
}

// hostPortOf splits a bare API address into the host to resolve and
// the control port, for leader following. ok is false for https://
// (one endpoint, nothing to follow).
func hostPortOf(api string) (host string, port int, ok bool) {
	if strings.HasPrefix(api, "https://") {
		return "", 0, false
	}
	if strings.HasPrefix(api, "[") {
		if h, p, err := net.SplitHostPort(api); err == nil && p != "" {
			n, err := strconv.Atoi(p)
			if err == nil {
				return h, n, true
			}
		}
		if strings.HasSuffix(api, "]") {
			return api[1 : len(api)-1], ControlPort, true
		}
		return "", 0, false
	}
	if isIP(api) {
		return api, ControlPort, true
	}
	if h, p, err := net.SplitHostPort(api); err == nil && p != "" {
		if n, err := strconv.Atoi(p); err == nil {
			return h, n, true
		}
	}
	return api, ControlPort, true
}
