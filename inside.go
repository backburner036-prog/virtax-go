package virtax

import (
	"context"
	"fmt"
	"io"
	"sync"

	insidepb "github.com/backburner036-prog/virtax-go/gen/control/insidepb"
)

// Inside reaches into a running machine: commands and logs. Join,
// Tunnel and Call are not wrapped; they are reachable on client.Raw.Inside.
type Inside struct{ raw insidepb.InsideClient }

// Output is one thing a command wrote: bytes on stdout (Errors false) or
// stderr (Errors true), or its exit.
type Output struct {
	Data   []byte
	Errors bool
	Exited *insidepb.Exited
}

// Command is a command running inside a machine. Read what it writes with
// Recv until io.EOF; type into it with Write; End closes its stdin.
// Close abandons the command and releases the stream; call it (defer is
// fine) whenever Recv will not be read to io.EOF.
type Command struct {
	stream insidepb.Inside_ExecClient
	cancel context.CancelFunc

	closeSendOnce sync.Once
	closeSendErr  error
}

// Exec starts command inside machine. The command's stdin stays open
// until End; call End at once for a command that reads nothing, as the
// Python SDK's quickstart does. The returned Command owns a child of ctx:
// Close cancels it, so abandoning a command never leaks the stream.
func (s *Inside) Exec(ctx context.Context, machine string, command ...string) (*Command, error) {
	ctx, cancel := context.WithCancel(ctx)
	stream, err := s.raw.Exec(ctx)
	if err != nil {
		cancel()
		return nil, wrapError(err)
	}
	cmd := &Command{stream: stream, cancel: cancel}
	start := &insidepb.ExecRequest{Request: &insidepb.ExecRequest_Start{
		Start: &insidepb.ExecStart{Machine: machine, Exec: &insidepb.Exec{Command: command}},
	}}
	if err := stream.Send(start); err != nil {
		cmd.Close() // do not leak a half-open stream
		return nil, wrapError(err)
	}
	return cmd, nil
}

// Recv reads the next output. io.EOF means the command is over and
// everything it wrote has been read; the exit arrives before it as an
// Output with Exited set.
func (c *Command) Recv() (Output, error) {
	for {
		written, err := c.stream.Recv()
		if err != nil {
			if err == io.EOF {
				return Output{}, io.EOF
			}
			return Output{}, wrapError(err)
		}
		switch w := written.Written.(type) {
		case *insidepb.Written_Output:
			return Output{Data: w.Output}, nil
		case *insidepb.Written_Errors:
			return Output{Data: w.Errors, Errors: true}, nil
		case *insidepb.Written_Exited:
			return Output{Exited: w.Exited}, nil
		default:
			// Taken/Joined/Missed belong to kept commands; a plain exec
			// reads past them.
			continue
		}
	}
}

// Write types bytes into the command's stdin.
func (c *Command) Write(p []byte) error {
	return wrapError(c.stream.Send(&insidepb.ExecRequest{Request: &insidepb.ExecRequest_Typed{
		Typed: &insidepb.Typed{Typed: &insidepb.Typed_Bytes{Bytes: p}},
	}}))
}

// End closes the command's stdin: it reads nothing more. It sends the
// end marker and half-closes the stream, so a server waiting for the
// half-close is not left hanging. Output can still be read with Recv.
func (c *Command) End() error {
	if err := c.stream.Send(&insidepb.ExecRequest{Request: &insidepb.ExecRequest_Typed{
		Typed: &insidepb.Typed{Typed: &insidepb.Typed_End{End: true}},
	}}); err != nil {
		return wrapError(err)
	}
	return wrapError(c.closeSend())
}

// Signal sends the command a signal.
func (c *Command) Signal(sig insidepb.Signal) error {
	return wrapError(c.stream.Send(&insidepb.ExecRequest{Request: &insidepb.ExecRequest_Typed{
		Typed: &insidepb.Typed{Typed: &insidepb.Typed_Signal{Signal: sig}},
	}}))
}

// Close releases the stream: it half-closes the send side (once, shared
// with End) and cancels the command's context, unblocking any Recv.
// It is safe to call more than once and after io.EOF.
func (c *Command) Close() error {
	err := c.closeSend()
	if c.cancel != nil {
		c.cancel()
	}
	return wrapError(err)
}

func (c *Command) closeSend() error {
	c.closeSendOnce.Do(func() { c.closeSendErr = c.stream.CloseSend() })
	return c.closeSendErr
}

// Run is Exec for a command that reads nothing: it collects stdout,
// stderr and the exit code in one call, and always closes the stream.
//
// A command killed by a signal has no exit code: Run then returns
// exitCode -1 and a non-nil error naming the signal — never a false 0.
// A stream that ends without reporting an exit likewise returns -1 and
// an error. On any other failure the output collected so far is
// returned with exitCode -1 unless an exit was already reported.
func (s *Inside) Run(ctx context.Context, machine string, command ...string) (stdout, stderr []byte, exitCode int32, err error) {
	exitCode = -1
	cmd, err := s.Exec(ctx, machine, command...)
	if err != nil {
		return nil, nil, exitCode, err
	}
	defer cmd.Close()
	if err := cmd.End(); err != nil {
		return nil, nil, exitCode, err
	}
	exited := false
	signal := ""
	for {
		out, err := cmd.Recv()
		if err == io.EOF {
			if signal != "" {
				return stdout, stderr, -1, fmt.Errorf("virtax: command killed by signal %s", signal)
			}
			if !exited {
				return stdout, stderr, -1, fmt.Errorf("virtax: command stream ended without an exit")
			}
			return stdout, stderr, exitCode, nil
		}
		if err != nil {
			return stdout, stderr, exitCode, err
		}
		switch {
		case out.Exited != nil:
			exited = true
			if sig := out.Exited.GetSignal(); sig != "" {
				signal = sig
				exitCode = -1
			} else {
				exitCode = out.Exited.GetCode()
			}
		case out.Errors:
			stderr = append(stderr, out.Data...)
		default:
			stdout = append(stdout, out.Data...)
		}
	}
}

// Logs streams a machine's log lines. Errors from the stream — at
// creation and on Recv — are mapped to *Error like every wrapped call;
// io.EOF still means the log is over. (client.Raw.Inside.Logs is the
// unmapped generated client.)
func (s *Inside) Logs(ctx context.Context, machine string) (insidepb.Inside_LogsClient, error) {
	stream, err := s.raw.Logs(ctx, &insidepb.LogsRequest{Machine: machine})
	if err != nil {
		return nil, wrapError(err)
	}
	return logsStream{stream}, nil
}

// logsStream maps a logs stream's Recv errors to *Error.
type logsStream struct{ insidepb.Inside_LogsClient }

func (s logsStream) Recv() (*insidepb.Line, error) {
	line, err := s.Inside_LogsClient.Recv()
	if err == nil || err == io.EOF {
		return line, err
	}
	return line, wrapError(err)
}
