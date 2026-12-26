package virtax

import (
	"context"
	"io"

	insidepb "github.com/backburner036-prog/virtax-go/gen/control/insidepb"
)

// Inside reaches into a running machine: commands, logs, tunnels.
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
type Command struct {
	stream insidepb.Inside_ExecClient
}

// Exec starts command inside machine. The command's stdin stays open
// until End; call End at once for a command that reads nothing, as the
// Python SDK's quickstart does.
func (s *Inside) Exec(ctx context.Context, machine string, command ...string) (*Command, error) {
	stream, err := s.raw.Exec(ctx)
	if err != nil {
		return nil, err
	}
	start := &insidepb.ExecRequest{Request: &insidepb.ExecRequest_Start{
		Start: &insidepb.ExecStart{Machine: machine, Exec: &insidepb.Exec{Command: command}},
	}}
	if err := stream.Send(start); err != nil {
		return nil, wrapError(err)
	}
	return &Command{stream: stream}, nil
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

// End closes the command's stdin: it reads nothing more.
func (c *Command) End() error {
	return wrapError(c.stream.Send(&insidepb.ExecRequest{Request: &insidepb.ExecRequest_Typed{
		Typed: &insidepb.Typed{Typed: &insidepb.Typed_End{End: true}},
	}}))
}

// Signal sends the command a signal.
func (c *Command) Signal(sig insidepb.Signal) error {
	return wrapError(c.stream.Send(&insidepb.ExecRequest{Request: &insidepb.ExecRequest_Typed{
		Typed: &insidepb.Typed{Typed: &insidepb.Typed_Signal{Signal: sig}},
	}}))
}

// Run is Exec for a command that reads nothing: it collects stdout,
// stderr and the exit code in one call.
func (s *Inside) Run(ctx context.Context, machine string, command ...string) (stdout, stderr []byte, exitCode int32, err error) {
	cmd, err := s.Exec(ctx, machine, command...)
	if err != nil {
		return nil, nil, 0, err
	}
	if err := cmd.End(); err != nil {
		return nil, nil, 0, err
	}
	for {
		out, err := cmd.Recv()
		if err == io.EOF {
			return stdout, stderr, exitCode, nil
		}
		if err != nil {
			return stdout, stderr, exitCode, err
		}
		switch {
		case out.Exited != nil:
			exitCode = out.Exited.GetCode()
		case out.Errors:
			stderr = append(stderr, out.Data...)
		default:
			stdout = append(stdout, out.Data...)
		}
	}
}

// Logs streams a machine's log lines.
func (s *Inside) Logs(ctx context.Context, machine string) (insidepb.Inside_LogsClient, error) {
	return s.raw.Logs(ctx, &insidepb.LogsRequest{Machine: machine})
}
