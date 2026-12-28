// Exec-stream: run a command inside a machine over the streaming
// inside-exec API — stdin typed in, stdout/stderr read as they arrive.
// Needs VIRTAX_API and VIRTAX_API_KEY set the way vx reads them.
package main

import (
	"context"
	"fmt"
	"io"
	"log"
	"os"
	"time"

	virtax "github.com/backburner036-prog/virtax-go"
	"github.com/backburner036-prog/virtax-go/gen/machinepb"
)

func main() {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	defer cancel()
	client, err := virtax.NewClient("")
	if err != nil {
		log.Fatal(err)
	}
	defer client.Close()

	image, err := client.Image.OCI(ctx, "docker.io/library/nginx:1.29", virtax.Described("exec-stream", nil))
	if err != nil {
		log.Fatal(err)
	}
	placed, err := client.Machine.Create(ctx, image, virtax.Described("exec-stream", nil))
	if err != nil {
		log.Fatal(err)
	}
	if _, err := client.Machine.WaitPhase(ctx, placed.Id, machinepb.Phase_PHASE_RUNNING, 2*time.Minute); err != nil {
		log.Fatal(err)
	}

	// cat echoes whatever is typed into it; type two lines, then end stdin.
	cmd, err := client.Inside.Exec(ctx, placed.Id, "cat")
	if err != nil {
		log.Fatal(err)
	}
	defer cmd.Close()
	if err := cmd.Write([]byte("hello from virtax-go\nstreaming stdin works\n")); err != nil {
		log.Fatal(err)
	}
	if err := cmd.End(); err != nil {
		log.Fatal(err)
	}
	for {
		out, err := cmd.Recv()
		if err == io.EOF {
			break
		}
		if err != nil {
			log.Fatal(err)
		}
		if out.Exited != nil {
			if sig := out.Exited.GetSignal(); sig != "" {
				fmt.Printf("killed by signal %s\n", sig)
			} else {
				fmt.Printf("exited %d\n", out.Exited.GetCode())
			}
			continue
		}
		if out.Errors {
			os.Stderr.Write(out.Data)
		} else {
			os.Stdout.Write(out.Data)
		}
	}

	if _, err := client.Machine.Stop(ctx, placed.Id, true); err != nil {
		log.Fatal(err)
	}
	if _, err := client.Machine.WaitPhase(ctx, placed.Id, machinepb.Phase_PHASE_STOPPED, time.Minute); err != nil {
		log.Fatal(err)
	}
	removed, err := client.Machine.Remove(ctx, placed.Id)
	if err != nil {
		log.Fatal(err)
	}
	for _, disk := range removed.Left {
		if _, err := client.Disk.Remove(ctx, disk); err != nil {
			log.Fatal(err)
		}
	}
}
