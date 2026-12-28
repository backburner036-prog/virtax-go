// Quickstart: the Python SDK's quickstart, in Go. Needs VIRTAX_API and
// VIRTAX_API_KEY set the way vx reads them.
package main

import (
	"context"
	"fmt"
	"log"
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

	// A boot disk from an image, made and waited for in one call.
	image, err := client.Image.OCI(ctx, "docker.io/library/nginx:1.29", virtax.Described("quick-start", nil))
	if err != nil {
		log.Fatal(err)
	}

	// A machine that boots from it, waited for until it runs.
	placed, err := client.Machine.Create(ctx, image, virtax.Described("quick-start", nil))
	if err != nil {
		log.Fatal(err)
	}
	if _, err := client.Machine.WaitPhase(ctx, placed.Id, machinepb.Phase_PHASE_RUNNING, 2*time.Minute); err != nil {
		log.Fatal(err)
	}

	// Run a command inside it, send it nothing, and print what it writes.
	stdout, stderr, code, err := client.Inside.Run(ctx, placed.Id, "uname", "-a")
	if err != nil {
		log.Fatal(err)
	}
	fmt.Print(string(stdout))
	fmt.Print(string(stderr))
	fmt.Printf("exited %d\n", code)

	// Stop it, wait for the stop, and remove it. Its boot disk stays;
	// remove that too.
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
