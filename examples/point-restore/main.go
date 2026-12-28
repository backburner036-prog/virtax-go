// Point-restore: boot a machine, capture a point of it, remove the
// original, then start a fresh machine from the point and prove it runs.
// Needs VIRTAX_API and VIRTAX_API_KEY set the way vx reads them.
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
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Minute)
	defer cancel()
	client, err := virtax.NewClient("")
	if err != nil {
		log.Fatal(err)
	}
	defer client.Close()

	// A machine from an OCI image, waited for until it runs.
	image, err := client.Image.OCI(ctx, "docker.io/library/nginx:1.29", virtax.Described("point-restore", nil))
	if err != nil {
		log.Fatal(err)
	}
	original, err := client.Machine.Create(ctx, image, virtax.Described("point-restore", nil))
	if err != nil {
		log.Fatal(err)
	}
	if _, err := client.Machine.WaitPhase(ctx, original.Id, machinepb.Phase_PHASE_RUNNING, 2*time.Minute); err != nil {
		log.Fatal(err)
	}
	fmt.Printf("original %s running\n", original.Id)

	// Capture a point of it and wait until the point is ready.
	point, err := client.Machine.Capture(ctx, original.Id, virtax.Described("point-restore", nil))
	if err != nil {
		log.Fatal(err)
	}
	if point, err = client.Point.Ready(ctx, point.Id); err != nil {
		log.Fatal(err)
	}
	fmt.Printf("point %s ready\n", point.Id)

	// Remove the original machine; the point outlives it.
	if _, err := client.Machine.Stop(ctx, original.Id, true); err != nil {
		log.Fatal(err)
	}
	if _, err := client.Machine.WaitPhase(ctx, original.Id, machinepb.Phase_PHASE_STOPPED, time.Minute); err != nil {
		log.Fatal(err)
	}
	removed, err := client.Machine.Remove(ctx, original.Id)
	if err != nil {
		log.Fatal(err)
	}
	for _, disk := range removed.Left {
		if _, err := client.Disk.Remove(ctx, disk); err != nil {
			log.Fatal(err)
		}
	}
	fmt.Println("original removed")

	// Start a fresh machine from the point alone.
	// Image.Point copies the point's boot disk and fills the start;
	// a bare FromPoint without disk is refused by the cluster.
	start, err := client.Image.Point(ctx, point.Id, virtax.Described("point-restored", nil))
	if err != nil {
		log.Fatal(err)
	}
	restored, err := client.Machine.Create(ctx, start, virtax.Described("point-restored", nil))
	if err != nil {
		log.Fatal(err)
	}
	if _, err := client.Machine.WaitPhase(ctx, restored.Id, machinepb.Phase_PHASE_RUNNING, 2*time.Minute); err != nil {
		log.Fatal(err)
	}
	stdout, _, code, err := client.Inside.Run(ctx, restored.Id, "uname", "-a")
	if err != nil {
		log.Fatal(err)
	}
	fmt.Printf("restored %s: %sexited %d\n", restored.Id, stdout, code)

	// Clean up the restored machine and the point.
	if _, err := client.Machine.Stop(ctx, restored.Id, true); err != nil {
		log.Fatal(err)
	}
	if _, err := client.Machine.WaitPhase(ctx, restored.Id, machinepb.Phase_PHASE_STOPPED, time.Minute); err != nil {
		log.Fatal(err)
	}
	removed, err = client.Machine.Remove(ctx, restored.Id)
	if err != nil {
		log.Fatal(err)
	}
	for _, disk := range removed.Left {
		if _, err := client.Disk.Remove(ctx, disk); err != nil {
			log.Fatal(err)
		}
	}
	if _, err := client.Point.Remove(ctx, point.Id); err != nil {
		log.Fatal(err)
	}
	fmt.Println("cleaned up")
}
