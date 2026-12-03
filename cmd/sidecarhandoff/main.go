package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"os"
	"os/signal"
	"path/filepath"
	"strconv"
	"syscall"
	"time"

	"sidecarhandoff/plan"
	"sidecarhandoff/records"
	shr "sidecarhandoff/runtime"
)

func main() {
	if err := run(os.Args[1:]); err != nil {
		fmt.Fprintln(os.Stderr, "sidecarhandoff:", err)
		os.Exit(1)
	}
}

func run(args []string) error {
	if len(args) == 0 {
		return usage()
	}
	switch args[0] {
	case "plan":
		return planCmd(args[1:])
	case "run":
		return runCmd(args[1:])
	case "handoff":
		return handoffCmd(args[1:])
	case "inspect", "replay":
		return inspectCmd(args[1:])
	case "workload":
		return workloadCmd(args[1:])
	case "help", "-h", "--help":
		return usage()
	default:
		return fmt.Errorf("unknown command %q", args[0])
	}
}
func usage() error {
	fmt.Fprintln(os.Stderr, "usage: sidecarhandoff <plan|run|handoff|inspect|replay|workload> [flags]")
	return nil
}

func loadSpec(path string) (plan.Spec, error) {
	f, err := os.Open(path)
	if err != nil {
		return plan.Spec{}, err
	}
	defer f.Close()
	return plan.Decode(f)
}
func planCmd(args []string) error {
	fs := flag.NewFlagSet("plan", flag.ContinueOnError)
	path := fs.String("spec", "", "pod spec JSON")
	if err := fs.Parse(args); err != nil {
		return err
	}
	if *path == "" {
		return errors.New("-spec is required")
	}
	s, err := loadSpec(*path)
	if err != nil {
		return err
	}
	waves, err := plan.Waves(s)
	if err != nil {
		return err
	}
	return writeJSON(struct {
		Digest string      `json:"digest"`
		Waves  []plan.Wave `json:"waves"`
	}{mustDigest(s), waves})
}

func runCmd(args []string) error {
	fs := flag.NewFlagSet("run", flag.ContinueOnError)
	path := fs.String("spec", "", "pod spec JSON")
	dir := fs.String("dir", "", "run directory")
	resume := fs.Bool("resume", false, "reopen an existing run directory and recover it")
	if err := fs.Parse(args); err != nil {
		return err
	}
	if *path == "" || *dir == "" {
		return errors.New("-spec and -dir are required")
	}
	s, err := loadSpec(*path)
	if err != nil {
		return err
	}
	var r *records.Run
	if *resume {
		if r, err = records.OpenRun(*dir); err != nil {
			return err
		}
	} else {
		if r, err = records.CreateRun(*dir, s, time.Now().UTC()); err != nil {
			return err
		}
	}
	defer r.Close()
	log, err := os.OpenFile(filepath.Join(*dir, "process.log"), os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o644)
	if err != nil {
		return err
	}
	defer log.Close()
	ctx, cancel := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer cancel()
	c, err := shr.NewCoordinator(r, shr.OSStarter{}, log, nil)
	if err != nil {
		return err
	}
	if *resume {
		// Reopen: orphan handles are marked lost, then any durable handoff plan
		// is resumed with its recorded keep/replace/add/remove partition.
		started, rErr := c.Recover(ctx)
		if rErr != nil {
			return rErr
		}
		fmt.Fprintf(os.Stderr, "recovered and started %v\n", started)
	} else {
		started, err := c.StartEligible(ctx)
		if err != nil {
			return err
		}
		if resumed, rErr := c.ResumePendingHandoff(ctx); rErr != nil {
			return rErr
		} else if resumed {
			fmt.Fprintln(os.Stderr, "resumed a pending generation handoff")
		}
		fmt.Fprintf(os.Stderr, "started %v\n", started)
	}
	tick := time.NewTicker(20 * time.Millisecond)
	defer tick.Stop()
	for {
		select {
		case <-ctx.Done():
			_, err = c.Shutdown(context.Background(), "signal")
			return err
		case <-tick.C:
			if applied, rev, hErr := c.ApplyHandoffRequest(ctx); hErr != nil {
				fmt.Fprintf(os.Stderr, "handoff request failed: %v\n", hErr)
			} else if applied && rev != nil {
				fmt.Fprintf(os.Stderr, "handed off to generation %d\n", rev.ToGeneration)
			}
			more, e := c.StartEligible(ctx)
			if e != nil {
				return e
			}
			if len(more) > 0 {
				fmt.Fprintf(os.Stderr, "started %v\n", more)
			}
			if r.State.Phase == "succeeded" || r.State.Phase == "failed" {
				return writeJSON(r.State)
			}
		}
	}
}

func handoffCmd(args []string) error {
	fs := flag.NewFlagSet("handoff", flag.ContinueOnError)
	specPath := fs.String("spec", "", "new pod spec JSON (higher generation)")
	dir := fs.String("dir", "", "run directory")
	if err := fs.Parse(args); err != nil {
		return err
	}
	if *specPath == "" || *dir == "" {
		return errors.New("-spec and -dir are required")
	}
	next, err := loadSpec(*specPath)
	if err != nil {
		return err
	}
	// The running coordinator owns the process handles; depositing the spec
	// lets it perform the handoff in process on its next tick.
	if err = records.DepositHandoffRequest(*dir, next); err != nil {
		return err
	}
	fmt.Fprintf(os.Stderr, "handoff request for generation %d deposited at %s\n", next.Generation, records.HandoffRequestPath(*dir))
	return nil
}

func inspectCmd(args []string) error {
	fs := flag.NewFlagSet("inspect", flag.ContinueOnError)
	dir := fs.String("dir", "", "run directory")
	if err := fs.Parse(args); err != nil {
		return err
	}
	if *dir == "" {
		return errors.New("-dir is required")
	}
	r, err := records.OpenRun(*dir)
	if err != nil {
		return err
	}
	defer r.Close()
	b, err := r.StatusJSON()
	if err != nil {
		return err
	}
	fmt.Println(string(b))
	return nil
}

func workloadCmd(args []string) error {
	fs := flag.NewFlagSet("workload", flag.ContinueOnError)
	pods := fs.Int("pods", 500, "number of pods")
	width := fs.Int("width", 12, "containers per pod")
	if err := fs.Parse(args); err != nil {
		return err
	}
	r, err := shr.RunPlanningWorkload(*pods, *width)
	if err != nil {
		return err
	}
	if !r.Equal {
		return errors.New("optimized planner differs from reference")
	}
	return writeJSON(r)
}
func writeJSON(v any) error {
	enc := json.NewEncoder(os.Stdout)
	enc.SetIndent("", "  ")
	return enc.Encode(v)
}
func mustDigest(s plan.Spec) string {
	v, err := s.Digest()
	if err != nil {
		panic(err)
	}
	return v
}

var _ = strconv.Itoa
