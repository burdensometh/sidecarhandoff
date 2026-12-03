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
	"sidecarhandoff/state"
	"sidecarhandoff/terminate"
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
	case "resume":
		return resumeCmd(args[1:])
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
	fmt.Fprintln(os.Stderr, "usage: sidecarhandoff <plan|run|resume|inspect|replay|workload> [flags]")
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
	r, err := records.CreateRun(*dir, s, time.Now().UTC())
	if err != nil {
		return err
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
	started, err := c.StartEligible(ctx)
	if err != nil {
		return err
	}
	fmt.Fprintf(os.Stderr, "started %v\n", started)
	tick := time.NewTicker(20 * time.Millisecond)
	defer tick.Stop()
	for {
		select {
		case <-ctx.Done():
			_, err = c.Shutdown(context.Background(), "signal")
			return err
		case <-tick.C:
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

func resumeCmd(args []string) error {
	fs := flag.NewFlagSet("resume", flag.ContinueOnError)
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
	log, err := os.OpenFile(filepath.Join(*dir, "process.log"), os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o644)
	if err != nil {
		return err
	}
	defer log.Close()
	c, err := shr.NewCoordinator(r, shr.OSStarter{}, log, nil)
	if err != nil {
		return err
	}
	ctx, cancel := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer cancel()
	results, resumeErr := c.Resume(ctx, "reopen-resume")
	out := struct {
		Results []terminate.Result `json:"results,omitempty"`
		State   *state.PodState    `json:"state"`
		Error   string             `json:"error,omitempty"`
	}{Results: results, State: r.State}
	if resumeErr != nil {
		out.Error = resumeErr.Error()
	}
	return writeJSON(out)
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
