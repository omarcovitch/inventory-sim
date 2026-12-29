// Command sim runs every service against the simulator and prints its
// report. Do not change this file: grading runs its own copy.
//
//	make build                               # build the simulator into bin/ first
//	go run ./cmd/sim                         # the happy path, full world, 2h
//	go run ./cmd/sim -world small -duration 30m
//	go run ./cmd/sim -faults all -seed 7     # every fault
//	go run ./cmd/sim -h                      # every flag and fault
//
// Service logs go to sim.log.
package main

import (
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"time"

	"inventory/infra/rt"
	"inventory/services/connections"
	"inventory/services/discovery"
	"inventory/services/dispatcher"
	"inventory/services/optimizer"
	"inventory/services/statuswriter"
)

// Services is the deployment: every service runs two replicas.
func Services() []rt.Service {
	return []rt.Service{
		{Name: "discovery", Replicas: 2, New: discovery.New},
		{Name: "dispatcher", Replicas: 2, New: dispatcher.New},
		{Name: "statuswriter", Replicas: 2, New: statuswriter.New},
		{Name: "connections", Replicas: 2, New: connections.New},
		{Name: "optimizer", Replicas: 2, New: optimizer.New},
	}
}

func main() {
	bin := os.Getenv("SIMSERVER")
	if bin == "" {
		bin = filepath.Join("bin", "simserver")
		if runtime.GOOS == "windows" {
			bin += ".exe"
		}
	}
	if _, err := os.Stat(bin); err != nil {
		fmt.Fprintf(os.Stderr, "simulator not found at %s: build it with 'make build' from the repository root (see the README)\n", bin)
		os.Exit(2)
	}
	dir, err := os.MkdirTemp("", "sim")
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(2)
	}
	defer os.RemoveAll(dir)
	socket := filepath.Join(dir, "sim.sock")

	logPath := "sim.log"
	var args []string
	for i := 1; i < len(os.Args); i++ {
		if os.Args[i] == "-log" && i+1 < len(os.Args) {
			logPath = os.Args[i+1]
			i++
			continue
		}
		args = append(args, os.Args[i])
	}
	srv := exec.Command(bin, append([]string{"-socket", socket}, args...)...)
	srv.Stdout, srv.Stderr = os.Stdout, os.Stderr
	if err := srv.Start(); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(2)
	}
	for _, a := range args {
		if a == "-h" || a == "-help" || a == "--help" {
			_ = srv.Wait()
			return
		}
	}
	var tr interface{ Close() error }
	var dialErr error
	for i := 0; i < 100; i++ {
		t, err := rt.Dial(socket)
		if err == nil {
			tr = t
			logs, err := os.Create(logPath)
			if err != nil {
				fmt.Fprintln(os.Stderr, err)
				os.Exit(2)
			}
			go func() {
				_ = rt.Main(t, logs, Services())
				logs.Close()
			}()
			break
		}
		dialErr = err
		time.Sleep(50 * time.Millisecond)
	}
	if tr == nil {
		fmt.Fprintln(os.Stderr, "could not reach the simulator:", dialErr)
		_ = srv.Process.Kill()
		os.Exit(2)
	}
	if err := srv.Wait(); err != nil {
		os.Exit(1)
	}
}
