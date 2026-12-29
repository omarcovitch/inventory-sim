// Command simserver is the simulator, the program cmd/sim starts. Build it
// with make build (see the README). It serves the services' process over a unix
// socket, runs the simulation, and prints the report.
package main

import (
	"encoding/json"
	"flag"
	"fmt"
	"net"
	"os"
	"runtime"
	"runtime/debug"
	"time"

	"inventory/sim"
)

func main() {
	fs := flag.NewFlagSet("simserver", flag.ExitOnError)
	cfgFn := sim.Flags(fs, false)
	socket := fs.String("socket", "", "unix socket to listen on")
	jsonPath := fs.String("json", "", "also write the report as JSON here")
	_ = fs.Parse(os.Args[1:])
	cfg, err := cfgFn()
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(2)
	}
	if *socket == "" {
		fmt.Fprintln(os.Stderr, "-socket is required")
		os.Exit(2)
	}
	runtime.GOMAXPROCS(2)
	debug.SetGCPercent(400)
	_ = os.Remove(*socket)
	l, err := net.Listen("unix", *socket)
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(2)
	}
	defer os.Remove(*socket)
	began := time.Now()
	e := sim.New(cfg)
	if err := e.Serve(l); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(2)
	}
	rep := e.Run()
	rep.Wall = time.Since(began)
	fmt.Print(rep.String())
	if *jsonPath != "" {
		b, _ := json.MarshalIndent(rep, "", "  ")
		_ = os.WriteFile(*jsonPath, b, 0o644)
	}
	time.Sleep(200 * time.Millisecond) // let the services see the end
	if rep.Fatal != "" {
		os.Exit(1)
	}
}
