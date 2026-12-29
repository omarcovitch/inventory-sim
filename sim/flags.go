package sim

import (
	"flag"
	"fmt"
	"sort"
	"strings"
	"time"
)

// Flags registers the run's flags on fs and returns a function that builds
// the Config once fs is parsed. withOracle adds -oracle.
func Flags(fs *flag.FlagSet, withOracle bool) func() (Config, error) {
	seed := fs.Uint64("seed", 1, "random seed: the same seed and code give the same run")
	world := fs.String("world", "full", "small (two small accounts) or full (adds a 30,000-volume account)")
	duration := fs.Duration("duration", 2*time.Hour, "simulated time with traffic and faults")
	settle := fs.Duration("settle", 25*time.Minute, "simulated time at the end with no faults, no customer changes and no new optimizer jobs, before the inventory is compared with the truth")
	var names []string
	for n, d := range FaultNames {
		names = append(names, fmt.Sprintf("  %-16s %s", n, d))
	}
	sort.Strings(names)
	faults := fs.String("faults", "none", "comma-separated faults to inject, or all, or none. Add =N to scale one (store.slow=3):\n"+strings.Join(names, "\n"))
	oracle := new(bool)
	if withOracle {
		oracle = fs.Bool("oracle", false, "list each rule violation (grading only)")
	}
	return func() (Config, error) {
		f, err := ParseFaults(*faults)
		if err != nil {
			return Config{}, err
		}
		if *world != "small" && *world != "full" {
			return Config{}, fmt.Errorf("unknown world %q", *world)
		}
		return Config{Seed: *seed, World: *world, Duration: *duration, Settle: *settle, Faults: f, Oracle: *oracle}, nil
	}
}
