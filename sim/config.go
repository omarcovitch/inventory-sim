package sim

import (
	"fmt"
	"sort"
	"strconv"
	"strings"
	"time"
)

// Config is one run's settings.
type Config struct {
	Seed     uint64
	World    string // small or full
	Duration time.Duration
	Settle   time.Duration // faults stop for this long at the end
	Faults   Faults
	// Oracle prints each violation with examples. Off, the report shows
	// only what an operator would see: counts of records that disagree
	// with the cloud and the agents, and the budget.
	Oracle bool
}

// Faults are the probabilities and sizes of injected failures.
type Faults struct {
	StoreSlow        float64 // a call is slowed by 50ms to 3s
	StoreUnavailable float64 // a call is refused, nothing applied
	StoreTimeout     float64 // a call times out, applied or not
	StoreBulkPartial float64 // one bulk item fails

	QueueDup         float64 // a delivered message is delivered again
	QueueDelay       float64 // a sent message is held up to 30s
	QueueUnavailable float64

	CloudCustomerLoad float64 // multiplier on the customer's own API use
	CloudLag          time.Duration
	CloudUnavailable  float64

	AgentPostLost       float64 // Post times out, not delivered
	AgentPostAmbiguous  float64 // Post times out, delivered
	AgentReportLost     float64
	AgentReconnectHour  float64 // reconnects per agent per hour
	AgentDisconnectLost float64

	ClockSkew time.Duration // largest offset of a replica's clock from the store's
}

// FaultNames lists the fault switches, with what each does.
var FaultNames = map[string]string{
	"store.slow":      "some store calls take 50ms to 3s",
	"store.errors":    "some store calls fail: unavailable (nothing applied) or timeout (maybe applied); some bulk items fail",
	"queue.dup":       "some messages are delivered twice",
	"queue.delay":     "some messages are held up to 30s before they are visible",
	"queue.errors":    "some queue calls fail as unavailable",
	"cloud.throttle":  "the customers use much more of the API rate limit",
	"cloud.lag":       "listings lag the truth by up to 90s",
	"cloud.errors":    "some cloud calls fail as unavailable, and regions have outages of a few minutes",
	"agent.post":      "some posts to agents time out, delivered or not",
	"agent.reports":   "some agent reports are lost",
	"agent.reconnect": "agents reconnect often, and some disconnect events are lost",
	"clock.skew":      "service clocks are off from the store's by up to 5s",
}

// DefaultFaults is the happy path.
func DefaultFaults() Faults {
	return Faults{
		CloudCustomerLoad:  1,
		CloudLag:           3 * time.Second,
		AgentReconnectHour: 0.008,
		ClockSkew:          50 * time.Millisecond,
	}
}

// ParseFaults turns "store.slow,queue.dup" (or "all", or "none") into
// faults. A switch may carry a multiplier: "store.slow=3".
func ParseFaults(s string) (Faults, error) {
	f := DefaultFaults()
	if s == "" || s == "none" {
		return f, nil
	}
	var names []string
	for _, part := range strings.Split(s, ",") {
		part = strings.TrimSpace(part)
		if part == "all" {
			for n := range FaultNames {
				names = append(names, n)
			}
			continue
		}
		names = append(names, part)
	}
	sort.Strings(names)
	for _, part := range names {
		name, mult := part, 1.0
		if i := strings.IndexByte(part, '='); i >= 0 {
			v, err := strconv.ParseFloat(part[i+1:], 64)
			if err != nil {
				return f, fmt.Errorf("fault %q: bad multiplier", part)
			}
			name, mult = part[:i], v
		}
		switch name {
		case "store.slow":
			f.StoreSlow = 0.01 * mult
		case "store.errors":
			f.StoreUnavailable = 0.003 * mult
			f.StoreTimeout = 0.002 * mult
			f.StoreBulkPartial = 0.01 * mult
		case "queue.dup":
			f.QueueDup = 0.03 * mult
		case "queue.delay":
			f.QueueDelay = 0.05 * mult
		case "queue.errors":
			f.QueueUnavailable = 0.005 * mult
		case "cloud.throttle":
			f.CloudCustomerLoad = 2.2 * mult
		case "cloud.lag":
			f.CloudLag = time.Duration(float64(90*time.Second) * mult)
		case "cloud.errors":
			f.CloudUnavailable = 0.005 * mult
		case "agent.post":
			f.AgentPostLost = 0.02 * mult
			f.AgentPostAmbiguous = 0.03 * mult
		case "agent.reports":
			f.AgentReportLost = 0.02 * mult
		case "agent.reconnect":
			f.AgentReconnectHour = 0.1 * mult
			f.AgentDisconnectLost = 0.3
		case "clock.skew":
			f.ClockSkew = time.Duration(float64(5*time.Second) * mult)
		default:
			return f, fmt.Errorf("unknown fault %q", name)
		}
	}
	return f, nil
}
