package connections

import (
	"testing"
	"time"

	"inventory/model"
)

func TestApplies(t *testing.T) {
	at := time.Unix(1000, 0)
	open := model.Connection{ConnectionID: "b", ConnectedAt: at}
	shut := model.Connection{ConnectionID: "b", ConnectedAt: at, Closed: true}
	for _, c := range []struct {
		name string
		old  model.Connection
		kind string
		id   string
		at   time.Time
		want bool
	}{
		{"its own disconnect", open, "disconnect", "b", at.Add(time.Second), true},
		{"connect after its disconnect", shut, "connect", "b", at, false},
		{"older connection's disconnect", open, "disconnect", "a", at.Add(-time.Second), false},
		{"newer connect", shut, "connect", "c", at.Add(time.Second), true},
	} {
		ev := model.ConnectionEvent{Kind: c.kind, ConnectionID: c.id, At: c.at}
		if got := applies(c.old, ev); got != c.want {
			t.Errorf("%s: got %v, want %v", c.name, got, c.want)
		}
	}
}
