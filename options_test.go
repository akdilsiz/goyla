package http_client

import (
	"testing"
	"time"
)

// TestDialBudget checks the exact duration passed to the direct dialer without
// measuring connection latency or depending on the system clock.
func TestDialBudget(t *testing.T) {
	const short, long = 25 * time.Millisecond, 2 * time.Second
	for _, tc := range []struct {
		name        string
		remaining   time.Duration
		dialTimeout time.Duration
		want        time.Duration
	}{
		{"shorter deadline", short, long, short},
		{"shorter dial timeout", long, short, short},
		{"equal limits", short, short, short},
		{"zero remaining", 0, short, short},
		{"negative remaining", -long, short, short},
		{"zero dial timeout", short, 0, short},
		{"negative dial timeout", short, -long, short},
		{"both unset", 0, 0, 0},
		{"preserve negative fallback", -short, -long, -short},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got := dialBudget(tc.remaining, tc.dialTimeout)
			if got != tc.want {
				t.Errorf("dialBudget(%v, %v) = %v, want %v", tc.remaining, tc.dialTimeout, got, tc.want)
			}
		})
	}
}
