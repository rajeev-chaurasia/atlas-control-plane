package lifecycle

import (
	"errors"
	"testing"
	"time"
)

var all = []State{Queued, Admitted, Running, Succeeded, Failed, Cancelled}
var events = []Event{Admit, Start, Succeed, AttemptFailed, Cancel, Reject}

func TestTransitionTable(t *testing.T) {
	legal := map[State]map[Event]State{
		Queued:   {Admit: Admitted, Cancel: Cancelled, Reject: Failed},
		Admitted: {Start: Running, Succeed: Succeeded, AttemptFailed: Queued, Cancel: Cancelled},
		Running:  {Succeed: Succeeded, AttemptFailed: Queued, Cancel: Cancelled},
	}
	for _, from := range all {
		for _, ev := range events {
			d, err := DefaultPolicy.Next(from, ev, 1, 3, 0)
			want, ok := legal[from][ev]
			if ok {
				if err != nil || d.To != want {
					t.Errorf("%s --%s--> got %v %v, want %s", from, ev, d.To, err, want)
				}
				continue
			}
			var illegal ErrIllegal
			if !errors.As(err, &illegal) {
				t.Errorf("%s --%s--> accepted as %s", from, ev, d.To)
			}
		}
	}
}

func TestRetriesStopAtMaxAttempts(t *testing.T) {
	d, _ := DefaultPolicy.Next(Running, AttemptFailed, 2, 3, 0)
	if d.To != Queued || d.NextAttempt != 3 || d.Backoff <= 0 {
		t.Fatalf("second failure: %+v", d)
	}
	d, _ = DefaultPolicy.Next(Running, AttemptFailed, 3, 3, 0)
	if d.To != Failed || d.NextAttempt != 3 {
		t.Fatalf("last failure: %+v", d)
	}
}

func TestBackoffDoublesCapsAndJitters(t *testing.T) {
	p := Policy{BaseBackoff: time.Second, MaxBackoff: 10 * time.Second}
	if got := p.backoff(1, 0.999); got < 990*time.Millisecond || got > time.Second {
		t.Errorf("first, full jitter: %v", got)
	}
	if got := p.backoff(3, 0); got != 2*time.Second {
		t.Errorf("third, no jitter: %v", got)
	}
	if got := p.backoff(30, 0.999); got > 10*time.Second {
		t.Errorf("not capped: %v", got)
	}
}

func TestHolds(t *testing.T) {
	for _, s := range all {
		if s.Holds() != (s == Admitted || s == Running) {
			t.Errorf("%s holds=%v", s, s.Holds())
		}
	}
}
