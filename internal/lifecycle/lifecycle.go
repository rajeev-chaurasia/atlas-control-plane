// Package lifecycle is the only place that decides which state a job may move
// to. The store applies a transition only if the job is still in the state the
// decision was made from, so two controllers racing on one job cannot both
// win, and this table decides whether the move is legal at all.
package lifecycle

import (
	"fmt"
	"time"
)

type State string

const (
	Queued    State = "QUEUED"
	Admitted  State = "ADMITTED"
	Running   State = "RUNNING"
	Succeeded State = "SUCCEEDED"
	Failed    State = "FAILED"
	Cancelled State = "CANCELLED"
)

func (s State) Terminal() bool { return s == Succeeded || s == Failed || s == Cancelled }

// Holds reports whether a job in this state counts against its tenant's
// concurrency budget and GPU quota. Admitted counts: the capacity is promised
// from the moment of admission, not from when the pod happens to start.
func (s State) Holds() bool { return s == Admitted || s == Running }

type Event string

const (
	Admit Event = "admit"
	Start Event = "start"
	// Succeed is only reachable for training jobs; an inference service runs
	// until it is cancelled or fails.
	Succeed Event = "succeed"
	// AttemptFailed covers a failed pod, a node that took the pod with it, and
	// a workload object that vanished. The difference is in the reason, not
	// the transition.
	AttemptFailed Event = "attempt_failed"
	Cancel        Event = "cancel"
	// Reject ends a queued job that can never be admitted, such as one asking
	// for more GPUs than its tenant's entire quota.
	Reject Event = "reject"
)

type Decision struct {
	To State
	// NextAttempt is the attempt number the job carries after the move.
	NextAttempt int
	// Backoff is how long a requeued job must wait before admission may
	// consider it again. Zero for every move except a retry.
	Backoff time.Duration
}

// Policy bounds retries. The jitter is supplied by the caller so the decision
// itself stays deterministic and testable.
type Policy struct {
	BaseBackoff time.Duration
	MaxBackoff  time.Duration
}

var DefaultPolicy = Policy{BaseBackoff: 2 * time.Second, MaxBackoff: 2 * time.Minute}

type ErrIllegal struct {
	From  State
	Event Event
}

func (e ErrIllegal) Error() string { return fmt.Sprintf("%s is not legal from %s", e.Event, e.From) }

// Next decides the move for an event. attempt is 1 for the first try.
// jitter in [0, 1) spreads retries of jobs that failed together, so a node
// loss does not come back as a synchronized wave of resubmissions.
func (p Policy) Next(from State, ev Event, attempt, maxAttempts int, jitter float64) (Decision, error) {
	if from.Terminal() {
		return Decision{}, ErrIllegal{from, ev}
	}
	switch ev {
	case Cancel:
		return Decision{To: Cancelled, NextAttempt: attempt}, nil
	case Reject:
		if from == Queued {
			return Decision{To: Failed, NextAttempt: attempt}, nil
		}
	case Admit:
		if from == Queued {
			return Decision{To: Admitted, NextAttempt: attempt}, nil
		}
	case Start:
		if from == Admitted {
			return Decision{To: Running, NextAttempt: attempt}, nil
		}
	case Succeed:
		if from == Running || from == Admitted {
			// A short job can finish between two observations, so success is
			// accepted straight from Admitted rather than demanding a Running
			// observation that may never have been possible.
			return Decision{To: Succeeded, NextAttempt: attempt}, nil
		}
	case AttemptFailed:
		if from == Running || from == Admitted {
			if attempt >= maxAttempts {
				return Decision{To: Failed, NextAttempt: attempt}, nil
			}
			return Decision{To: Queued, NextAttempt: attempt + 1, Backoff: p.backoff(attempt, jitter)}, nil
		}
	}
	return Decision{}, ErrIllegal{from, ev}
}

// backoff doubles per failed attempt, capped, then scaled into [0.5, 1.0] of
// that value by the jitter.
func (p Policy) backoff(attempt int, jitter float64) time.Duration {
	d := p.BaseBackoff
	for i := 1; i < attempt && d < p.MaxBackoff; i++ {
		d *= 2
	}
	if d > p.MaxBackoff {
		d = p.MaxBackoff
	}
	if jitter < 0 {
		jitter = 0
	}
	if jitter >= 1 {
		jitter = 0.999
	}
	return time.Duration(float64(d) * (0.5 + jitter/2))
}
