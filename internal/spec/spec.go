// Package spec defines what a tenant may submit, and rejects anything the
// control plane would otherwise have to reject later, after it had already
// spent queue space and a lease on it.
package spec

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"regexp"
	"strings"
)

type Kind string

const (
	Training  Kind = "training"
	Inference Kind = "inference"
)

// Priority orders work between classes. Within a class, tenants share by
// weight; across classes, a queued high job is always considered first.
type Priority string

const (
	High   Priority = "high"
	Normal Priority = "normal"
	Low    Priority = "low"
)

// Rank is lower for more urgent classes, so it sorts directly.
func (p Priority) Rank() int {
	switch p {
	case High:
		return 0
	case Normal:
		return 1
	case Low:
		return 2
	}
	return 3
}

const (
	MaxGPUs        = 8
	MaxReplicas    = 16
	MaxAttemptsCap = 10
	// PodAnnotationPrefix is the only annotation namespace a tenant may set on
	// its pods. Anything wider would let a tenant reach annotations that other
	// controllers act on.
	PodAnnotationPrefix = "workload.atlas.dev/"
)

type Spec struct {
	Kind           Kind              `json:"kind"`
	Name           string            `json:"name"`
	IdempotencyKey string            `json:"idempotency_key"`
	Priority       Priority          `json:"priority"`
	GPUs           int               `json:"gpus"`
	Image          string            `json:"image"`
	Command        []string          `json:"command,omitempty"`
	Args           []string          `json:"args,omitempty"`
	Replicas       int               `json:"replicas,omitempty"`
	Port           int               `json:"port,omitempty"`
	MaxAttempts    int               `json:"max_attempts,omitempty"`
	CPUMillis      int               `json:"cpu_millis,omitempty"`
	MemoryMiB      int               `json:"memory_mib,omitempty"`
	PodAnnotations map[string]string `json:"pod_annotations,omitempty"`
}

var (
	dnsLabel = regexp.MustCompile(`^[a-z0-9]([-a-z0-9]{0,38}[a-z0-9])?$`)
	keyChars = regexp.MustCompile(`^[A-Za-z0-9._:-]{1,128}$`)
)

var ErrInvalid = errors.New("invalid spec")

func invalid(format string, a ...any) error {
	return fmt.Errorf("%w: %s", ErrInvalid, fmt.Sprintf(format, a...))
}

// Normalize fills defaults in place. It runs before Validate and before the
// digest, so two submissions that differ only by an omitted default are the
// same submission.
func (s *Spec) Normalize() {
	if s.Priority == "" {
		s.Priority = Normal
	}
	if s.MaxAttempts == 0 {
		s.MaxAttempts = 3
	}
	if s.Kind == Inference && s.Replicas == 0 {
		s.Replicas = 1
	}
	if s.Kind == Inference && s.Port == 0 {
		s.Port = 8080
	}
	if s.CPUMillis == 0 {
		s.CPUMillis = 250
	}
	if s.MemoryMiB == 0 {
		s.MemoryMiB = 256
	}
}

func (s *Spec) Validate() error {
	switch s.Kind {
	case Training, Inference:
	default:
		return invalid("kind %q is neither training nor inference", s.Kind)
	}
	if !dnsLabel.MatchString(s.Name) {
		return invalid("name %q must be a lowercase DNS label of at most 40 characters", s.Name)
	}
	if !keyChars.MatchString(s.IdempotencyKey) {
		return invalid("idempotency_key must be 1 to 128 characters of [A-Za-z0-9._:-]")
	}
	if s.Priority.Rank() > 2 {
		return invalid("priority %q is not high, normal or low", s.Priority)
	}
	if s.GPUs < 0 || s.GPUs > MaxGPUs {
		return invalid("gpus %d outside 0..%d", s.GPUs, MaxGPUs)
	}
	if strings.TrimSpace(s.Image) == "" || strings.ContainsAny(s.Image, " \t\n") {
		return invalid("image is required and may not contain whitespace")
	}
	if s.MaxAttempts < 1 || s.MaxAttempts > MaxAttemptsCap {
		return invalid("max_attempts %d outside 1..%d", s.MaxAttempts, MaxAttemptsCap)
	}
	if s.CPUMillis < 10 || s.CPUMillis > 64000 || s.MemoryMiB < 16 || s.MemoryMiB > 262144 {
		return invalid("cpu_millis or memory_mib out of range")
	}
	switch s.Kind {
	case Training:
		if s.Replicas != 0 || s.Port != 0 {
			return invalid("replicas and port apply only to inference")
		}
	case Inference:
		if s.Replicas < 1 || s.Replicas > MaxReplicas {
			return invalid("replicas %d outside 1..%d", s.Replicas, MaxReplicas)
		}
		if s.Port < 1024 || s.Port > 65535 {
			return invalid("port %d outside 1024..65535", s.Port)
		}
	}
	for k, v := range s.PodAnnotations {
		if !strings.HasPrefix(k, PodAnnotationPrefix) || len(k) > 120 || len(v) > 256 {
			return invalid("pod annotation %q must start with %s and stay short", k, PodAnnotationPrefix)
		}
	}
	return nil
}

// TotalGPUs is what the spec holds against its tenant's quota while it runs.
func (s *Spec) TotalGPUs() int {
	if s.Kind == Inference {
		return s.GPUs * s.Replicas
	}
	return s.GPUs
}

// Digest identifies the normalized content, so that a retried submission with
// the same idempotency key can be told apart from a different job reusing it.
func (s *Spec) Digest() string {
	// encoding/json sorts map keys, so the encoding is canonical for this type.
	b, _ := json.Marshal(s)
	sum := sha256.Sum256(b)
	return hex.EncodeToString(sum[:])
}

// Shards splits tenants between controller replicas. Each shard has its own
// lease and fence, so one stalled replica holds up only its own tenants.
const Shards = 16

// ShardOf is stable for a tenant for the life of the deployment: changing
// Shards would move tenants between fences, which needs a drain first.
func ShardOf(tenant string) int {
	h := uint32(2166136261)
	for i := 0; i < len(tenant); i++ {
		h ^= uint32(tenant[i])
		h *= 16777619
	}
	return int(h % Shards)
}
