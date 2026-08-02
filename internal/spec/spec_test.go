package spec

import (
	"errors"
	"testing"
)

func valid() Spec {
	return Spec{Kind: Training, Name: "mnist", IdempotencyKey: "k1", GPUs: 1, Image: "img:1"}
}

func TestNormalizeThenValidate(t *testing.T) {
	s := valid()
	s.Normalize()
	if err := s.Validate(); err != nil {
		t.Fatal(err)
	}
	if s.Priority != Normal || s.MaxAttempts != 3 {
		t.Fatalf("defaults not applied: %+v", s)
	}
}

func TestRejects(t *testing.T) {
	cases := map[string]func(*Spec){
		"kind":          func(s *Spec) { s.Kind = "batch" },
		"name upper":    func(s *Spec) { s.Name = "MNIST" },
		"name long":     func(s *Spec) { s.Name = "a123456789012345678901234567890123456789x" },
		"key empty":     func(s *Spec) { s.IdempotencyKey = "" },
		"key spaces":    func(s *Spec) { s.IdempotencyKey = "a b" },
		"gpus negative": func(s *Spec) { s.GPUs = -1 },
		"gpus too many": func(s *Spec) { s.GPUs = 9 },
		"image space":   func(s *Spec) { s.Image = "img 1" },
		"priority":      func(s *Spec) { s.Priority = "urgent" },
		"attempts":      func(s *Spec) { s.MaxAttempts = 11 },
		"training port": func(s *Spec) { s.Port = 8080 },
		"foreign annot": func(s *Spec) {
			s.PodAnnotations = map[string]string{"cluster-autoscaler.kubernetes.io/safe-to-evict": "false"}
		},
		"inference ports": func(s *Spec) { s.Kind = Inference; s.Port = 80 },
	}
	for name, mutate := range cases {
		t.Run(name, func(t *testing.T) {
			s := valid()
			mutate(&s)
			s.Normalize()
			if err := s.Validate(); !errors.Is(err, ErrInvalid) {
				t.Fatalf("accepted: %+v", s)
			}
		})
	}
}

func TestDigestIgnoresOmittedDefaults(t *testing.T) {
	a, b := valid(), valid()
	b.Priority, b.MaxAttempts = Normal, 3
	a.Normalize()
	b.Normalize()
	if a.Digest() != b.Digest() {
		t.Fatal("explicit defaults changed the digest")
	}
	b.GPUs = 2
	if a.Digest() == b.Digest() {
		t.Fatal("a real change kept the digest")
	}
}

func TestInferenceHoldsGPUsPerReplica(t *testing.T) {
	s := Spec{Kind: Inference, GPUs: 2, Replicas: 3}
	if s.TotalGPUs() != 6 {
		t.Fatal(s.TotalGPUs())
	}
}
