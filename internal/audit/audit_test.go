package audit

import (
	"strings"
	"testing"
)

func TestReplayFlagsOverlappingWorkloadsOnly(t *testing.T) {
	rec := strings.Join([]string{
		// Attempt 1 fails and is gone before attempt 2 starts: fine.
		`{"type":"add","kind":"Pod","uid":"a1","name":"j1-a1","job":"j1","attempt":1,"fence":3}`,
		`{"type":"update","kind":"Pod","uid":"a1","name":"j1-a1","job":"j1","attempt":1,"fence":3,"finished":true}`,
		`{"type":"add","kind":"Pod","uid":"a2","name":"j1-a2","job":"j1","attempt":2,"fence":4}`,
		`{"type":"delete","kind":"Pod","uid":"a1","name":"j1-a1","job":"j1","attempt":1,"fence":3,"finished":true}`,
		// A Deployment and its Service are one workload.
		`{"type":"add","kind":"Deployment","uid":"d1","name":"j2-a1","job":"j2","attempt":1,"fence":4}`,
		`{"type":"add","kind":"Service","uid":"s1","name":"j2-a1","job":"j2","attempt":1,"fence":4}`,
		// Two unfinished pods for one job at once, the second deleted later:
		// a final listing would never have seen it.
		`{"type":"add","kind":"Pod","uid":"b1","name":"j3-a1","job":"j3","attempt":1,"fence":5}`,
		`{"type":"add","kind":"Pod","uid":"b2","name":"j3-a1-again","job":"j3","attempt":1,"fence":5}`,
		`{"type":"delete","kind":"Pod","uid":"b2","name":"j3-a1-again","job":"j3","attempt":1,"fence":5}`,
		`{"type":"gap","kind":"Pod","detail":"too old resource version"}`,
	}, "\n")
	r := &Report{Counts: map[Kind]int{}}
	latest, dup := map[string]Event{}, map[string]bool{}
	if err := replay(strings.NewReader(rec), r, latest, dup); err != nil {
		t.Fatal(err)
	}
	if r.Counts[DuplicateLive] != 1 || !dup["j3"] {
		t.Fatalf("duplicates %d %v, findings %v", r.Counts[DuplicateLive], dup, r.Findings)
	}
	if r.RecordedEvents != 10 || r.RecordingGaps != 1 || len(latest) != 6 {
		t.Fatalf("events %d gaps %d objects %d", r.RecordedEvents, r.RecordingGaps, len(latest))
	}
	if !latest["a1"].Finished || latest["a2"].Fence != 4 {
		t.Fatalf("latest versions wrong: %+v", latest)
	}
}

func TestReplayFlagsWritesUnderASupersededFence(t *testing.T) {
	rec := strings.Join([]string{
		`{"type":"add","kind":"Fence","uid":"cm3","name":"atlas-fence-3","shard":"3","fence":7,"rv":100}`,
		// Written under the fence in force, then a status update by the
		// kubelet after a takeover: the controller did not write that.
		`{"type":"add","kind":"Pod","uid":"p1","name":"j1-a1","job":"j1","shard":"3","attempt":1,"fence":7,"rv":110}`,
		`{"type":"update","kind":"Fence","uid":"cm3","name":"atlas-fence-3","shard":"3","fence":8,"rv":120}`,
		`{"type":"update","kind":"Pod","uid":"p1","name":"j1-a1","job":"j1","shard":"3","attempt":1,"fence":7,"rv":130}`,
		// The new holder adopts it: a write at the current fence.
		`{"type":"update","kind":"Pod","uid":"p1","name":"j1-a1","job":"j1","shard":"3","attempt":1,"fence":8,"rv":140}`,
		// A paused holder wakes and creates under the old fence.
		`{"type":"add","kind":"Pod","uid":"p2","name":"j2-a1","job":"j2","shard":"3","attempt":1,"fence":7,"rv":150}`,
		// And lowers the fence on an object it no longer owns.
		`{"type":"update","kind":"Pod","uid":"p1","name":"j1-a1","job":"j1","shard":"3","attempt":1,"fence":7,"rv":160}`,
		// Another shard's fence says nothing about this one.
		`{"type":"update","kind":"Fence","uid":"cm4","name":"atlas-fence-4","shard":"4","fence":50,"rv":105}`,
		`{"type":"add","kind":"Pod","uid":"p3","name":"j3-a1","job":"j3","shard":"3","attempt":1,"fence":8,"rv":170}`,
	}, "\n")
	r := &Report{Counts: map[Kind]int{}}
	latest := map[string]Event{}
	if err := replay(strings.NewReader(rec), r, latest, map[string]bool{}); err != nil {
		t.Fatal(err)
	}
	if r.Counts[SupersededWrite] != 2 {
		t.Fatalf("superseded writes %d, want 2: %v", r.Counts[SupersededWrite], r.Findings)
	}
	if len(latest) != 3 {
		t.Fatalf("fence ConfigMaps counted as objects: %d", len(latest))
	}
}
