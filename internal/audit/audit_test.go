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
