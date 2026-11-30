package controller

import (
	"testing"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	aiv1alpha1 "github.com/roundtable-k8s/roundtable/api/v1alpha1"
)

func TestMinIntervalSkip(t *testing.T) {
	last := time.Date(2026, 11, 29, 12, 0, 0, 0, time.UTC)
	trg := func(n int32, fired bool) *aiv1alpha1.Trigger {
		tr := &aiv1alpha1.Trigger{}
		tr.Spec.Concurrency.MinIntervalSeconds = n
		if fired {
			at := metav1.NewTime(last)
			tr.Status.LastFiredAt = &at
		}
		return tr
	}
	cases := []struct {
		name   string
		trg    *aiv1alpha1.Trigger
		now    time.Time
		manual *triggerManualFiring
		skip   bool
	}{
		{"unset", trg(0, true), last.Add(time.Second), nil, false},
		{"never fired", trg(60, false), last, nil, false},
		{"inside", trg(60, true), last.Add(59 * time.Second), nil, true},
		{"at the boundary", trg(60, true), last.Add(60 * time.Second), nil, false},
		{"after", trg(60, true), last.Add(10 * time.Minute), nil, false},
		{"run-now exempt", trg(60, true), last.Add(time.Second), &triggerManualFiring{}, false},
	}
	for _, c := range cases {
		got := minIntervalSkip(c.trg, c.now, c.manual)
		if (got != "") != c.skip {
			t.Errorf("%s: minIntervalSkip = %q, want skip %v", c.name, got, c.skip)
		}
	}
	want := "concurrency minIntervalSeconds 60: last fired at 2026-11-29T12:00:00Z, next firing from 2026-11-29T12:01:00Z"
	if got := minIntervalSkip(trg(60, true), last.Add(time.Second), nil); got != want {
		t.Errorf("reason = %q, want %q", got, want)
	}
}
