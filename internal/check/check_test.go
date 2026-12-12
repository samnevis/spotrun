package check

import (
	"encoding/json"
	"testing"

	"github.com/samnevis/spotrun/internal/coord"
)

func okVerify(p, r json.RawMessage) bool { return string(r) == `"good"` }

func att(token uint64, outcome string) coord.Attempt {
	return coord.Attempt{Token: token, Outcome: outcome}
}

func TestCheckPassesCleanRun(t *testing.T) {
	res := []coord.TaskResult{
		{ID: "a", State: coord.Done, Result: json.RawMessage(`"good"`), History: []coord.Attempt{att(1, coord.OutcomeCommitted)}},
		{ID: "b", State: coord.Done, Result: json.RawMessage(`"good"`), History: []coord.Attempt{
			att(2, coord.OutcomeExpired), att(5, coord.OutcomeCommitted)}},
	}
	if r := Check(res, okVerify); !r.OK() {
		t.Fatalf("expected pass: %s %v", r, r.Violations)
	}
}

func TestCheckCatchesEachViolation(t *testing.T) {
	cases := map[string]struct {
		res  coord.TaskResult
		want func(Report) bool
	}{
		"lost": {coord.TaskResult{ID: "x", State: coord.Pending}, func(r Report) bool { return r.Lost == 1 }},
		"dead": {coord.TaskResult{ID: "x", State: coord.Dead}, func(r Report) bool { return r.Dead == 1 }},
		"wrong": {coord.TaskResult{ID: "x", State: coord.Done, Result: json.RawMessage(`"bad"`),
			History: []coord.Attempt{att(1, coord.OutcomeCommitted)}}, func(r Report) bool { return r.Wrong == 1 }},
		"double": {coord.TaskResult{ID: "x", State: coord.Done, Result: json.RawMessage(`"good"`),
			History: []coord.Attempt{att(1, coord.OutcomeCommitted), att(2, coord.OutcomeCommitted)}},
			func(r Report) bool { return r.DoubleCommitted == 1 }},
		"stale winner": {coord.TaskResult{ID: "x", State: coord.Done, Result: json.RawMessage(`"good"`),
			History: []coord.Attempt{att(1, coord.OutcomeCommitted), att(2, coord.OutcomeExpired)}},
			func(r Report) bool { return r.StaleWinner == 1 }},
	}
	for name, tc := range cases {
		r := Check([]coord.TaskResult{tc.res}, okVerify)
		if r.OK() || !tc.want(r) {
			t.Errorf("%s: not caught: %s", name, r)
		}
	}
}
