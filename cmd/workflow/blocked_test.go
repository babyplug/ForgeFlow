package main

import (
	"errors"
	"strings"
	"testing"

	"github.com/babyplug/ForgeFlow/queue"
)

// Exercise the actual terminal renderer and the same Queue used for claims.
// Ignore tabwriter padding, but check every visible field of the join row.
func TestDiamondDashboard(t *testing.T) {
	const secret = "private-payload"
	for _, outcome := range []string{"success", "exhausted"} {
		t.Run(outcome, func(t *testing.T) {
			q, err := queue.Open("")
			if err != nil {
				t.Fatal(err)
			}
			step := func(id string, parents ...string) queue.Step {
				return queue.Step{Request: queue.Request{ID: id, Payload: secret, MaxAttempts: 2}, DependsOn: parents}
			}
			// Deliberately supply D's prerequisites in reverse order.
			if err := q.Submit("diamond", []queue.Step{step("A"), step("B", "A"), step("C", "A"), step("D", "C", "B")}); err != nil {
				t.Fatal(err)
			}
			check := func(want string) {
				t.Helper()
				var buf strings.Builder
				if err := render(&buf, "diamond", q.Dashboard()); err != nil {
					t.Fatal(err)
				}
				if strings.Contains(buf.String(), secret) {
					t.Fatal("exposed payload or handler error")
				}
				for _, line := range strings.Split(buf.String(), "\n") {
					fields := strings.Fields(line)
					if len(fields) > 0 && fields[0] == "D" {
						if got := strings.Join(fields, " "); got != want {
							t.Fatalf("want %q, got %q\n%s", want, got, buf.String())
						}
						return
					}
				}
				t.Fatal("missing D")
			}
			claim := func(id string) queue.Job {
				t.Helper()
				j, err := q.Claim()
				if err != nil || j.ID != id {
					t.Fatalf("wanted %s, got %s, err=%v", id, j.ID, err)
				}
				return j
			}
			finish := func(j queue.Job, cause error) {
				t.Helper()
				if err := q.Finish(j, cause, 0); err != nil {
					t.Fatal(err)
				}
			}
			blocked := func(want string) {
				t.Helper()
				check(want)
				if j, err := q.Claim(); err != queue.ErrEmpty {
					t.Fatalf("unexpected claim %q, err=%v", j.ID, err)
				}
			}
			finish(claim("A"), nil)
			b, c := claim("B"), claim("C")
			blocked("D blocked (waiting) 0 0 B, C")
			finish(b, nil)
			blocked("D blocked (waiting) 0 0 C")
			if outcome == "exhausted" {
				finish(c, errors.New(secret))
				check("D blocked (waiting) 0 0 C")
				retry := claim("C")
				if retry.Attempt != 2 {
					t.Fatal("missing retry")
				}
				blocked("D blocked (waiting) 0 0 C")
				finish(retry, errors.New(secret))
				blocked("D blocked (upstream failure) 0 0 C C")
				return
			}
			finish(c, nil)
			check("D ready 0 0")
			finish(claim("D"), nil)
			check("D completed 1 1")
		})
	}
}

func TestRenderTransitiveFailure(t *testing.T) {
	rows := []queue.Status{{ID: "E", Phase: "blocked", BlockedBy: []string{"D", "B"}, FailedAncestor: "A"}}
	var buf strings.Builder
	if err := render(&buf, "indirect", rows); err != nil {
		t.Fatal(err)
	}
	got := strings.Join(strings.Fields(buf.String()), " ")
	if !strings.HasSuffix(got, "E blocked (upstream failure) 0 0 B, D A") {
		t.Fatal(got)
	}
	if rows[0].BlockedBy[0] != "D" {
		t.Fatal("render changed caller order")
	}
}
