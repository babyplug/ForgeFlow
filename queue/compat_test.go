package queue

import (
	"bytes"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

// Frozen output from the historical writers with a clock at Unix second
// 1000 UTC. Do not regenerate with today's Job type. Files live in TempDir.
// 6587d0c
const coreFixture = `[{"ID":"done","Payload":"ok","MaxAttempts":2,"State":"done","Attempt":1,"ReadyAt":"1970-01-01T00:16:40Z","LastError":""},{"ID":"dead","Payload":"bad","MaxAttempts":1,"State":"dead","Attempt":1,"ReadyAt":"1970-01-01T00:16:40Z","LastError":"permanent"},{"ID":"retry","Payload":"งาน","MaxAttempts":3,"State":"running","Attempt":1,"ReadyAt":"1970-01-01T00:16:40Z","LastError":""},{"ID":"last","Payload":"","MaxAttempts":1,"State":"running","Attempt":1,"ReadyAt":"1970-01-01T00:16:40Z","LastError":""},{"ID":"pending","Payload":"waiting","MaxAttempts":2,"State":"pending","Attempt":0,"ReadyAt":"1970-01-01T00:16:40Z","LastError":""}]
`

// 6425139
const leaseFixture = `[{"ID":"leased","Payload":"a","MaxAttempts":3,"State":"running","Attempt":2,"ReadyAt":"1970-01-01T00:16:40Z","LastError":"busy","Worker":"alpha","Token":2,"LeaseUntil":"1970-01-01T00:18:40Z"}]
`

// a6d9f43
const flowFixture = `{"Jobs":[{"ID":"build","Payload":"","MaxAttempts":2,"State":"done","Attempt":1,"ReadyAt":"1970-01-01T00:16:40Z","LastError":"","Worker":"","Token":1,"LeaseUntil":"0001-01-01T00:00:00Z"},{"ID":"check","Payload":"","MaxAttempts":2,"State":"running","Attempt":1,"ReadyAt":"1970-01-01T00:16:40Z","LastError":"","Worker":"worker","Token":1,"LeaseUntil":"1970-01-01T00:17:40Z"},{"ID":"ship","Payload":"","MaxAttempts":2,"State":"pending","Attempt":0,"ReadyAt":"1970-01-01T00:16:40Z","LastError":"","Worker":"","Token":0,"LeaseUntil":"0001-01-01T00:00:00Z"}],"Workflows":{"release":[{"ID":"build","DependsOn":null},{"ID":"check","DependsOn":["build"]},{"ID":"ship","DependsOn":["check"]}]}}
`

func fixturePath(t *testing.T, data string) string {
	t.Helper()
	p := filepath.Join(t.TempDir(), "snapshot.json")
	must(t, os.WriteFile(p, []byte(data), 0600))
	return p
}

func readFixture(t *testing.T, p string) []byte {
	t.Helper()
	b, err := os.ReadFile(p)
	must(t, err)
	return b
}

// A second Open must neither spend another attempt nor rewrite recovery time.
func recoverTwice(t *testing.T, p string) *Queue {
	t.Helper()
	first := open(t, p).Jobs()
	saved := readFixture(t, p)
	q := open(t, p)
	jobs := q.Jobs()
	if !bytes.Equal(saved, readFixture(t, p)) || len(first) != len(jobs) {
		t.Fatal("second open changed snapshot")
	}
	for i, j := range jobs {
		if j.Attempt != first[i].Attempt || j.State != first[i].State || !j.ReadyAt.Equal(first[i].ReadyAt) {
			t.Fatal(j)
		}
	}
	return q
}

func TestSnapshotCompatCore(t *testing.T) {
	p := fixturePath(t, coreFixture)
	q := recoverTwice(t, p)
	phases(t, q, "completed", "failed", "ready", "failed", "ready")
	for i, j := range q.Jobs() {
		if j.Token != 0 || j.Worker != "" || !j.LeaseUntil.IsZero() || j.Attempt != []int{1, 1, 1, 1, 0}[i] || j.LastError != []string{"", "permanent", "interrupted", "interrupted", ""}[i] {
			t.Fatal(j)
		}
	}
	// The original pending job predates the recovered attempt.
	pending := take(t, q)
	if pending.ID != "pending" || pending.Payload != "waiting" || pending.Attempt != 1 {
		t.Fatal(pending)
	}
	must(t, q.Finish(pending, nil, 0))
	retry := take(t, q)
	if retry.ID != "retry" || retry.Payload != "งาน" || retry.MaxAttempts != 3 || retry.Attempt != 2 || retry.Token != 2 {
		t.Fatal(retry)
	}
	assertFenced(t, q, Job{Request: retry.Request, Attempt: 1, State: Running})
	must(t, q.Finish(retry, nil, 0))
	if _, err := q.Claim(); err != ErrEmpty {
		t.Fatal(err)
	}
	// Upgrade the recovered array to an envelope without losing reserved IDs.
	must(t, q.Submit("release", []Step{task("a"), task("b", "a")}))
	q = open(t, p)
	phases(t, q, "completed", "failed", "completed", "failed", "completed", "ready", "blocked")
	must(t, q.Enqueue(Request{"done", "ok", 2}))
	if err := q.Enqueue(Request{"dead", "different", 1}); err != ErrConflict {
		t.Fatal(err)
	}
	if j := take(t, q); j.ID != "a" {
		t.Fatal(j)
	}
}

func TestSnapshotCompatLease(t *testing.T) {
	p := fixturePath(t, leaseFixture)
	q := recoverTwice(t, p)
	j := onlyJob(t, q)
	if j.State != Pending || j.Attempt != 2 || j.Token != 2 || j.Worker != "" || !j.LeaseUntil.IsZero() || j.LastError != "interrupted" {
		t.Fatal(j)
	}
	fresh, err := q.ClaimFor("alpha", time.Minute)
	must(t, err)
	if fresh.Token != 3 || fresh.Attempt != 3 || fresh.Request != (Request{"leased", "a", 3}) {
		t.Fatal(fresh)
	}
	assertFenced(t, q, Job{Request: j.Request, Worker: "alpha", Token: 2, Attempt: 2})
	must(t, q.Finish(fresh, nil, 0))
	if got := onlyJob(t, open(t, p)); got.State != Done || got.Token != 3 {
		t.Fatal(got)
	}
}

func TestSnapshotCompatWorkflow(t *testing.T) {
	p := fixturePath(t, flowFixture)
	q := recoverTwice(t, p)
	phases(t, q, "completed", "ready", "blocked")
	must(t, q.Submit("release", []Step{task("build"), task("check", "build"), task("ship", "check")}))
	j := take(t, q)
	if j.ID != "check" || j.Attempt != 2 || j.Token != 2 {
		t.Fatal(j)
	}
	if _, err := q.Claim(); err != ErrEmpty {
		t.Fatal(err)
	}
	must(t, q.Finish(j, nil, 0))
	q = open(t, p)
	phases(t, q, "completed", "completed", "ready")
	if ship := take(t, q); ship.ID != "ship" || ship.Attempt != 1 {
		t.Fatal(ship)
	}
}

func TestSnapshotCompatRejectWithoutRewrite(t *testing.T) {
	for _, tc := range []struct{ name, data string }{
		{"futureVersion", strings.Replace(flowFixture, "{", "{\"Version\":99,", 1)},
		{"unknownLeaseField", strings.Replace(leaseFixture, "{", "{\"Epoch\":7,", 1)},
		{"unknownDependencyRule", strings.Replace(flowFixture, "\"DependsOn\"", "\"AnyOf\":[],\"DependsOn\"", 1)},
		{"invalidUTF8", strings.Replace(coreFixture, "งาน", "\xff", 1)},
		{"trailingDocument", leaseFixture + "[]"},
		{"truncated", flowFixture[:len(flowFixture)-5]},
	} {
		t.Run(tc.name, func(t *testing.T) {
			p := fixturePath(t, tc.data)
			if _, err := Open(p); err == nil {
				t.Error("accepted incompatible snapshot")
			}
			if !bytes.Equal(readFixture(t, p), []byte(tc.data)) {
				t.Error("rewrote input")
			}
		})
	}
}
