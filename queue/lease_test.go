package queue

import (
	"encoding/json"
	"os"
	"path/filepath"
	"testing"
	"time"
)

const ttl = 10 * time.Second

func leased(t *testing.T, path string, budget int) (*Queue, *time.Time, Job) {
	t.Helper()
	q := open(t, path)
	now := time.Unix(1000, 0).UTC()
	q.now = func() time.Time { return now }
	must(t, q.Enqueue(Request{"job", "", budget}))
	c, e := q.ClaimFor("a", ttl)
	must(t, e)
	return q, &now, c
}

func assertFenced(t *testing.T, q *Queue, c Job) {
	t.Helper()
	if _, e := q.Heartbeat(c, ttl); e != ErrStale {
		t.Fatal("heartbeat", e)
	}
	if e := q.Finish(c, nil, 0); e != ErrStale {
		t.Fatal("finish", e)
	}
}

func TestHeartbeatBoundary(t *testing.T) {
	q, now, c := leased(t, "", 2)
	bad := c
	bad.Worker = "b"
	assertFenced(t, q, bad)
	bad = c
	bad.Token++
	assertFenced(t, q, bad)
	*now = now.Add(ttl / 2)
	end, e := q.Heartbeat(c, ttl)
	must(t, e)
	if !end.Equal(now.Add(ttl)) {
		t.Fatal(end)
	}
	short, e := q.Heartbeat(c, time.Second)
	must(t, e)
	if !short.Equal(end) {
		t.Fatal(short)
	}
	*now = c.LeaseUntil
	if _, e = q.Claim(); e != ErrEmpty {
		t.Fatal(e)
	}
	*now = end
	c.LeaseUntil = end.Add(ttl)
	assertFenced(t, q, c)
	next, e := q.ClaimFor("a", ttl)
	must(t, e)
	if next.Token <= c.Token || next.LastError != "lease expired" {
		t.Fatal(next)
	}
	assertFenced(t, q, c)
	must(t, q.Finish(next, nil, 0))
	if j := q.Jobs()[0]; j.Worker != "" || !j.LeaseUntil.IsZero() || j.State != Done {
		t.Fatal(j)
	}
}

func TestLeaseRestart(t *testing.T) {
	p := filepath.Join(t.TempDir(), "jobs.json")
	q, now, c := leased(t, p, 2)
	*now = now.Add(time.Second)
	end, e := q.Heartbeat(c, ttl)
	must(t, e)
	b, e := os.ReadFile(p)
	must(t, e)
	var jobs []Job
	must(t, json.Unmarshal(b, &jobs))
	if !jobs[0].LeaseUntil.Equal(end) || jobs[0].Worker != "a" {
		t.Fatal(jobs)
	}
	q = open(t, p)
	next := take(t, q)
	if next.Token != 2 || next.LastError != "interrupted" {
		t.Fatal(next)
	}
	assertFenced(t, q, c)
	q = open(t, p)
	if j := q.Jobs()[0]; j.State != Dead || j.Token != 2 || j.Worker != "" {
		t.Fatal(j)
	}
}

func TestLeaseRollbackAndExhaustion(t *testing.T) {
	dir := t.TempDir()
	p := filepath.Join(dir, "jobs.json")
	q, now, c := leased(t, p, 1)
	q.path = dir
	*now = now.Add(time.Second)
	if _, e := q.Heartbeat(c, ttl); e == nil {
		t.Fatal("renewal succeeded")
	}
	*now = c.LeaseUntil
	if _, e := q.Claim(); e == nil || e == ErrEmpty {
		t.Fatal(e)
	}
	if q.Jobs()[0] != c {
		t.Fatal("uncommitted change")
	}
	q.path = p
	for _, want := range []int{1, 0} {
		n, e := q.RecoverExpired()
		must(t, e)
		if n != want {
			t.Fatal(n)
		}
	}
	if j := open(t, p).Jobs()[0]; j.State != Dead || j.LastError != "lease expired" {
		t.Fatal(j)
	}
}

func TestLeaseContention(t *testing.T) {
	q, now, old := leased(t, "", 2)
	*now = old.LeaseUntil
	start := make(chan struct{})
	results := make(chan error, 48)
	for i := 0; i < 16; i++ {
		go func() { <-start; _, e := q.Heartbeat(old, ttl); results <- e }()
		go func() { <-start; results <- q.Finish(old, nil, 0) }()
		go func() { <-start; _, e := q.ClaimFor("b", ttl); results <- e }()
	}
	close(start)
	counts := map[error]int{}
	for i := 0; i < 48; i++ {
		counts[<-results]++
	}
	if counts[nil] != 1 || counts[ErrEmpty] != 15 || counts[ErrStale] != 32 {
		t.Fatal(counts)
	}
	if j := q.Jobs()[0]; j.Token != 2 || j.Worker != "b" {
		t.Fatal(j)
	}
}

func TestInvalidLease(t *testing.T) {
	q, _, c := leased(t, "", 1)
	if _, e := q.ClaimFor("", ttl); e != ErrLease {
		t.Fatal(e)
	}
	if _, e := q.ClaimFor("b", -ttl); e != ErrLease {
		t.Fatal(e)
	}
	if _, e := q.Heartbeat(c, 0); e != ErrLease {
		t.Fatal(e)
	}
	c.Token++
	if c.valid() {
		t.Fatal("bad token")
	}
	c.Token--
	c.Worker = ""
	if c.valid() {
		t.Fatal("missing owner")
	}
}
