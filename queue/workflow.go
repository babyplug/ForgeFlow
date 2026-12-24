package queue

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"slices"
	"sort"
	"unicode/utf8"
)

var ErrWorkflow = errors.New("invalid workflow")

// Step defines one job. IDs are unique across the queue.
type Step struct {
	Request
	DependsOn []string
}

// Node is the persisted dependency list. Requests live in the jobs array.
type Node struct {
	ID        string
	DependsOn []string
}
type snapshot struct {
	Jobs      []Job
	Workflows map[string][]Node
}

// Indexes point into the append-only jobs slice. Only flows is persisted.
type workflowGraph struct {
	flows   map[string][]Node
	owner   map[string]string
	parents map[int][]int
	order   []int
}

// Recovery can immediately rewrite a snapshot. Reject data that encoding/json
// would otherwise silently discard or replace before committing any changes.
func decodeSnapshot(b []byte, dst any) error {
	if !utf8.Valid(b) {
		return errors.New("invalid UTF-8 in queue snapshot")
	}
	decoder := json.NewDecoder(bytes.NewReader(b))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(dst); err != nil {
		return err
	}
	// Decode reads one value. Preserve Unmarshal's rejection of trailing data.
	if len(bytes.Trim(b[decoder.InputOffset():], " \t\r\n")) != 0 {
		return errors.New("trailing data in queue snapshot")
	}
	return nil
}

func (q *Queue) decode(b []byte) error {
	if bytes.HasPrefix(bytes.TrimSpace(b), []byte("{")) {
		var s snapshot
		if err := decodeSnapshot(b, &s); err != nil {
			return err
		}
		if len(s.Workflows) == 0 {
			return ErrWorkflow
		}
		q.jobs = s.Jobs
		q.graph.flows = s.Workflows
		return nil
	}
	return decodeSnapshot(b, &q.jobs)
}

func (q *Queue) restoreGraph() error {
	if len(q.graph.flows) == 0 {
		return nil
	}
	g, err := compile(q.jobs, q.graph.flows)
	if err != nil {
		return err
	}
	q.graph = g
	return nil
}

// compile validates the whole snapshot and computes a stable topological
// order for propagating terminal failures without recursive traversal.
func compile(jobs []Job, flows map[string][]Node) (workflowGraph, error) {
	g := workflowGraph{flows: flows, owner: map[string]string{}, parents: map[int][]int{}}
	index := map[string]int{}
	for i, j := range jobs {
		index[j.ID] = i
	}
	names := make([]string, 0, len(flows))
	for name := range flows {
		names = append(names, name)
	}
	sort.Strings(names)
	for _, name := range names {
		if name == "" || !utf8.ValidString(name) || len(flows[name]) == 0 {
			return g, ErrWorkflow
		}
		for _, n := range flows[name] {
			if _, ok := index[n.ID]; !ok || g.owner[n.ID] != "" {
				return g, fmt.Errorf("%w: missing or repeated job %q", ErrWorkflow, n.ID)
			}
			g.owner[n.ID] = name
		}
	}
	children := make([][]int, len(jobs))
	degree := make([]int, len(jobs))
	for _, name := range names {
		for _, n := range flows[name] {
			i := index[n.ID]
			seen := map[string]bool{}
			for _, id := range n.DependsOn {
				if g.owner[id] != name {
					return g, fmt.Errorf("%w: %q missing dependency %q", ErrWorkflow, n.ID, id)
				}
				if seen[id] {
					return g, fmt.Errorf("%w: duplicate edge to %q", ErrWorkflow, n.ID)
				}
				seen[id] = true
				p := index[id]
				if jobs[i].Attempt > 0 && jobs[p].State != Done {
					return g, fmt.Errorf("%w: premature attempt %q", ErrWorkflow, n.ID)
				}
				g.parents[i] = append(g.parents[i], p)
				children[p] = append(children[p], i)
				degree[i]++
			}
		}
	}
	for i, d := range degree {
		if d == 0 {
			g.order = append(g.order, i)
		}
	}
	for k := 0; k < len(g.order); k++ {
		for _, i := range children[g.order[k]] {
			degree[i]--
			if degree[i] == 0 {
				g.order = append(g.order, i)
			}
		}
	}
	if len(g.order) != len(jobs) {
		return g, fmt.Errorf("%w: dependency cycle", ErrWorkflow)
	}
	return g, nil
}

// Submit installs an immutable workflow in one commit. Declaration order
// breaks equal-time ties. Dependency list order has no significance.
func (q *Queue) Submit(name string, steps []Step) error {
	q.mu.Lock()
	defer q.mu.Unlock()
	if name == "" || !utf8.ValidString(name) || len(steps) == 0 {
		return ErrWorkflow
	}
	old, exists := q.graph.flows[name]
	if exists && len(old) != len(steps) {
		return ErrConflict
	}
	known := map[string]Request{}
	for _, j := range q.jobs {
		known[j.ID] = j.Request
	}
	nodes := make([]Node, len(steps))
	seen := map[string]bool{}
	for i, s := range steps {
		if !s.Request.valid() || seen[s.ID] {
			return fmt.Errorf("%w: invalid or repeated job %q", ErrWorkflow, s.ID)
		}
		seen[s.ID] = true
		deps := slices.Clone(s.DependsOn)
		sort.Strings(deps)
		nodes[i] = Node{s.ID, deps}
		if exists {
			if old[i].ID != s.ID || known[s.ID] != s.Request || !slices.Equal(old[i].DependsOn, deps) {
				return ErrConflict
			}
		} else if _, ok := known[s.ID]; ok {
			return ErrConflict
		}
	}
	if exists {
		return nil
	}
	flows := map[string][]Node{}
	maps.Copy(flows, q.graph.flows)
	flows[name] = nodes
	next := slices.Clone(q.jobs)
	now := q.now()
	for _, s := range steps {
		next = append(next, Job{Request: s.Request, ReadyAt: now, State: Pending})
	}
	g, err := compile(next, flows)
	if err != nil {
		return err
	}
	if err = q.saveWith(next, flows); err != nil {
		return err
	}
	q.jobs, q.graph = next, g
	return nil
}

func (q *Queue) ready(i int) bool {
	for _, p := range q.graph.parents[i] {
		if q.jobs[p].State != Done {
			return false
		}
	}
	return true
}

// Status is a detached view. BlockedBy contains direct unfinished parents.
// FailedAncestor distinguishes permanent blocks from ordinary waits.
type Status struct {
	Workflow, ID, Phase, Worker string
	Attempt, Token              int
	BlockedBy                   []string
	FailedAncestor              string
}

// Dashboard reports committed state in insertion order without sweeping.
func (q *Queue) Dashboard() []Status {
	q.mu.Lock()
	defer q.mu.Unlock()
	now := q.now()
	rows := make([]Status, len(q.jobs))
	for i, j := range q.jobs {
		r := Status{Workflow: q.graph.owner[j.ID], ID: j.ID, Worker: j.Worker, Attempt: j.Attempt, Token: j.Token}
		switch j.State {
		case Running:
			r.Phase = "running"
			if !now.Before(j.LeaseUntil) {
				r.Phase = "expired"
			}
		case Dead:
			r.Phase = "failed"
			r.FailedAncestor = j.ID
		case Done:
			r.Phase = "completed"
		case Pending:
			r.Phase = "ready"
			if now.Before(j.ReadyAt) {
				r.Phase = "delayed"
			}
			for _, p := range q.graph.parents[i] {
				if q.jobs[p].State != Done {
					r.BlockedBy = append(r.BlockedBy, q.jobs[p].ID)
					r.Phase = "blocked"
				}
			}
		}
		rows[i] = r
	}
	for _, i := range q.graph.order {
		for _, p := range q.graph.parents[i] {
			if rows[p].FailedAncestor != "" {
				rows[i].FailedAncestor = rows[p].FailedAncestor
				break
			}
		}
	}
	return rows
}
