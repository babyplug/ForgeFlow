// Command workflow prints a terminal dashboard at each transition.
package main

import (
	"errors"
	"flag"
	"fmt"
	"io"
	"log"
	"os"
	"slices"
	"strings"
	"text/tabwriter"
	"time"

	"github.com/babyplug/ForgeFlow/queue"
)

func main() {
	fail := flag.Bool("fail", false, "exhaust the checks job to demonstrate blocked descendants")
	flag.Parse()
	if err := run(os.Stdout, *fail); err != nil {
		log.Fatal(err)
	}
}

func render(out io.Writer, title string, rows []queue.Status) error {
	w := tabwriter.NewWriter(out, 0, 4, 3, ' ', 0)
	fmt.Fprintf(w, "\nRelease / %s\nJOB\tSTATUS\tTRY\tWORKER\tTOKEN\tUNFINISHED\tFAILURE SOURCE\n", title)
	for _, r := range rows {
		status := r.Phase
		if status == "blocked" {
			status = "blocked (waiting)"
			if r.FailedAncestor != "" {
				status = "blocked (upstream failure)"
			}
		}
		// Submit sorts dependencies. Keep the display stable even for rows
		// restored from a differently ordered snapshot, without mutating them.
		ids := r.BlockedBy
		if !slices.IsSorted(ids) {
			ids = slices.Clone(ids)
			slices.Sort(ids)
		}
		fmt.Fprintf(w, "%s\t%s\t%d\t%s\t%d\t%s\t%s\n", r.ID, status, r.Attempt, r.Worker, r.Token, strings.Join(ids, ", "), r.FailedAncestor)
	}
	return w.Flush()
}

func run(out io.Writer, fail bool) error {
	q, err := queue.Open("")
	if err != nil {
		return err
	}
	step := func(id string, budget int, deps ...string) queue.Step {
		return queue.Step{Request: queue.Request{ID: id, MaxAttempts: budget}, DependsOn: deps}
	}
	err = q.Submit("release", []queue.Step{
		step("build", 1), step("checks", 2, "build"), step("package", 1, "build"),
		step("publish", 1, "checks", "package"), step("notify", 1, "publish"),
	})
	if err != nil {
		return err
	}
	if err = render(out, "submitted", q.Dashboard()); err != nil {
		return err
	}
	for {
		job, err := q.ClaimFor("demo", time.Minute)
		if err == queue.ErrEmpty {
			break
		}
		if err != nil {
			return err
		}
		if err = render(out, "claimed "+job.ID, q.Dashboard()); err != nil {
			return err
		}
		var cause error
		if fail && job.ID == "checks" {
			cause = errors.New("checks failed")
		}
		if err = q.Finish(job, cause, 0); err != nil {
			return err
		}
	}
	return render(out, "final", q.Dashboard())
}
