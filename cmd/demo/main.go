package main

import (
	"errors"
	"fmt"
	"github.com/babyplug/ForgeFlow/queue"
	"log"
)

func check(e error) {
	if e != nil {
		log.Fatal(e)
	}
}

func main() {
	q, err := queue.Open("")
	check(err)
	check(q.Enqueue(queue.Request{ID: "invoice-42", Payload: "generate invoice", MaxAttempts: 2}))
	for {
		j, e := q.Claim()
		if errors.Is(e, queue.ErrEmpty) {
			break
		}
		check(e)
		var cause error
		if j.Attempt == 1 {
			cause = errors.New("temporary failure")
		}
		check(q.Finish(j, cause, 0))
		fmt.Printf("%s attempt %d -> %s\n", j.ID, j.Attempt, q.Jobs()[0].State)
	}
}
