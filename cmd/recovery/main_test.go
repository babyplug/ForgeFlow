package main

import (
	"bytes"
	"os"
	"testing"
)

// Re-exec the instrumented test binary in the same child mode as the demo.
func TestMain(m *testing.M) {
	if len(os.Args) == 2 && os.Args[1] == "--child" {
		crash()
	}
	os.Exit(m.Run())
}

func TestProcessRecovery(t *testing.T) {
	var out bytes.Buffer
	if err := run(&out); err != nil {
		t.Fatal(err)
	}
	const want = `alpha token=1 heartbeat committed, exited before Finish
beta token=2 recovered invoice-42 (interrupted)
alpha replay rejected (ErrStale)
invoice-42 done after reopen
`
	if out.String() != want {
		t.Fatalf("unexpected trace %q", out.String())
	}
}
