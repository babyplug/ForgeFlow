package main

import "testing"

func TestShutdownDemo(t *testing.T) {
	if err := run(); err != nil {
		t.Fatal(err)
	}
}
