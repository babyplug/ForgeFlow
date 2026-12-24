package main

import (
	"strings"
	"testing"
)

func TestDemo(t *testing.T) {
	for _, fail := range []bool{false, true} {
		var b strings.Builder
		if err := run(&b, fail); err != nil {
			t.Fatal(err)
		}
		_, last, ok := strings.Cut(b.String(), "Release / final")
		if !ok {
			t.Fatal("missing final view")
		}
		if fail {
			if strings.Count(last, "blocked") != 2 || strings.Count(last, "failed") != 1 || strings.Count(last, "completed") != 2 {
				t.Fatal(last)
			}
		} else if strings.Count(last, "completed") != 5 {
			t.Fatal(last)
		}
	}
}
