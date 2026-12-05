package cron

import (
	"bytes"
	"testing"
)

func TestLimitedWriter(t *testing.T) {
	var buf bytes.Buffer
	w := newLimitedWriter(&buf, 5)

	for _, chunk := range []string{"abc", "defgh", "ignored"} {
		n, err := w.Write([]byte(chunk))
		if err != nil || n != len(chunk) {
			t.Fatalf("Write(%q) = %d, %v; want full write", chunk, n, err)
		}
	}
	if want := "abcde" + truncationNotice; buf.String() != want {
		t.Fatalf("got %q, want %q", buf.String(), want)
	}
}

func TestLimitedWriterUnderLimit(t *testing.T) {
	var buf bytes.Buffer
	w := newLimitedWriter(&buf, 100)
	_, _ = w.Write([]byte("hello"))
	if buf.String() != "hello" {
		t.Fatalf("got %q", buf.String())
	}
}
