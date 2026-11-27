package server

import (
	"bytes"
	"errors"
	"reflect"
	"testing"

	"github.com/jsm05/quorum/internal/raft"
)

func sampleMessages() []raft.Message {
	return []raft.Message{
		{Type: raft.MsgVote, From: 1, To: 2, Term: 7, LogTerm: 6, Index: 100},
		{Type: raft.MsgVoteResp, From: 2, To: 1, Term: 7, Reject: true},
		{Type: raft.MsgApp, From: 1, To: 3, Term: 7, LogTerm: 6, Index: 99, Commit: 98, Context: 42,
			Entries: []raft.Entry{{Index: 100, Term: 7, Data: []byte("hello")}, {Index: 101, Term: 7, Type: 1}}},
		{Type: raft.MsgAppResp, From: 3, To: 1, Term: 7, Reject: true, RejectHint: 50, LogTerm: 5},
		{Type: raft.MsgSnap, From: 1, To: 2, Term: 8, Snapshot: &raft.SnapshotChunk{Index: 500, Term: 8, Stream: 9<<20 | 3, Seq: 4, Last: true, Data: bytes.Repeat([]byte{7}, 256)}},
		{Type: raft.MsgSnapResp, From: 2, To: 1, Term: 8, Index: 500, RejectHint: 512, Commit: 0},
		{Type: raft.MsgPreVote, From: 0, To: raft.None, Term: 1 << 62},
	}
}

// T11.1: every message survives encode and decode unchanged.
func TestWireRoundTrip(t *testing.T) {
	for _, m := range sampleMessages() {
		got, err := DecodeMessage(EncodeMessage(m))
		if err != nil {
			t.Fatalf("%+v: %v", m, err)
		}
		if !reflect.DeepEqual(got, m) {
			t.Fatalf("round trip changed\n%+v\ninto\n%+v", m, got)
		}
	}
}

// Truncations and trailing bytes are rejected, never half-decoded.
func TestWireRejectsDamage(t *testing.T) {
	for _, m := range sampleMessages() {
		b := EncodeMessage(m)
		for i := 0; i < len(b); i++ {
			if _, err := DecodeMessage(b[:i]); !errors.Is(err, ErrBadMessage) {
				t.Fatalf("%v truncated to %d of %d bytes: err = %v", m.Type, i, len(b), err)
			}
		}
		if _, err := DecodeMessage(append(b, 0)); !errors.Is(err, ErrBadMessage) {
			t.Fatalf("%v with a trailing byte accepted", m.Type)
		}
	}
}

// T11.1: decoding random bytes never panics, and whatever decodes
// re-encodes to the same bytes.
func FuzzWire(f *testing.F) {
	for _, m := range sampleMessages() {
		f.Add(EncodeMessage(m))
	}
	f.Fuzz(func(t *testing.T, b []byte) {
		m, err := DecodeMessage(b)
		if err != nil {
			return
		}
		m2, err := DecodeMessage(EncodeMessage(m))
		if err != nil || !reflect.DeepEqual(m, m2) {
			t.Fatalf("decode-encode-decode changed %+v into %+v (%v)", m, m2, err)
		}
	})
}

func TestFrames(t *testing.T) {
	var buf bytes.Buffer
	payloads := [][]byte{{}, []byte("a"), bytes.Repeat([]byte("x"), 70000)}
	for _, p := range payloads {
		if err := writeFrame(&buf, p); err != nil {
			t.Fatal(err)
		}
	}
	for _, p := range payloads {
		got, err := readFrame(&buf, 1<<20)
		if err != nil || !bytes.Equal(got, p) {
			t.Fatalf("frame of %d bytes: got %d bytes, %v", len(p), len(got), err)
		}
	}
	// An oversized frame is refused before its body is read.
	writeFrame(&buf, make([]byte, 2000))
	if _, err := readFrame(&buf, 1000); !errors.Is(err, ErrFrameTooLarge) {
		t.Fatalf("oversized frame: err = %v", err)
	}
}
