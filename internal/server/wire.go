package server

import (
	"encoding/binary"
	"errors"
	"fmt"
	"io"

	"github.com/jsm05/quorum/internal/raft"
)

// Peer messages travel as length-prefixed frames:
//
//	| length u32 BE | payload |
//
// and the payload is a hand-written binary encoding of raft.Message
// (DESIGN D14: no gRPC, no protobuf, standard library only):
//
//	version u8 = 1 | type u8 | from varint | to varint
//	term, logTerm, index, commit, rejectHint, context  uvarints
//	reject u8
//	entries: count uvarint, then per entry index, term uvarint, type u8,
//	         data length uvarint, data
//	snapshot: present u8, then index, term, offset, total uvarints,
//	          data length uvarint, data

const wireVersion = 1

// ErrBadMessage means a payload is not a valid encoded message.
var ErrBadMessage = errors.New("server: malformed peer message")

// ErrFrameTooLarge means a frame header announced more than the limit.
var ErrFrameTooLarge = errors.New("server: peer frame too large")

// EncodeMessage encodes m.
func EncodeMessage(m raft.Message) []byte {
	b := make([]byte, 0, 64)
	b = append(b, wireVersion, byte(m.Type))
	b = binary.AppendVarint(b, int64(m.From))
	b = binary.AppendVarint(b, int64(m.To))
	for _, v := range []uint64{m.Term, m.LogTerm, m.Index, m.Commit, m.RejectHint, m.Context} {
		b = binary.AppendUvarint(b, v)
	}
	if m.Reject {
		b = append(b, 1)
	} else {
		b = append(b, 0)
	}
	b = binary.AppendUvarint(b, uint64(len(m.Entries)))
	for _, e := range m.Entries {
		b = binary.AppendUvarint(b, e.Index)
		b = binary.AppendUvarint(b, e.Term)
		b = append(b, byte(e.Type))
		b = binary.AppendUvarint(b, uint64(len(e.Data)))
		b = append(b, e.Data...)
	}
	if s := m.Snapshot; s != nil {
		b = append(b, 1)
		last := uint64(0)
		if s.Last {
			last = 1
		}
		for _, v := range []uint64{s.Index, s.Term, s.Stream, s.Seq, last} {
			b = binary.AppendUvarint(b, v)
		}
		b = binary.AppendUvarint(b, uint64(len(s.Data)))
		b = append(b, s.Data...)
	} else {
		b = append(b, 0)
	}
	return b
}

// decoder reads from a byte slice and remembers the first error.
type decoder struct {
	b   []byte
	bad bool
}

func (d *decoder) byte() byte {
	if d.bad || len(d.b) == 0 {
		d.bad = true
		return 0
	}
	v := d.b[0]
	d.b = d.b[1:]
	return v
}

func (d *decoder) uvarint() uint64 {
	if d.bad {
		return 0
	}
	v, n := binary.Uvarint(d.b)
	if n <= 0 {
		d.bad = true
		return 0
	}
	d.b = d.b[n:]
	return v
}

func (d *decoder) varint() int64 {
	if d.bad {
		return 0
	}
	v, n := binary.Varint(d.b)
	if n <= 0 {
		d.bad = true
		return 0
	}
	d.b = d.b[n:]
	return v
}

// bytes reads a length-prefixed byte string. Empty strings decode to nil,
// as they encode, so a round trip is exact.
func (d *decoder) bytes() []byte {
	n := d.uvarint()
	if d.bad || n > uint64(len(d.b)) {
		d.bad = true
		return nil
	}
	if n == 0 {
		return nil
	}
	v := append([]byte(nil), d.b[:n]...)
	d.b = d.b[n:]
	return v
}

// flag reads a byte that must be 0 or 1.
func (d *decoder) flag() bool {
	switch d.byte() {
	case 0:
		return false
	case 1:
		return true
	}
	d.bad = true
	return false
}

// DecodeMessage decodes a payload made by EncodeMessage. Anything else,
// including trailing bytes, is ErrBadMessage.
func DecodeMessage(b []byte) (raft.Message, error) {
	d := &decoder{b: b}
	if v := d.byte(); !d.bad && v != wireVersion {
		return raft.Message{}, fmt.Errorf("%w: version %d", ErrBadMessage, v)
	}
	var m raft.Message
	m.Type = raft.MsgType(d.byte())
	m.From = raft.ID(d.varint())
	m.To = raft.ID(d.varint())
	m.Term, m.LogTerm, m.Index = d.uvarint(), d.uvarint(), d.uvarint()
	m.Commit, m.RejectHint, m.Context = d.uvarint(), d.uvarint(), d.uvarint()
	m.Reject = d.flag()
	n := d.uvarint()
	if n > uint64(len(d.b)) { // every entry takes at least one byte
		d.bad = true
	}
	for i := uint64(0); i < n && !d.bad; i++ {
		var e raft.Entry
		e.Index, e.Term = d.uvarint(), d.uvarint()
		e.Type = raft.EntryType(d.byte())
		e.Data = d.bytes()
		m.Entries = append(m.Entries, e)
	}
	if d.flag() {
		s := &raft.SnapshotChunk{}
		var last uint64
		s.Index, s.Term, s.Stream, s.Seq, last = d.uvarint(), d.uvarint(), d.uvarint(), d.uvarint(), d.uvarint()
		if last > 1 {
			d.bad = true
		}
		s.Last = last == 1
		s.Data = d.bytes()
		m.Snapshot = s
	}
	if d.bad {
		return raft.Message{}, ErrBadMessage
	}
	if len(d.b) != 0 {
		return raft.Message{}, fmt.Errorf("%w: %d trailing bytes", ErrBadMessage, len(d.b))
	}
	return m, nil
}

func writeFrame(w io.Writer, payload []byte) error {
	var hdr [4]byte
	binary.BigEndian.PutUint32(hdr[:], uint32(len(payload)))
	if _, err := w.Write(append(hdr[:], payload...)); err != nil {
		return err
	}
	return nil
}

// readFrame reads one frame, refusing any longer than max before reading
// its body (so a bad peer cannot make us allocate gigabytes).
func readFrame(r io.Reader, max int) ([]byte, error) {
	var hdr [4]byte
	if _, err := io.ReadFull(r, hdr[:]); err != nil {
		return nil, err
	}
	n := binary.BigEndian.Uint32(hdr[:])
	if int64(n) > int64(max) {
		return nil, fmt.Errorf("%w: %d bytes, limit %d", ErrFrameTooLarge, n, max)
	}
	b := make([]byte, n)
	if _, err := io.ReadFull(r, b); err != nil {
		return nil, err
	}
	return b, nil
}
