package node

import (
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"io/fs"
	"path"

	"github.com/jsm05/quorum/internal/raft"
	"github.com/jsm05/quorum/internal/vfs"
)

// Snapshot file: | magic "QSNP" | index u64 | term u64 | length u64 | crc32c u32 | data |
const (
	snapMagic      = "QSNP"
	snapHeaderSize = 4 + 8 + 8 + 8 + 4
	snapName       = "snapshot"
	snapTmpName    = "snapshot.tmp"
)

var snapCRC = crc32.MakeTable(crc32.Castagnoli)

// ErrBadSnapshot means the snapshot file is corrupt. The node refuses to
// start rather than run from a damaged state.
var ErrBadSnapshot = errors.New("node: corrupt snapshot file")

// saveSnapshot writes a snapshot atomically: a temporary file, fsync,
// rename over the old one, then fsync the directory so the rename itself is
// durable.
func saveSnapshot(fsys vfs.FS, dir string, s raft.Snapshot) error {
	if err := fsys.MkdirAll(dir); err != nil {
		return err
	}
	b := make([]byte, snapHeaderSize, snapHeaderSize+len(s.Data))
	copy(b, snapMagic)
	binary.LittleEndian.PutUint64(b[4:12], s.Meta.Index)
	binary.LittleEndian.PutUint64(b[12:20], s.Meta.Term)
	binary.LittleEndian.PutUint64(b[20:28], uint64(len(s.Data)))
	binary.LittleEndian.PutUint32(b[28:32], crc32.Checksum(s.Data, snapCRC))
	b = append(b, s.Data...)

	tmp, final := path.Join(dir, snapTmpName), path.Join(dir, snapName)
	f, err := fsys.Create(tmp)
	if err != nil {
		return fmt.Errorf("snapshot: create: %w", err)
	}
	if _, err := f.Write(b); err != nil {
		f.Close()
		return fmt.Errorf("snapshot: write: %w", err)
	}
	if err := f.Sync(); err != nil {
		f.Close()
		return fmt.Errorf("snapshot: sync: %w", err)
	}
	if err := f.Close(); err != nil {
		return err
	}
	if err := fsys.Rename(tmp, final); err != nil {
		return fmt.Errorf("snapshot: rename: %w", err)
	}
	return fsys.SyncDir(dir)
}

// loadSnapshot reads the snapshot file, or returns nil if there is none.
// A leftover temporary file from a crash mid-save is ignored.
func loadSnapshot(fsys vfs.FS, dir string) (*raft.Snapshot, error) {
	f, err := fsys.Open(path.Join(dir, snapName))
	if errors.Is(err, fs.ErrNotExist) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	defer f.Close()
	size, err := f.Size()
	if err != nil {
		return nil, err
	}
	b := make([]byte, size)
	if size > 0 {
		if _, err := f.ReadAt(b, 0); err != nil {
			return nil, err
		}
	}
	if len(b) < snapHeaderSize || string(b[:4]) != snapMagic {
		return nil, fmt.Errorf("%w: bad header", ErrBadSnapshot)
	}
	n := binary.LittleEndian.Uint64(b[20:28])
	if uint64(len(b)-snapHeaderSize) != n {
		return nil, fmt.Errorf("%w: length %d, want %d", ErrBadSnapshot, len(b)-snapHeaderSize, n)
	}
	data := b[snapHeaderSize:]
	if crc32.Checksum(data, snapCRC) != binary.LittleEndian.Uint32(b[28:32]) {
		return nil, fmt.Errorf("%w: checksum mismatch", ErrBadSnapshot)
	}
	return &raft.Snapshot{
		Meta: raft.SnapshotMeta{Index: binary.LittleEndian.Uint64(b[4:12]), Term: binary.LittleEndian.Uint64(b[12:20])},
		Data: append([]byte(nil), data...),
	}, nil
}
