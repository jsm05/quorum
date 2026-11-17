// Package wal is a segmented, checksummed, append-only log.
//
// The Raft log and (later) the LSM engine both write through it. Every
// record on disk is
//
//	| length u32 | crc32c u32 | type u8 | payload (length bytes) |
//
// with the checksum covering the type byte and the payload. Records go into
// numbered segment files; a new segment starts when the current one is full.
//
// Recovery rules (DESIGN 8.2):
//   - A bad or short record at the tail of the last segment is a torn write:
//     the crash happened mid-append. Cut the file there and carry on.
//   - A bad record anywhere else is corruption. Refuse to open.
//   - The package never retries a failed fsync. The caller treats it as fatal.
//
// Known limit: a corrupt record in the middle of the last segment looks the
// same as a torn tail, so everything after it in that segment is dropped,
// even if it was synced (RISKS R-COR-6).
package wal
