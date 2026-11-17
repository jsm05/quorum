// Package vfs is the only way Quorum's storage code touches files.
//
// Going through an interface lets the same code run on two filesystems:
//
//   - OSFS: the real one, used by the server.
//   - CrashFS: an in-memory one used by the simulator. It remembers which
//     bytes and which directory entries were made durable with fsync, and on
//     a crash it throws away everything that was not. It can also tear the
//     last unsynced write (keep only part of it) and crash at an exact
//     operation, so a test can try a crash at every step of a flush.
//
// The promise CrashFS models (see DESIGN section 10, fault model):
//   - File contents survive a crash only up to the last successful Sync.
//   - A created, renamed or removed name survives a crash only if its
//     directory was synced afterwards with SyncDir.
//   - Directories made with MkdirAll are durable at once. This is a
//     simplification: Quorum creates its directories once at startup.
//   - A synced byte is never corrupted. Checksums elsewhere catch corruption
//     on real disks; CrashFS does not model it.
//
// All file operations are by full path, with '/' as the separator.
package vfs
