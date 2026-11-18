// Package lsm is Quorum's storage engine: a small log-structured merge tree
// in the shape of LevelDB (DESIGN 8.4).
//
// Writes go to a write-ahead log, then into an in-memory skip list (the
// memtable). When the memtable fills up it is written out as an immutable
// sorted file (an SSTable, M8), and background compaction merges those files
// level by level (M9). Reads check the memtable first, then the files from
// newest to oldest.
//
// Every write carries a sequence number. Internally a key is (user key,
// sequence, kind), ordered by user key ascending and sequence descending,
// so the newest version of a key comes first. Deletes are tombstones: a
// version that says "gone".
//
// Like the rest of the core, the engine is single-threaded and reaches the
// disk only through vfs, so it runs unchanged on CrashFS.
package lsm
