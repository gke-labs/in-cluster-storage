# Stream server: local segment files identical to their objects

Read against main of 2026-12-14. `server.go` = `pkg/wal/buffer/server.go`, `segment.go` = `pkg/wal/segment.go`,
`stream_store.go` = `pkg/wal/buffer/stream_store.go`. "(inferred)" marks what I reasoned but did not run.

## First: a simpler option than "also keep a copy" exists
The local log file can itself be the segment. The two formats are already the same bytes: a local file is
`DefaultSegmentHeader().Encode()` followed by `rec.Encode()` per record (`segment.go:604,650`), and the object is
exactly that too (`server.go:1967-1972`). They differ only in where the file boundaries fall and in the name:
local files roll by size at `FlushBytes` and are named `log-<first>.wal` (`segment.go:591,607`); objects are cut
at each flush and named `<first>-<last>.wal` (`server.go:1980`). If the local file rolls at flush instead of by
size, the closed file is the object, and no second local format or second write is needed. Nothing in per-batch
fsync, record framing, multiple streams or naming by last position prevents it (the last position is known at
the roll). The one real obstacle is a failed batch; see "Depends on".

## Problem
At start-up the server lists the aggregated segments, fetches every one not covered by per-stream files, then
also scans its local log, and merges the two. Nightly 2026-12-14 (run 49195635820, from #1176/#1177): five
restarts fetched 863, 1,828, 2,616, 3,564, 4,643 segments in 0.28-1.37 s (~0.3 ms each against the in-cluster
fake store; tens of ms each on S3/GCS). At the last restart: 4,643 segments, 12.5 MB, 53,960 records fetched,
while the local scan read 53,979 records from five files; both copies are held (107,939 records into stream
recovery). #1179 made the fetch concurrent (16). #1181 skips a fetch when the local log is inferred to hold the
same records (contiguous positions + listed size == re-encoded size); +297/-81, and its first version reported
records as permanent that were not in the store.

## Today's mechanism
- Commit (`server.go:1784-1814`): under `s.mu`, assign positions, `localStore.AppendBatch` (write + one fsync),
  queue to per-stream writers, append to in-memory `unflushedRecords`, raise `witnessSeq`.
- Flush (`server.go:1876-2026`): take `unflushedRecords`, re-encode into a buffer, PUT, raise
  `lastFlushedPosition` and per-stream `s3Seq`, `TrackSegmentCoverage`, then
  `DeleteSegmentsThrough(lastFlushed, TailCacheBytes)`. A failed PUT re-queues the records, so the retry is a
  larger object under a different name.
- "Tail cache": flushed local files kept up to `--tail-cache-bytes` (64 MB). Unfiltered Tail reads flushed
  positions from the object store and only unflushed ones locally (`server.go:2090-2132`), so the retained
  flushed files are read by start-up only. The flag's doc ("accelerate hot Tail reads") does not match the code.
- Start-up (`server.go:453-570`): LIST; `readBackendSegments` (skip `last <= coverage.json` position, GET the
  rest, build backend watermarks and `segmentReqs`); `scanLocalSegments` (all `log-*.wal`, truncating a torn
  tail, local watermarks and max position); `witnessSeq = max(local, backend)`, `s3Seq = backend`;
  `StreamStore.Recover(backend records ++ local records)` fills each per-stream open file with sequences it
  lacks; records above `lastFlushedPos` become `unflushedRecords` and are flushed before serving.
- Not involved: writer-lock holder files (`<data>/writer-locks/`), the directory lock, `coverage.json`.

## Proposed invariant
`<data>/segments/` holds one append file plus closed files. A closed file is named as its object and is byte for
byte that object. An object is only ever PUT from a closed file. A closed file is deleted only when its object
is deleted (covered); local first, then the object. So: local present + object absent always means "not yet
uploaded"; object present + local absent always means "download it".

- Flush = close the append file at a batch boundary (under the store mutex), rename to `<first>-<last>.wal`,
  PUT its bytes; then advance `lastFlushedPosition`, `s3Seq` and coverage from that file's records. A failed PUT
  leaves the file; the retry PUTs the same name and bytes (idempotent), later records go to the next file.
- The size trigger reads the append file's size. `unflushedRecords` goes if the flush decodes the file it
  uploads (same reader as start-up); keeping it forces the roll under `s.mu` so slice and file cannot disagree.

## Start-up under it
1. LIST (names and sizes) and load coverage, as today. Delete local closed files at or below coverage.
2. For each uncovered listed name: if the local file is missing or its size differs from the listing, GET it to
   that local name (concurrently, as #1179).
3. Read the local directory in order. Closed files are read strictly; un-rolled files get today's torn-tail
   truncation and are then closed and renamed (more than one can exist if a rename was lost; inferred).
4. Per file: `witnessSeq` from every file; `s3Seq` and `TrackSegmentCoverage` only for listed names; all records
   to `StreamStore.Recover` once. Next position = highest local position + 1.
5. PUT closed files that are not in the listing (today's "flush the local-only tail"), then GC, then serve.

A normal restart makes one LIST and no GET. The size check compares a file with the object it is a copy of.

## Deleted and added (line counts of main; "~" = my estimate)
- Deleted: `readBackendSegments` as decoder/merger (`server.go:593-688`, 96 lines; becomes "download missing",
  ~35); the watermark merge and unflushed rebuild (`server.go:489-533`) become one loop;
  `DeleteSegmentsThrough` (`segment.go:734-764`, 31), size rotation in `AppendBatch`, `TailCacheBytes` and
  `--tail-cache-bytes`; `unflushedRecords`/`unflushedBytes`, the re-encode in `doFlush`
  (`server.go:1965-1977`) and the re-queue on failure (`server.go:1912-1917`); the object-store branch of
  unfiltered Tail (`server.go:2090-2116`, 27), since every uncovered position is local.
- Never lands: #1181 (closes unmerged); from #995, removal of segments created mid-batch (no mid-batch roll).
- Added: close-and-rename on `LogSegmentStore` (~25); a strict read of a closed file sharing the decode loop of
  `readSegmentFromBackend` (`segments.go:126-141`); flush uploads a file (~20); local delete beside the object
  delete in `checkSegmentGC` (`stream_store.go:973-982`, ~10). Net production change roughly -100 (~).

## Depends on
A failed `AppendBatch` leaves its bytes in the append file on main, and positions stay consumed
(`server.go:1660,1787-1790`). Today those bytes are not uploaded (never queued); with file == object they would
be, and refused records would become permanent. So the append file must be cut back to its pre-batch size
before the next append (the core of #995), or the process must stop. This has to land first or with part 1.

## Failure cases
- Crash after local fsync, before roll or PUT: un-rolled file at start-up; step 3 then 5. Records were
  acknowledged at `Witness` level (`docs/streams.md:132`), so they are uploaded, never discarded. As today.
- Crash after PUT (rename lost, or the server never saw the reply): the file rolls to the same name, which is
  listed with equal size; no PUT. Today a retried PUT can leave overlapping objects (`37-42`, then `37-50`);
  it no longer can (inferred).
- Crash between local delete and object delete at GC: object is downloaded again and deleted by the next GC.
- Lost local disk: every uncovered segment is downloaded (same GETs as today); witness-only records are gone,
  as today (`docs/streams.md:254,259`).
- Corrupt or short local file with an object: size differs or strict read fails (each record carries CRC32C);
  download again. A partial download is caught the same way, so no temp-file-and-rename is needed.
- Corrupt closed file with no object: acknowledged records with no good copy on the server. See question 2.

## Costs
- Local disk holds every uncovered segment (up to the seal interval, default 1 h, or 64 MB per stream) rather
  than 64 MB, as many small files (4,643 in the nightly); per-stream open files hold the records a second time.
- Flush reads back and decodes the file it uploads; start-up still holds every uncovered record once.

## Open questions for the maintainer
1. Failed local batch: truncate back and continue (#995), or exit the process on a failed write/fsync? Exit
   is less code, but a fully written, unacknowledged batch is then recovered as witnessed.
2. Closed, not-uploaded file that fails the strict read: fail start-up loudly, or truncate at the last good
   record and keep a `.recover` backup as `ScanLogSegmentFile` does today for any local file?
3. Existing data directories (`log-*.wal`, size-based boundaries): require a clean shutdown first (all flushed,
   old files deleted), or convert once at start-up (code destined for removal)?
4. Is an uncapped local segment directory acceptable, or should appends be refused past a size?
5. Seen while reading, separate: segments skipped as covered at start-up never enter `segmentReqs`
   (`server.go:622-626`), so this process never deletes them (inferred, not tested).

## Suggested cut (goals; each one behaviour)
1. Every segment object is uploaded from, and is byte-identical to, a local file of the same name, and that
   file stays until the object is deleted. (Roll at flush, upload the file, delete with GC; removes the tail
   cache and the in-memory unflushed queue. Needs the failed-batch decision.)
2. Start-up reads segments from local disk only, downloading first any uncovered segment that is missing or of
   the wrong size. (Removes the fetch-and-merge; a normal restart makes no segment GET.)
3. Unfiltered Tail reads local files only. (Removes its object-store branch.)
