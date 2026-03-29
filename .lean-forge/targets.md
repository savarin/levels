# Improvement Targets

Baseline IES: 0.03 (1/30)
Theoretical max IES: 1.00

## Theoretical Maximum Table

| Check function | Max returnable score | What triggers score 3 |
|---|---|---|
| check_01_range_scan_bounds | 3 | Shared `inRange` function OR all 3 iterators use `>=` limit check |
| check_02_sentinel_exclusion | 3 | Key()/Value() check `iter.node == iter.db.tail` before returning |
| check_03_empty_db_flush | 3 | Flush guards empty iterator AND SkipList guards nil node |
| check_04_flush_error_prop | 3 | `iter, err := db.RangeScan(...)` with `if err != nil { return }` |
| check_05_findkey_value_skip | 3 | Two `binary.Read(reader, binary.LittleEndian` calls within the for loop |
| check_06_getblock_last_entry | 3 | After loop, return last block range with `true` |
| check_07_table_empty_index | 3 | Open rejects empty index OR RangeScan checks `len(t.sparseIndex) == 0` |
| check_08_rangescan_validation | 3 | All 3 implementations validate `start <= limit` |
| check_09_defer_after_error | 3 | `os.ReadFile` pattern or `defer` after error check |
| check_10_offset_overflow | 3 | `Offset uint64` type |

## Strategic assessment

This repo's risk concentrates in the SSTable read path (findKey, getBlock) and the iterator contract boundary between implementations. The most dangerous invariants are in serialization/deserialization — findKey's failure to skip values silently corrupts all Table.Get lookups after the first block entry, and getBlock's missing last-block coverage makes the final block invisible. The hidden-invariant density is high: 9 of 10 invariants are completely unguarded, and the bugs are invisible because the test suite only exercises in-memory DBs, never the SSTable round-trip path.

## Phase 1 targets (execute sequentially)

### Target 1: flush_error_prop (0→3)
**Invariant:** Flush must propagate RangeScan errors
**Category:** input validation
**Strategy:** validated → structural
**Where:** `grep -n 'iter, _' src/file.go`
**What:** Change `iter, _ :=` to `iter, err :=` with `if err != nil { return err }`
**Test:** Not needed — 1-line change with obvious correctness

### Target 2: defer_after_error (0→3)
**Invariant:** defer f.Close() must come after nil error check
**Category:** resource management
**Strategy:** structural (use os.ReadFile to eliminate the pattern)
**Where:** `grep -n 'defer.*Close' src/main.go`
**What:** Replace os.Open+defer+scanner with os.ReadFile+strings.Split, or move defer after error check
**Test:** Not needed — well-known Go pattern fix

### Target 3: offset_overflow (0→3)
**Invariant:** simpleWriter.Offset must not overflow on large data
**Category:** type safety
**Strategy:** structural (change type from uint32 to uint64)
**Where:** `grep -n 'Offset.*uint32' src/file.go`
**What:** Change `Offset uint32` to `Offset uint64`; update WriteLen to handle uint64 offset tracking while keeping wire format uint32 where needed
**Test:** Not needed — type change

### Target 4: rangescan_validation (1→3)
**Invariant:** All implementations validate start <= limit
**Category:** input validation
**Strategy:** structural (shared validation function)
**Where:** `grep -n 'func.*RangeScan' src/*.go`
**What:** Add `func validateRange(start, limit []byte) error` used by all 3 impls; or add inline `if string(start) > string(limit) { return nil, ValueError }` to LinkedListDB and SkipListDB
**Test:** Test that LinkedListDB.RangeScan("z", "a") returns ValueError

### Target 5: sentinel_exclusion (0→3)
**Invariant:** LinkedListIterator never yields sentinel data
**Category:** scope / isolation
**Strategy:** structural (Key() checks for sentinel)
**Where:** `grep -n 'func.*LinkedListIterator.*Key' src/linked_collection.go`
**What:** Add `if iter.node == iter.db.tail { return nil }` to Key() and Value(); also fix Next() to check destination node before advancing
**Test:** Test that RangeScan iterator on LinkedListDB doesn't yield empty key

### Target 6: empty_db_flush (0→3)
**Invariant:** Flush on empty DB is safe
**Category:** input validation
**Strategy:** validated (guard in Flush + nil check in SkipList RangeScan)
**Where:** `grep -n 'for {' src/file.go` (the write loop)
**What:** In Flush, check `iter.Key() == nil` before entering loop. In SkipListDB.RangeScan, guard `if node == nil` to return an empty SimpleIterator
**Test:** Test Flush on empty SkipListDB doesn't panic

### Target 7: range_scan_bounds (0→3)
**Invariant:** All implementations use exclusive upper bound for limit
**Category:** contract consistency
**Strategy:** structural (fix LinkedList and SkipList iterators)
**Where:** `grep -n 'iter.limit' src/linked_collection.go src/skip_collection.go`
**What:** Change `>` to `>=` in the limit comparison in LinkedListIterator.Next() and SkipListIterator.Next()
**Test:** Test that all 3 impls return same keys for RangeScan("a", "c") with keys a,b,c,d

### Target 8: findkey_value_skip (0→3)
**Invariant:** findKey must read (or skip) value bytes for non-matching entries
**Category:** encoding / serialization
**Strategy:** structural (read valueLength + skip value bytes in loop)
**Where:** `grep -n 'string(key) == string(currentKey)' src/table.go`
**What:** After the key-match `if` block (which breaks), add an `else` block that reads valueLength and skips valueLen bytes using `io.CopyN(io.Discard, reader, int64(skipLen))`
**Test:** Test Table.Get on a key that isn't first in its block

### Target 9: getblock_last_entry (0→3)
**Invariant:** getBlock covers keys in the last block
**Category:** encoding / serialization
**Strategy:** structural (add last-block return after loop)
**Where:** `grep -n 'return 0, 0, false' src/table.go`
**What:** After the for loop, return `(t.sparseIndex[len(t.sparseIndex)-1].offset, sparseIndexOffset, true)` — need to store sparseIndexOffset as a field on Table, set during Open
**Test:** Test Table.Get on the last key in a multi-block SSTable

### Target 10: table_empty_index (0→3)
**Invariant:** Table.RangeScan handles empty sparse index
**Category:** input validation
**Strategy:** structural (guard in RangeScan or reject in Open)
**Where:** `grep -n 'sparseIndex\[0\]' src/table.go`
**What:** Add `if len(t.sparseIndex) == 0 { return &SimpleIterator{}, nil }` at the start of Table.RangeScan
**Test:** Test RangeScan on Table with empty sparse index

## Phase 2 ideas (explore after Phase 1)
- Promote convention invariants to validated where missed
- Add integration test: Flush → Open → Get roundtrip verifying SSTable correctness
- Consider promoting value-receiver impls to pointer receivers for consistency
- Add concurrent-access safety if any future multi-goroutine use is planned
