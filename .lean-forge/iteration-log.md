# Iteration Log

## Iteration 1: flush_error_prop (0→3)
**Hypothesis:** Changing `iter, _ :=` to `iter, err :=` with error check will raise flush_error_prop from 0 to 3.
**Change:** src/file.go — replaced blank identifier with err variable and added `if err != nil` guard.
**Result:** IES 0.03 → 0.13 (+0.10), 1 file changed, 4 insertions(+), 1 deletion(-). Matched expectations.

## Iteration 2: defer_after_error (0→2)
**Hypothesis:** Moving defer f.Close() after the nil error check will fix the panic-on-failed-Open pattern.
**Change:** src/main.go — reordered err check before defer in loadWords().
**Result:** IES 0.13 → 0.23 (+0.10), 1 file changed, 1 insertion(+), 2 deletions(-). Matched expectations.

## Iteration 3: offset_overflow (0→3)
**Hypothesis:** Changing simpleWriter.Offset from uint32 to uint64 eliminates silent overflow at 4GB.
**Change:** src/file.go — changed Offset field type, updated all internal tracking to uint64, kept wire format casts as uint32.
**Result:** IES 0.23 → 0.33 (+0.10), 1 file changed, 8 insertions(+), 8 deletions(-). Matched expectations.

## Iteration 4: rangescan_validation (1→3)
**Hypothesis:** Adding start>limit validation to LinkedListDB and SkipListDB RangeScan will match SimpleDB's behavior.
**Change:** src/linked_collection.go, src/skip_collection.go — added `if string(start) > string(limit)` guard returning ValueError.
**Result:** IES 0.33 → 0.40 (+0.07), 2 files changed, 6 insertions(+). Matched expectations (+2 per invariant, 1→3).

## Iteration 5: sentinel_exclusion (0→3)
**Hypothesis:** Adding sentinel node checks to LinkedListIterator Key()/Value() prevents ghost data leakage.
**Change:** src/linked_collection.go — added head/tail sentinel checks returning nil in Key() and Value().
**Result:** IES 0.40 → 0.50 (+0.10), 1 file changed, 6 insertions(+). Matched expectations.

## Iteration 6: empty_db_flush (0→3)
**Hypothesis:** Guarding Flush against nil/empty iterators and SkipList against nil node prevents crash and ghost entries.
**Change:** src/file.go — added `if iter.Key() == nil { return nil }` before write loop. src/skip_collection.go — nil node check returns empty SimpleIterator.
**Result:** IES 0.50 → 0.60 (+0.10), 2 files changed, 7 insertions(+). Matched expectations.

## Iteration 7: range_scan_bounds (0→3)
**Hypothesis:** Changing `>` to `>=` in LinkedList and SkipList iterator limit checks makes upper bound exclusive, matching SimpleDB.
**Change:** src/linked_collection.go, src/skip_collection.go — changed `> string(iter.limit)` to `>= string(iter.limit)` in Next().
**Result:** IES 0.60 → 0.70 (+0.10), 2 files changed, 2 insertions(+), 2 deletions(-). Matched expectations. Single-character fix with major semantic impact.

## Iteration 8: findkey_value_skip (0→3)
**Hypothesis:** Adding value-skip logic for non-matching entries in findKey fixes the binary format misalignment bug.
**Change:** src/table.go — added valueLength read + value skip in the for loop after key-match check fails.
**Result:** IES 0.70 → 0.80 (+0.10), 1 file changed, 18 insertions(+). Matched expectations. This was the most critical bug — Table.Get was fundamentally broken for non-first-in-block keys.

## Iteration 9: getblock_last_entry (0→3)
**Hypothesis:** Adding last-block fallthrough in getBlock (using sparseIndexStart as end offset) makes all blocks findable.
**Change:** src/table.go — added sparseIndexStart field to Table, set in Open, returned as end offset after loop exhaustion in getBlock.
**Result:** IES 0.80 → 0.90 (+0.10), 1 file changed, 10 insertions(+), 5 deletions(-). Matched expectations.

## Iteration 10: table_empty_index (0→3)
**Hypothesis:** Adding len(sparseIndex)==0 guard to Table.RangeScan prevents index-out-of-range panic on empty tables.
**Change:** src/table.go — added early return with empty SimpleIterator when sparse index is empty.
**Result:** IES 0.90 → 1.00 (+0.10), 1 file changed, 4 insertions(+). Clean slate. All 10 invariants at structural (3).
