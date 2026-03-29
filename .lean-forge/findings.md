# Formalization Findings

## Discovered Invariants

### 1. Range scan boundary semantics disagree across implementations
**Discovery:** Writing `iteratorWellFormed` required specifying whether limit is inclusive or exclusive. SimpleDB uses `key < limit` (exclusive). LinkedListDB/SkipListDB check `key > limit` on the *current* node before advancing, which yields keys up to limit+1 (inclusive plus one extra).
**Current enforcement:** unguarded (0)
**Lean evidence:** `rangeScanContract` requires exclusive upper bound; `rangeScan_consistent` theorem (that all impls agree) cannot be proven because they don't.
**Risk:** Silent data divergence — Flush on a LinkedListDB produces a different SSTable than Flush on a SimpleDB for the same data.

### 2. findKey doesn't skip value bytes for non-matching entries
**Discovery:** Writing `BinaryEntry` and `binaryEntrySize` made explicit that each entry is keyLen+key+valueLen+value. Tracing `findKeyAdvancesCorrectly` revealed that table.go's findKey loop reads only keyLen+key, then loops — reading the next entry's "keyLen" from what is actually the current entry's valueLen.
**Current enforcement:** unguarded (0)
**Lean evidence:** `findKey_requires_value_skip` theorem; `binaryEntrySize` shows 4+key+4+value bytes per entry must be consumed.
**Risk:** Table.Get returns wrong values or errors for any key not first in its block. Silent data corruption.

### 3. Sparse index doesn't cover last block
**Discovery:** Writing `sparseIndexCovers` (for every key, getBlock returns a valid range) forced examination of getBlock's loop. It only matches `key < keyEnd` for adjacent index entries — keys >= the last entry's key fall through.
**Current enforcement:** unguarded (0)
**Lean evidence:** `sparse_index_total_coverage` theorem cannot hold given getBlock's logic.
**Risk:** Table.Get returns KeyError for keys that exist in the last block. Silent data loss.

### 4. Empty DB Flush produces garbage or panic
**Discovery:** Writing `emptyFlushSafe` required tracing the empty case through each iterator. SkipListDB returns a nil node, causing panic. SimpleDB/LinkedListDB write an entry with nil key/value.
**Current enforcement:** unguarded (0)
**Lean evidence:** `emptyFlushSafe` precondition `state.entries = []` has no corresponding guard in the Go code.
**Risk:** Crash (SkipList) or corrupted SSTable with ghost entry (Simple/LinkedList).

### 5. Iterator sentinel data leaks into output
**Discovery:** Writing `iteratorWellFormed` with the "no empty keys" constraint exposed that LinkedListIterator's Next() returns true when advancing to the tail sentinel, causing the next Key()/Value() call to return the sentinel's zero-value Item.
**Current enforcement:** unguarded (0)
**Lean evidence:** The `item.key ≠ []` clause in `iteratorWellFormed` is violated by LinkedListIterator.
**Risk:** Flush writes an extra empty key-value entry from the sentinel. SSTable contains ghost data.

## Lean Spec Summary
- Files: Spec/Types.lean, Spec/Contracts.lean, Spec.lean
- `lake build`: not attempted (no Lean toolchain installed)
- sorry count: 4 (all proofs are sorry — this is expected)
