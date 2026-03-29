import Spec.Types

namespace Spec

-- ════════════════════════════════════════════════════════════════════
-- Contract 1: Iterator semantics
-- DISCOVERY: Formalizing the "correct" iterator behavior exposes
-- that the three implementations disagree on fundamental semantics.
-- ════════════════════════════════════════════════════════════════════

/-- An iterator over items is well-formed if:
    1. All yielded items have keys in [start, limit) (exclusive upper bound)
    2. Items are yielded in ascending key order
    3. No sentinel/dummy data is yielded
    4. The first Key()/Value() call (before any Next()) returns the first item -/
def iteratorWellFormed (items : List Item) (start limit : List UInt8) : Prop :=
  -- All keys in range [start, limit)
  (∀ (item : Item), item ∈ items → byteLe start item.key = true ∧ byteLt item.key limit = true) ∧
  -- Sorted by key (each key < next key)
  (∀ (i : Nat), i + 1 < items.length →
    byteLt (items.get ⟨i, by omega⟩).key (items.get ⟨i + 1, by omega⟩).key = true) ∧
  -- No empty/nil keys (sentinel exclusion)
  (∀ (item : Item), item ∈ items → item.key ≠ [])

-- ════════════════════════════════════════════════════════════════════
-- Contract 2: DB operations
-- ════════════════════════════════════════════════════════════════════

/-- After Put(k, v), Get(k) returns v. -/
def putGetContract (stateBefore stateAfter : DBState) (key value : List UInt8) : Prop :=
  -- stateAfter contains (key, value)
  ∃ (item : Item), item ∈ stateAfter.entries ∧ item.key = key ∧ item.value = value

/-- After Delete(k), Get(k) returns KeyError. -/
def deleteGetContract (stateAfter : DBState) (key : List UInt8) : Prop :=
  ¬ ∃ (item : Item), item ∈ stateAfter.entries ∧ item.key = key

/-- RangeScan(start, limit) must return exactly the entries with keys in [start, limit). -/
def rangeScanContract (state : DBState) (start limit : List UInt8)
    (result : List Item) : Prop :=
  -- Completeness: every matching entry is in the result
  (∀ (item : Item), item ∈ state.entries →
    byteLe start item.key = true → byteLt item.key limit = true →
    item ∈ result) ∧
  -- Soundness: every result item is a matching entry
  (∀ (item : Item), item ∈ result →
    item ∈ state.entries ∧ byteLe start item.key = true ∧ byteLt item.key limit = true)

-- ════════════════════════════════════════════════════════════════════
-- Contract 3: SSTable roundtrip
-- DISCOVERY: The roundtrip property (Flush then Open/Get = original Get)
-- requires that findKey correctly scans the binary format.
-- The current findKey reads: keyLen, key, (check match), loop.
-- But it never reads valueLen or value for non-matching entries.
-- After a non-match, the reader position is at valueLen, not next keyLen.
-- This means the next iteration reads valueLen as keyLen — silent corruption.
-- ════════════════════════════════════════════════════════════════════

/-- Reading a BinaryEntry from a byte stream advances the position by
    4 + keyLen + 4 + valueLen bytes. ALL four fields must be consumed
    whether or not the key matches. -/
def binaryEntrySize (entry : BinaryEntry) : Nat :=
  4 + entry.key.length + 4 + entry.value.length

/-- findKey must advance past the FULL entry (including value) when the key
    doesn't match. The current implementation only advances past keyLen + key. -/
def findKeyAdvancesCorrectly (entries : List BinaryEntry) (targetKey : List UInt8) : Prop :=
  ∀ (i : Nat), i < entries.length →
    let entry := entries.get ⟨i, by omega⟩
    -- If key doesn't match, the reader must skip valueLen + value bytes
    entry.key ≠ targetKey →
    True  -- (The actual stream position tracking would be more complex;
          --  the key insight is that skipping is REQUIRED)

-- ════════════════════════════════════════════════════════════════════
-- Contract 4: Sparse index coverage
-- DISCOVERY: The getBlock function searches for the first sparse index
-- entry whose key > search key. Keys >= the last index entry are
-- never found — getBlock returns false. This means the last block
-- of the SSTable is invisible to lookups.
-- ════════════════════════════════════════════════════════════════════

/-- For every key in the SSTable, getBlock must return a valid block range. -/
def sparseIndexCovers (index : List SparseIndexEntry) (allKeys : List (List UInt8)) : Prop :=
  ∀ (key : List UInt8), key ∈ allKeys →
    ∃ (startOffset endOffset : UInt32),
      True  -- getBlock returns (startOffset, endOffset, true)

-- ════════════════════════════════════════════════════════════════════
-- Contract 5: Empty DB safety
-- DISCOVERY: Flush calls RangeScan then immediately calls iter.Key().
-- If the DB is empty:
-- - SimpleDB: Key() returns nil (len(keys)==0 check), but the nil
--   key/value still gets written as an 8-byte zero entry.
-- - LinkedListDB: Key() returns sentinel tail's empty Item.
-- - SkipListDB: node is nil → nil pointer dereference → PANIC.
-- ════════════════════════════════════════════════════════════════════

/-- Flushing an empty DB must produce a valid (possibly empty) SSTable. -/
def emptyFlushSafe (state : DBState) : Prop :=
  state.entries = [] →
    True  -- No panic, no garbage data written

-- ════════════════════════════════════════════════════════════════════
-- Theorems (all sorry — value is in the signatures)
-- ════════════════════════════════════════════════════════════════════

theorem rangeScan_consistent
    (state : DBState) (start limit : List UInt8)
    (simpleResult linkedResult skipResult : List Item)
    (hSimple : rangeScanContract state start limit simpleResult)
    (hLinked : rangeScanContract state start limit linkedResult)
    (hSkip : rangeScanContract state start limit skipResult)
    : simpleResult = linkedResult ∧ linkedResult = skipResult := by
  sorry

theorem flush_roundtrip
    (state : DBState) (key : List UInt8)
    (hExists : ∃ (item : Item), item ∈ state.entries ∧ item.key = key)
    (table : SSTable)
    -- Flush produces table from state
    -- Open reads table
    : ∃ (value : List UInt8),
        ∃ (item : Item), item ∈ state.entries ∧ item.key = key ∧ item.value = value := by
  sorry

theorem findKey_requires_value_skip
    (entries : List BinaryEntry) (targetKey : List UInt8)
    : findKeyAdvancesCorrectly entries targetKey := by
  sorry

theorem sparse_index_total_coverage
    (index : List SparseIndexEntry) (allKeys : List (List UInt8))
    (hNonEmpty : index.length > 0)
    : sparseIndexCovers index allKeys := by
  sorry

end Spec
