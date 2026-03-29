namespace Spec

-- ════════════════════════════════════════════════════════════════════
-- Core domain types for the levels key-value store
-- ════════════════════════════════════════════════════════════════════

/-- A key-value pair. Both key and value are byte sequences.
    Design note: Go uses []byte; we model as List UInt8. -/
structure Item where
  key : List UInt8
  value : List UInt8
  deriving Repr, BEq, Inhabited

/-- Errors that the DB can return. -/
inductive DBError where
  | keyNotFound : DBError
  | inappropriateValue : DBError
  | ioError : String → DBError
  deriving Repr, BEq

-- ════════════════════════════════════════════════════════════════════
-- Ordering on byte sequences (lexicographic)
-- The Go code uses string(key) comparisons everywhere.
-- ════════════════════════════════════════════════════════════════════

/-- Lexicographic comparison on byte lists.
    This is what Go's string comparison does on []byte. -/
def byteLt : List UInt8 → List UInt8 → Bool
  | [], _ :: _ => true
  | [], [] => false
  | _ :: _, [] => false
  | a :: as, b :: bs =>
    if a < b then true
    else if a > b then false
    else byteLt as bs

def byteLe (a b : List UInt8) : Bool := a == b || byteLt a b

instance : LT (List UInt8) where
  lt a b := byteLt a b = true

instance : LE (List UInt8) where
  le a b := byteLe a b = true

-- ════════════════════════════════════════════════════════════════════
-- Iterator contract
-- DISCOVERY: Writing this type forces us to specify:
-- 1. What does the iterator yield BEFORE the first Next() call?
-- 2. When Next() returns false, what do Key()/Value() return?
-- 3. Is the range [start, limit) or [start, limit]?
-- The Go code has THREE different answers to these questions.
-- ════════════════════════════════════════════════════════════════════

/-- The semantic content of an iterator: an ordered sequence of items
    within a specified range. -/
structure IteratorSpec where
  /-- All items the iterator should yield, in order -/
  items : List Item
  /-- Items are sorted by key -/
  sorted : Bool
  /-- Start of range (inclusive) -/
  rangeStart : List UInt8
  /-- End of range — MUST specify inclusive or exclusive -/
  rangeLimit : List UInt8
  /-- Is the limit exclusive? This is the critical ambiguity.
      The Go interface says "given range" but doesn't specify.
      SimpleDB uses exclusive limit. LinkedList/SkipList use inclusive+1. -/
  limitExclusive : Bool
  deriving Repr

/-- An iterator's state at any point in time. -/
structure IteratorState where
  /-- Current position (0-indexed into the spec's items list) -/
  position : Nat
  /-- Has the iterator been exhausted? -/
  exhausted : Bool
  deriving Repr

-- ════════════════════════════════════════════════════════════════════
-- DB contract
-- ════════════════════════════════════════════════════════════════════

/-- Abstract state of a mutable key-value database.
    The store is a sorted association list (modeling the sorted order
    that all implementations maintain). -/
structure DBState where
  entries : List Item
  /-- Entries are sorted by key (invariant) -/
  sorted : Bool
  /-- No duplicate keys (invariant) -/
  noDuplicates : Bool
  deriving Repr

-- ════════════════════════════════════════════════════════════════════
-- SSTable binary format
-- DISCOVERY: Writing this structure forces us to specify:
-- 1. What is the exact binary layout?
-- 2. What offset does the sparse index point to?
-- 3. How does the reader find keys within a block?
-- The findKey function in table.go doesn't skip values of
-- non-matching entries — a binary format contract violation.
-- ════════════════════════════════════════════════════════════════════

/-- A single entry in the SSTable's binary data section.
    Format: keyLen (4 bytes LE) | key | valueLen (4 bytes LE) | value -/
structure BinaryEntry where
  keyLen : UInt32
  key : List UInt8
  valueLen : UInt32
  value : List UInt8
  deriving Repr

/-- An entry in the sparse index.
    Format: keyLen (4 bytes LE) | key | offset (4 bytes LE) -/
structure SparseIndexEntry where
  key : List UInt8
  offset : UInt32
  deriving Repr

/-- The complete SSTable format.
    Layout: [data entries...] [sparse index entries...] [sparse index offset (4 bytes LE)]
    The last 4 bytes of the file are the offset where the sparse index begins. -/
structure SSTable where
  dataEntries : List BinaryEntry
  sparseIndex : List SparseIndexEntry
  sparseIndexOffset : UInt32
  deriving Repr

end Spec
