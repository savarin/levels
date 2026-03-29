"""IES evaluation harness for levels (Go key-value store).

Read-only. Examines source code and computes IES.

Usage:
    python3 prepare.py
"""
from pathlib import Path
import re

REPO = Path("/Users/savarin/Development/go/levels")
SRC = REPO / "src"


def check_01_range_scan_bounds() -> tuple[int, str]:
    """All DB implementations use consistent range boundary semantics (exclusive upper bound)."""
    simple = (SRC / "simple_collection.go").read_text()
    linked = (SRC / "linked_collection.go").read_text()
    skip = (SRC / "skip_collection.go").read_text()

    # Structural (3): All three implementations share a single RangeScan helper
    # or use a shared range-checking function with explicit exclusive-limit semantics.
    # Detect: a shared function like `inRange(key, start, limit)` used by all impls.
    shared_range_fn = False
    for content in [simple, linked, skip]:
        if re.search(r'func\s+inRange\s*\(', content, re.DOTALL):
            shared_range_fn = True
    # Also check if all iterators use the same boundary check pattern
    all_use_exclusive = True
    # SimpleDB: key < limitString (exclusive) — check in RangeScan body
    simple_rs = re.search(r'func\s+\(db\s+SimpleDB\)\s+RangeScan\b.*?(?=\nfunc\s|\Z)', simple, re.DOTALL)
    simple_body = simple_rs.group() if simple_rs else ""
    if not re.search(r'key\s*<\s*limitString|key\s*<\s*string\(limit\)', simple_body):
        all_use_exclusive = False

    # LinkedListIterator.Next: should check key >= limit (exclusive limit)
    linked_next = re.search(r'func\s+\(iter\s+\*LinkedListIterator\)\s+Next\b.*?(?=\nfunc\s|\Z)', linked, re.DOTALL)
    linked_body = linked_next.group() if linked_next else ""
    # Current code: `string(iter.node.item.Key) > string(iter.limit)` — this is inclusive
    # Correct for exclusive would be: `>= string(iter.limit)`
    linked_exclusive = bool(re.search(r'>=\s*string\(iter\.limit\)', linked_body))

    # SkipListIterator.Next: same check
    skip_next = re.search(r'func\s+\(iter\s+\*SkipListIterator\)\s+Next\b.*?(?=\nfunc\s|\Z)', skip, re.DOTALL)
    skip_body = skip_next.group() if skip_next else ""
    skip_exclusive = bool(re.search(r'>=\s*string\(iter\.limit\)', skip_body))

    if shared_range_fn:
        return (3, "Shared range function enforces consistent exclusive-limit semantics")
    if all_use_exclusive and linked_exclusive and skip_exclusive:
        return (3, "All three iterators use >= limit check (exclusive upper bound)")

    # Validated (2): All implementations use the same comparison operator for the limit
    if linked_exclusive and skip_exclusive:
        return (2, "LinkedList and SkipList use exclusive limit check matching SimpleDB")

    # Convention (1): At least documented or commented
    has_comment = False
    for content in [simple, linked, skip]:
        if re.search(r'//.*exclusive|//.*\[start,\s*limit\)', content, re.IGNORECASE):
            has_comment = True
            break
    if has_comment:
        return (1, "Range semantics documented but not consistently enforced")

    return (0, "SimpleDB uses exclusive limit (key < limit), LinkedList/SkipList use inclusive (key > limit) — silent data divergence")


def check_02_iterator_sentinel_exclusion() -> tuple[int, str]:
    """LinkedListIterator never yields sentinel (head/tail) node data."""
    linked = (SRC / "linked_collection.go").read_text()

    # Extract LinkedListIterator.Next
    next_fn = re.search(r'func\s+\(iter\s+\*LinkedListIterator\)\s+Next\b.*?(?=\nfunc\s|\Z)', linked, re.DOTALL)
    next_body = next_fn.group() if next_fn else ""

    # Extract LinkedListIterator.Key
    key_fn = re.search(r'func\s+\(iter\s+\*LinkedListIterator\)\s+Key\b.*?(?=\nfunc\s|\Z)', linked, re.DOTALL)
    key_body = key_fn.group() if key_fn else ""

    # Structural (3): Key()/Value() check for sentinel before returning
    # e.g., `if iter.node == iter.db.head || iter.node == iter.db.tail { return nil }`
    if re.search(r'iter\.node\s*==\s*iter\.db\.(tail|head)', key_body):
        return (3, "Key() checks for sentinel nodes before returning data")

    # Validated (2): Next() prevents advancing TO the sentinel
    # The issue: Next() checks current node == tail BEFORE advancing.
    # After advancing to tail, the next Key()/Value() call reads sentinel data.
    # Fix: check AFTER advancing, or check the destination node.
    # Detect: `iter.node = iter.node.next` followed by sentinel check on new position
    advances_then_checks = bool(re.search(
        r'iter\.node\s*=\s*iter\.node\.next.*?iter\.node\s*==\s*iter\.db\.tail',
        next_body, re.DOTALL
    ))
    # Or: check destination before advancing
    checks_next_node = bool(re.search(
        r'iter\.node\.next\s*==\s*iter\.db\.tail',
        next_body, re.DOTALL
    ))
    if advances_then_checks or checks_next_node:
        return (2, "Next() validates position after advance or checks destination")

    # Convention (1): Comment about sentinel exclusion
    if re.search(r'//.*sentinel|//.*tail.*exclude|//.*skip.*head', linked, re.IGNORECASE):
        return (1, "Sentinel handling documented but not enforced in Next()")

    return (0, "Next() checks current==tail BEFORE advancing; after advancing to tail, Key()/Value() return sentinel's zero-value data")


def check_03_empty_db_flush() -> tuple[int, str]:
    """Flush on empty DB produces valid output without panic or ghost entries."""
    file_go = (SRC / "file.go").read_text()
    simple = (SRC / "simple_collection.go").read_text()
    linked = (SRC / "linked_collection.go").read_text()
    skip = (SRC / "skip_collection.go").read_text()

    # Extract Flush function
    flush_fn = re.search(r'func\s+Flush\s*\(.*?\).*?(?=\nfunc\s|\Z)', file_go, re.DOTALL)
    flush_body = flush_fn.group() if flush_fn else ""

    # Structural (3): Flush checks if the iterator is empty before entering the write loop
    # e.g., `if !iter.Next() { return nil }` or `if iter.Key() == nil { ... }`
    # Or: the iterator type makes it impossible to read from an empty iterator (typed empty state)
    has_empty_guard = bool(re.search(
        r'(if\s+!iter\.Next\(\)|if\s+iter\.Key\(\)\s*==\s*nil|if\s+len\(|isEmpty)',
        flush_body
    ))
    # Also check if all iterators handle nil-node safely (SkipList returns nil node for empty)
    skip_rs = re.search(r'func\s+\(db\s+\*SkipListDB\)\s+RangeScan\b.*?(?=\nfunc\s|\Z)', skip, re.DOTALL)
    skip_rs_body = skip_rs.group() if skip_rs else ""
    skip_nil_guard = bool(re.search(r'if\s+node\s*==\s*nil', skip_rs_body))

    if has_empty_guard and skip_nil_guard:
        return (3, "Flush guards against empty iterator and SkipList guards nil node")

    # Validated (2): Either Flush or the iterators handle the empty case
    if has_empty_guard or skip_nil_guard:
        return (2, "Partial empty-DB guard (Flush or SkipList, not both)")

    # Check for any nil/empty check in the flush loop
    any_nil_check = bool(re.search(r'if\s+(key|iter\.Key\(\))\s*==\s*nil', flush_body))
    if any_nil_check:
        return (2, "Flush checks for nil key before writing")

    # Convention (1): Comment about empty case
    if re.search(r'//.*empty|//.*no\s+entries|//.*nil\s+check', file_go, re.IGNORECASE):
        return (1, "Empty DB handling documented but not enforced")

    return (0, "Flush enters write loop unconditionally; SkipList panics (nil deref), Simple/LinkedList write ghost entry with nil key")


def check_04_flush_error_propagation() -> tuple[int, str]:
    """Flush propagates RangeScan errors instead of discarding them."""
    file_go = (SRC / "file.go").read_text()

    # Extract Flush function
    flush_fn = re.search(r'func\s+Flush\s*\(.*?\).*?(?=\nfunc\s|\Z)', file_go, re.DOTALL)
    flush_body = flush_fn.group() if flush_fn else ""

    # Structural (3): RangeScan call uses a Result type that forces error handling
    # In Go, this would be: err is checked and propagated
    # Detect: `iter, err := db.RangeScan(...)` followed by `if err != nil { return ... }`
    checks_err = bool(re.search(
        r'iter,\s*err\s*:?=\s*db\.RangeScan.*?if\s+err\s*!=\s*nil\s*\{',
        flush_body, re.DOTALL
    ))
    if checks_err:
        return (3, "RangeScan error checked and propagated before use")

    # Validated (2): Error is assigned but checked later
    assigns_err = bool(re.search(r'iter,\s*err\s*:?=\s*db\.RangeScan', flush_body))
    if assigns_err:
        return (2, "RangeScan error captured in variable (may be checked later)")

    # Convention (1): Comment acknowledging the ignored error
    if re.search(r'//.*ignore|//.*TODO.*error|//.*err', flush_body, re.IGNORECASE):
        return (1, "Error discard acknowledged in comment")

    # Unguarded (0): `iter, _ := db.RangeScan(...)` — error explicitly discarded
    discards_err = bool(re.search(r'iter,\s*_\s*:?=\s*db\.RangeScan', flush_body))
    if discards_err:
        return (0, "RangeScan error explicitly discarded with `_`; invalid iterator used without guard")

    return (0, "RangeScan error handling unclear")


def check_05_findkey_value_skip() -> tuple[int, str]:
    """Table.findKey skips value bytes of non-matching entries when scanning a block."""
    table = (SRC / "table.go").read_text()

    # Extract findKey function
    fk_fn = re.search(r'func\s+\(t\s+Table\)\s+findKey\b.*?(?=\nfunc\s|\Z)', table, re.DOTALL)
    fk_body = fk_fn.group() if fk_fn else ""

    # Extract the for-loop body within findKey (between `for {` and the matching `}`)
    # The key question: does the loop read valueLength BEFORE looping back?
    loop_match = re.search(r'for\s*\{(.*?)\n\t\}', fk_body, re.DOTALL)
    loop_body = loop_match.group(1) if loop_match else ""

    # Structural (3): Within the for loop, after reading currentKey and checking match,
    # the code reads valueLength and value bytes (or seeks past them) before the next iteration.
    # This means two binary.Read calls for uint32 within the loop (keyLength + valueLength).
    binary_reads_in_loop = len(re.findall(r'binary\.Read\(reader,\s*binary\.LittleEndian', loop_body))
    if binary_reads_in_loop >= 2:
        return (3, "findKey reads both keyLength and valueLength within scan loop — values consumed for non-matching entries")

    # Validated (2): Skips value bytes using Seek, Discard, or CopyN within the loop
    skips_in_loop = bool(re.search(
        r'(Seek|Discard|io\.CopyN|reader\.Read\(.*value)',
        loop_body
    ))
    if skips_in_loop:
        return (2, "findKey skips value bytes for non-matching entries via seek/discard")

    # Convention (1): Comment noting the skip requirement
    if re.search(r'//.*skip.*value|//.*advance.*past|//.*consume', fk_body, re.IGNORECASE):
        return (1, "Value-skipping requirement documented but not implemented")

    return (0, "findKey reads keyLen+key then loops; valueLen is read as next keyLen — binary format misalignment after first non-matching entry")


def check_06_getblock_last_entry() -> tuple[int, str]:
    """Table.getBlock returns valid block range for keys >= last sparse index entry."""
    table = (SRC / "table.go").read_text()

    # Extract getBlock function
    gb_fn = re.search(r'func\s+\(t\s+Table\)\s+getBlock\b.*?(?=\nfunc\s|\Z)', table, re.DOTALL)
    gb_body = gb_fn.group() if gb_fn else ""

    # Structural (3): getBlock handles the last-block case explicitly
    # e.g., after the loop, returns (lastEntry.offset, fileSize, true)
    # or uses a sentinel entry in sparseIndex with offset = fileEnd
    handles_last = bool(re.search(
        r'return\s+t\.sparseIndex\[len\(t\.sparseIndex\)-1\]\.offset.*true',
        gb_body, re.DOTALL
    ))
    if handles_last:
        return (3, "getBlock handles last-block case — keys >= last index entry return valid range")

    # Check if there's a second return statement with true after the for loop
    # (not the default return 0, 0, false)
    after_loop = re.search(r'\}\s*\n\s*return\s+(.*)', gb_body)
    if after_loop:
        after_return = after_loop.group(1)
        if 'true' in after_return and 'sparseIndex' in after_return:
            return (3, "getBlock returns last block range after loop exhaustion")

    # Validated (2): Get() has an explicit fallback path when getBlock returns false
    # that does a linear scan or uses findKey with the remaining range
    get_fn = re.search(r'func\s+\(t\s+Table\)\s+Get\b.*?(?=\nfunc\s|\Z)', table, re.DOTALL)
    get_body = get_fn.group() if get_fn else ""
    # Check: after `if !isOffset`, does it try another approach instead of returning KeyError?
    not_found_block = re.search(r'if\s+!isOffset\s*\{(.*?)\}', get_body, re.DOTALL)
    if not_found_block:
        block_content = not_found_block.group(1)
        if re.search(r'findKey|linear|scan|search', block_content, re.IGNORECASE):
            return (2, "Get() falls back to alternative lookup when getBlock misses")

    # Convention (1): Comment about last-block limitation
    if re.search(r'//.*last.*block|//.*TODO.*last|//.*edge.*case', gb_body, re.IGNORECASE):
        return (1, "Last-block gap documented but not fixed")

    return (0, "getBlock loop only matches key < keyEnd for adjacent entries; keys >= last index entry return (0,0,false) — silent data loss")


def check_07_table_empty_index() -> tuple[int, str]:
    """Table.RangeScan handles empty sparse index without panic."""
    table = (SRC / "table.go").read_text()

    # Extract Table.RangeScan
    rs_fn = re.search(r'func\s+\(t\s+Table\)\s+RangeScan\b.*?(?=\nfunc\s|\Z)', table, re.DOTALL)
    rs_body = rs_fn.group() if rs_fn else ""

    # Structural (3): Sparse index is guaranteed non-empty by construction
    # (Open rejects empty tables) or RangeScan checks before access
    open_fn = re.search(r'func\s+Open\b.*?(?=\nfunc\s|\Z)', table, re.DOTALL)
    open_body = open_fn.group() if open_fn else ""
    open_rejects_empty = bool(re.search(
        r'if\s+len\(sparseIndex\)\s*==\s*0.*?return\s+nil.*?err|if.*sparseIndex.*empty',
        open_body, re.DOTALL
    ))
    rs_checks_empty = bool(re.search(
        r'if\s+len\(t\.sparseIndex\)\s*==\s*0',
        rs_body
    ))
    if open_rejects_empty or rs_checks_empty:
        return (3, "Empty sparse index prevented by construction or checked before access")

    # Validated (2): Bounds check before index access
    bounds_check = bool(re.search(r'if\s+len\(t\.sparseIndex\)\s*[><=]', rs_body))
    if bounds_check:
        return (2, "RangeScan checks sparse index length before accessing")

    # Convention (1): Comment about the assumption
    if re.search(r'//.*assume.*non-empty|//.*sparse.*index.*exist', rs_body, re.IGNORECASE):
        return (1, "Non-empty index assumption documented")

    return (0, "RangeScan accesses t.sparseIndex[0] unconditionally — panics with index out of range on empty Table")


def check_08_rangescan_input_validation() -> tuple[int, str]:
    """All DB implementations validate start <= limit for RangeScan."""
    simple = (SRC / "simple_collection.go").read_text()
    linked = (SRC / "linked_collection.go").read_text()
    skip = (SRC / "skip_collection.go").read_text()

    impls_with_validation = 0

    for name, content in [("SimpleDB", simple), ("LinkedListDB", linked), ("SkipListDB", skip)]:
        rs_fn = re.search(
            r'func\s+\(db\s+[*]?' + name.replace("*", r"\*") + r'\)\s+RangeScan\b.*?(?=\nfunc\s|\Z)',
            content, re.DOTALL
        )
        if not rs_fn:
            # Try without type name specificity
            rs_fn = re.search(r'func\s+\(db\s+.*?\)\s+RangeScan\b.*?(?=\nfunc\s|\Z)', content, re.DOTALL)
        body = rs_fn.group() if rs_fn else ""
        if re.search(r'(startString\s*>\s*limitString|start.*>.*limit|ValueError)', body):
            impls_with_validation += 1

    # Structural (3): All 3 implementations validate via a shared function
    if impls_with_validation == 3:
        # Check if it's a shared function
        all_content = simple + linked + skip
        shared = bool(re.search(r'func\s+validateRange\s*\(', all_content))
        if shared:
            return (3, "Shared validateRange function used by all implementations")
        return (3, "All 3 implementations validate start <= limit")

    # Validated (2): At least 2 of 3 validate
    if impls_with_validation >= 2:
        return (2, f"{impls_with_validation}/3 implementations validate start <= limit")

    # Convention (1): Only 1 validates (SimpleDB)
    if impls_with_validation == 1:
        return (1, "Only SimpleDB validates start <= limit; LinkedList and SkipList accept invalid ranges silently")

    return (0, "No implementation validates start <= limit")


def check_09_defer_after_error() -> tuple[int, str]:
    """File handles are not deferred before error check (defer f.Close() after nil check)."""
    main_go = (SRC / "main.go").read_text()

    # Extract loadWords function
    lw_fn = re.search(r'func\s+loadWords\b.*?(?=\nfunc\s|\Z)', main_go, re.DOTALL)
    lw_body = lw_fn.group() if lw_fn else ""

    # Structural (3): Uses a helper that wraps open+defer correctly, or no defer needed
    # e.g., `func withFile(path string, fn func(f *os.File) error) error`
    if re.search(r'func\s+withFile|os\.ReadFile|ioutil\.ReadFile|bufio.*Open.*err.*defer', main_go, re.DOTALL):
        return (3, "File handling uses safe pattern (ReadFile or helper with correct defer ordering)")

    # Validated (2): defer comes AFTER the error check
    # Correct pattern: f, err := os.Open(...) \n if err != nil { return } \n defer f.Close()
    correct_order = bool(re.search(
        r'os\.Open\(.*?\)\s*\n\s*(if\s+err\s*!=\s*nil\s*\{.*?\})\s*\n\s*defer\s+f\.Close\(\)',
        lw_body, re.DOTALL
    ))
    if correct_order:
        return (2, "defer f.Close() placed after nil error check")

    # Convention (1): Comment about the ordering
    if re.search(r'//.*defer.*after.*error|//.*nil.*check.*before.*defer', lw_body, re.IGNORECASE):
        return (1, "Defer ordering issue documented")

    # Unguarded (0): defer before error check
    bad_order = bool(re.search(
        r'os\.Open\(.*?\)\s*\n\s*defer\s+.*Close\(\)\s*\n\s*(if\s+err\s*!=\s*nil)',
        lw_body, re.DOTALL
    ))
    if bad_order:
        return (0, "defer f.Close() before err != nil check — panics on failed Open (nil receiver)")

    # Check for any defer pattern
    if re.search(r'defer.*Close', lw_body):
        return (0, "defer Close() present but ordering relative to error check is suspect")

    return (0, "No proper file handle cleanup pattern found")


def check_10_offset_overflow() -> tuple[int, str]:
    """simpleWriter.Offset (uint32) overflow is guarded for data > 4GB."""
    file_go = (SRC / "file.go").read_text()

    # Structural (3): Offset is uint64 or overflow is impossible by type
    if re.search(r'Offset\s+uint64', file_go):
        return (3, "Offset uses uint64 — overflow impossible for practical file sizes")

    # Validated (2): Overflow check before incrementing
    if re.search(r'if.*Offset.*overflow|if.*Offset.*>.*max|if.*uint32', file_go):
        return (2, "Offset overflow checked at runtime")

    # Convention (1): Comment about the limitation
    if re.search(r'//.*uint32.*limit|//.*4GB|//.*overflow', file_go, re.IGNORECASE):
        return (1, "uint32 offset limitation documented")

    # Check current type
    if re.search(r'Offset\s+uint32', file_go):
        return (0, "Offset is uint32 — silently wraps at 4GB, corrupting sparse index offsets")

    return (0, "Offset type not clearly defined")


INVARIANTS = [
    ("range_scan_bounds", check_01_range_scan_bounds),
    ("sentinel_exclusion", check_02_iterator_sentinel_exclusion),
    ("empty_db_flush", check_03_empty_db_flush),
    ("flush_error_prop", check_04_flush_error_propagation),
    ("findkey_value_skip", check_05_findkey_value_skip),
    ("getblock_last_entry", check_06_getblock_last_entry),
    ("table_empty_index", check_07_table_empty_index),
    ("rangescan_validation", check_08_rangescan_input_validation),
    ("defer_after_error", check_09_defer_after_error),
    ("offset_overflow", check_10_offset_overflow),
]

LEVEL_NAMES = {3: "structural", 2: "validated", 1: "convention", 0: "unguarded"}


def main() -> None:
    results = []
    for name, check_fn in INVARIANTS:
        score, explanation = check_fn()
        results.append((name, score, explanation))

    print("=" * 78)
    print(f"{'Invariant':<28} {'Score':<6} {'Level':<12} Explanation")
    print("-" * 78)
    for name, score, explanation in results:
        level = LEVEL_NAMES[score]
        print(f"{name:<28} {score:<6} {level:<12} {explanation}")
    print("=" * 78)

    scores = [r[1] for r in results]
    n = len(scores)
    total = sum(scores)
    ies = total / (3 * n) if n > 0 else 0

    print()
    print(f"ies_score: {ies:.4f}")
    print(f"ies_numerator: {total}")
    print(f"ies_denominator: {3 * n}")
    print(f"invariant_count: {n}")
    print(f"structural_count: {sum(1 for s in scores if s == 3)}")
    print(f"validated_count: {sum(1 for s in scores if s == 2)}")
    print(f"convention_count: {sum(1 for s in scores if s == 1)}")
    print(f"unguarded_count: {sum(1 for s in scores if s == 0)}")


if __name__ == "__main__":
    main()
