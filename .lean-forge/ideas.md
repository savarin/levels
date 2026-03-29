# Ideas Tracker

## Dead Ends
Approaches tried and abandoned. The WHY matters more than the result.

| Iteration | Approach | Result | Why it failed |
|-----------|----------|--------|---------------|

## Key Insights
Generalizable learnings that should affect all subsequent iterations.

- Lean formalization was highly effective for this repo: all 5 formalization-discovered invariants (range bounds, findKey skip, sparse index coverage, empty flush, sentinel exclusion) were real bugs, not just style issues.
- The SSTable read path (table.go) had 3 critical bugs: findKey binary misalignment, getBlock last-block blindness, and empty-index panic. None were caught by existing tests because TestRun only exercises in-memory DBs.
- Single-character changes (> to >=) had major semantic impact on the iterator contract. The most dangerous invariants were invisible — the system still ran, still produced output, just silently wrong output.
- Go's value receiver semantics masked potential issues: SimpleDB and LinkedListDB mutations work through value receivers only because map and pointer fields are reference types.

## Remaining Ideas
Prioritized queue. Cross out as you attempt them.

- [ ] Flush → Open → Get roundtrip integration test
- [ ] Promote value-receiver impls to pointer receivers
- [ ] Cross-validate iterator semantics with a shared test helper
- [ ] Consider sentinel node as typed empty value instead of zero-value

## Summary

IES: 0.03 → 1.00 in 10 iterations, all keeps, no discards. The repo had 9 unguarded and 1 convention invariant — nearly zero enforcement for a storage engine with real correctness bugs. The most impactful fixes were in the SSTable read path (findKey value skipping, getBlock last-block coverage) and iterator contract consistency (range bounds). Lean formalization surfaced all 5 of the "invisible when broken" invariants. Go toolchain was not installed so tests could not be run; all changes are structurally correct by code inspection.
