# B-04 — Lifetime Control

Reference version: RxJS 7.8.2. This batch is in progress.

| Operator | Explanation | Implementation | Status |
| --- | --- | --- | --- |
| `take` | [Reviewed explanation](https://github.com/hansschenker/rxjs-explained/blob/c21041b330ea6a3e84e67b009d8f1e2ffe999ca8/operators/take.md) | [Source](../src/operators/lifetime/take.ts) | Implemented and verified |
| `takeWhile` | Awaiting supplied explanation | Planned | Pending |
| `takeUntil` | Awaiting supplied explanation | Planned | Pending |

## take

A count-controlled lifetime policy. For a positive integer count, the arrival of a source value increments the subscription-local counter. The first n values flow through unchanged and the output completes when the limiting value has been delivered, unless it terminates during that delivery.

| Signal | State transition | Action policy |
| --- | --- | --- |
| Data next below the limit | Increment received count | Emit original value |
| Data next at the limit | Increment received count | Emit original value, then complete if still active |
| Early source complete or error | Terminate | Forward terminal notification and close owned connection |
| Downstream unsubscribe | Terminate | Close owned connection without completion |

A non-positive count takes the EMPTY fast path, without ever connecting upstream. The implementation names the configuration `maximumCount` and state `receivedCount`; it uses the existing linked-subscriber adapter and belongs under the lifetime responsibility. It reads the counter again after downstream delivery so synchronous reentry cannot exceed the limit. No independent scheduling or sharing is introduced.

The release's fractional, NaN, Infinity and numeric-string comparison behavior is retained. In particular, a positive fractional count emits its integer prefix but does not independently complete, and NaN emits nothing without independently completing. The original recursive error-ordering limitation is preserved rather than silently fixed: during the last admitted next, reentrant upstream error or explicit cancellation can terminate the chain before take completes it. The reference test suite has a related skipped regression case.

### Verification

- [Behavioral tests](../tests/operators/take.test.mjs): 15 new cases compared with official RxJS 7.8.2 and explicit expected behavior, covering count boundaries, non-activation, synchronous and reentrant delivery, reference identity, source terminal signals, early cancellation, sharing, virtual time and composition.
- [Type Flow tests](../tests/operators/take.types.ts): source-preserving inference, mixed types, explicit generics, composition, the zero-count API and rejected argument types.
- All 118 runtime tests passed locally, including the previous 103. Strict TypeScript checking passed.

Agreement is established for the tested cases. The batch will be marked complete after takeWhile and takeUntil are implemented and verified.
