# B-04 — Lifetime Control

Reference version: RxJS 7.8.2. This batch is complete.

| Operator | Explanation | Implementation | Status |
| --- | --- | --- | --- |
| `take` | [Reviewed explanation](https://github.com/hansschenker/rxjs-explained/blob/c21041b330ea6a3e84e67b009d8f1e2ffe999ca8/operators/take.md) | [Source](../src/operators/lifetime/take.ts) | Implemented and verified |
| `takeWhile` | [Reviewed explanation](https://github.com/hansschenker/rxjs-explained/blob/24c5f8412343afd890dfe9c59a876ff4e27668a9/operators/takeWhile.md) | [Source](../src/operators/lifetime/takeWhile.ts) | Implemented and verified |
| `takeUntil` | [Reviewed explanation](https://github.com/hansschenker/rxjs-explained/blob/7c082ba2750440a6aeeda4a3378ddf9012e6c05a/operators/takeUntil.md) | [Source](../src/operators/lifetime/takeUntil.ts) | Implemented and verified |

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


## takeWhile

A predicate-controlled lifetime policy. Each data next advances the source index, evaluates the continuation predicate, and decides separately whether to deliver the original value and whether to terminate. The first rejected value normally ends the active connection. An optional inclusive flag allows it to be delivered first.

| Predicate result | Include boundary | Action policy |
| --- | --- | --- |
| Truthy | Either | Emit current value, continue |
| Falsy | false | Complete without emitting the boundary |
| Falsy | true | Emit boundary, then complete if still active |

The implementation names the configuration `shouldContinue` and `includeBoundaryValue`, with subscription-local `sourceIndex`. It reuses the shared connection adapter and named Predicate and TypeGuard types from filter. All six overloads are preserved, including guard and Boolean constructor narrowing for exclusive mode and source type preservation for inclusive mode. TypeScript 5.9.3 can infer type predicates even from some unannotated simple expressions; an explicit boolean return annotation preserves the general predicate contract.

The review clarifies that exclusive completion occurs at the rejected notification's time. It also preserves the 7.8.2 reentry limitation: the inclusive boundary is forwarded before completion, so a reentrant next can still be delivered during that interval. Reentrant error or explicit cancellation can terminate instead. The operator's index is advanced before predicate evaluation. No new schedule or sharing policy is introduced.

### Verification

- [Behavioral tests](../tests/operators/takeWhile.test.mjs): 15 new cases against official RxJS 7.8.2 and independent expected behavior, covering boundary inclusion, comparison with filter, identity, zero-based indices, truthiness, predicate exceptions, reentry, terminal signals, cancellation, sharing, virtual timing and composition with local take.
- [Type Flow tests](../tests/operators/takeWhile.types.ts): exact source-preserving and narrowed types, inferred and explicit guards, Boolean constructor overloads, inclusive output, indices, composition and rejected invalid arguments.
- All 133 runtime tests passed locally, including the previous 118. Strict TypeScript checking passed.


## takeUntil

An external lifetime-control policy. The Data Observable supplies the original output values. The Control Observable determines whether the result must terminate.

| Signal | Action policy |
| --- | --- |
| Data next | Emit original value |
| Control next | Complete result and close owned connections |
| Control complete | Close only the control connection; keep data active |
| Control error | Error result and close owned connections |
| Data complete/error | Forward terminal signal and close owned connections |
| Unsubscribe | Close owned connections without completion |

The clean implementation names the configuration `stopSignal`, uses `ObservableInput<unknown>` because control payloads are irrelevant, and explicitly names `data$` and `control$`. The public from conversion delegates to innerFrom without a scheduler. The control connection is established via the existing linked-subscriber adapter before any data activation. A synchronous control next or error can prevent the data subscription altogether. Control completion without next does not prevent data activation.

The data source is subscribed directly to the destination subscriber as in 7.8.2, preserving subscriber identity and lifetime ownership without adding an intermediate subscriber. No additional operator-local data state or sharing is introduced. This control-first ordering contrasts with distinct's data-first reset control. The role and activation order are governed by the operator's intention.

### Verification

- [Behavioral tests](../tests/operators/takeUntil.test.mjs): 17 new cases compared with official RxJS 7.8.2 and explicit expectations, including control-first activation, ignored control completion, all termination paths, direct subscriber identity, synchronous cancellation, input conversion, independent and shared execution, virtual time and same-frame ordering.
- [Type Flow tests](../tests/operators/takeUntil.types.ts): preserved data type, compatible control inputs, explicit generics, composition with map and rejected invalid inputs.
- All 150 runtime tests passed locally, including the previous 133. Strict TypeScript checking passed.

## Batch outcome

One responsibility, three termination policies:

| Operator | Termination policy | Trigger and state |
| --- | --- | --- |
| take | Fixed cardinality | Data arrival; count |
| takeWhile | Continuation condition | Data arrival; predicate and source index |
| takeUntil | External lifetime control | Separate control next; connection lifecycle |

The three reviewed explanations and their implementations agree with the tested behavior of RxJS 7.8.2. This includes the original synchronous reentry limitations of take and takeWhile rather than changing the release's semantics during a Clean Code refactor. All continue to use the shared version-pinned subscription machinery.

Next proposed batch (B-05): skip, skipWhile and skipUntil. All three source files exist in RxJS 7.8.2 and are not yet implemented locally. The common responsibility is admission control, with count-based, predicate-based and external-signal-based gating policies.
