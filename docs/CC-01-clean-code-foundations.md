# CC-01 — Clean Code Foundations

**Reference version:** RxJS 7.8.2  
**Date:** 2026-12-16

## Intuition

Clean code is code whose meaning can be understood by reading it. In reactive computation, that meaning includes the values that flow, the events that drive computation, the operations applied to them, and the lifetime of execution.

RxJS is an embedded DSL for expressing and composing an algebra of reactive behaviors. Its intellectual foundations provide practical tools for writing comprehensible application code.

| Concept | Meaning for an RxJS user |
| --- | --- |
| Reactive | The arrival of the next value drives computation. |
| Reactive behavior | A defined response to arriving values and control signals, potentially dependent on state. |
| State machine | Incoming actions and remembered state determine state transitions. |
| Algebra | Elementary behaviors can be composed into richer behaviors and reasoned about using laws. |
| Embedded DSL | JavaScript or TypeScript expresses these compositions through RxJS functions and operators. |
| Type flow | The compiler connects and checks compatible input and output types along a composition. |

The next-value model is our pedagogical starting point. Full RxJS behavior also includes time and scheduler events, completion, errors, subscription and unsubscription. The algebraic view uses explicitly stated equivalence relations and laws where applicable. It does not assume that every reactive operation is reversible or satisfies every functional law under arbitrary effects.

## The project manifesto

> Clean RxJS code makes the reactive mental model visible in the source code.

> Semantic naming reveals intention. Types reveal structure. Operators reveal behavior. Composition reveals architecture.

Think in reactive behaviors. Reason with types. Construct through algebra. Express through the DSL. Verify independently.

## Specification — twelve principles

| Principle | Practice |
| --- | --- |
| 1. Semantic naming | Name sources, functions and workflows by their intention or responsibility. Use the dollar suffix for Observable variables. |
| 2. Explicit Type Flow | Type domain values, source Observables, important functions and output contracts. Let TypeScript infer the intermediate types. Inspect inferred types and avoid unnecessary assertions or `any`. |
| 3. Pure functions | Express domain computations as pure functions wherever possible. Isolate I/O and side effects at controlled boundaries. |
| 4. Immutability | Return the next state without mutating the previous one. |
| 5. Single responsibility | Make each function and composition reflect a coherent computational responsibility. |
| 6. Composition | Build richer behavior from small, meaningful behaviors. |
| 7. Declarative workflows | Express what should flow, how it should be transformed or coordinated, and under which policy. |
| 8. Explicit time and concurrency | Identify the temporal source or scheduler. Select flattening by intention: overlap, latest, queue or ignore while busy. |
| 9. Explicit sharing | Specify when subscribers have independent execution and when they share execution or replay. |
| 10. Explicit lifetime | Account for activation, ownership, lifetime dependencies, cancellation, completion and errors. |
| 11. Semantic organization | Let file and directory names reveal their computational responsibility. For example, `composition/` is a meaningful home for function composition and identity. |
| 12. Verification | Check type contracts, meaningful notification traces, state transitions, sharing and teardown. |

These guidelines are intentionally focused on application code. They are compatible with the RxJS 7.8.2 API and informed by Functional Programming. We do not establish a fork or change public operator semantics in CC-01.

## Canonical example — reactive state machine

### Intention

A counter has three independent action sources. Each supplies a state transition function. The counter starts at zero, applies successive transitions in arrival order and distributes the latest state to connected consumers.

The state transition function is:

```text
(State, Action) → NextState
```

Specializing the transition to a particular action yields an endomorphism:

```text
Transition = State → State
```

Functions themselves are values. They can therefore flow through an Observable, just as data and events do. This is first-order reactive computation because the values are functions, with no inner Observable to flatten.

### Semantic model

```mermaid
flowchart TD
    I["Increment transitions"] --> M[merge]
    D["Decrement transitions"] --> M
    R["Reset transitions"] --> M
    M --> S[scan]
    S --> W[startWith]
    W --> P[shareReplay]
    P --> A["Consumer A"]
    P --> B["Consumer B"]
```

| Operation | Computational responsibility | Static type flow |
| --- | --- | --- |
| `merge` | Coordination | `(Transition*, Transition*, Transition*) → Transition*` |
| `scan` | Stateful application of arriving functions | `Transition* → State*` |
| `startWith` | Initial state emission | `State* → State*` |
| `shareReplay` | Distribution and lifetime policy | `State* → State*` |

The asterisk denotes an Observable sequence. The output of each operator becomes the input of the next. The `Observable<State>` result annotation checks the final contract. Inference also depends on the typed sources, the seed and the operator signatures.

### Code

The [complete TypeScript example](../examples/cc-01/state-machine.ts) supplies the domain types, pure transitions and reusable state machine construction. Its central expression is:

```typescript
const state$: Observable<State> = merge(
  incrementTransitions$,
  decrementTransitions$,
  resetTransitions$
).pipe(
  scan(applyTransition, initialState),
  startWith(initialState),
  shareReplay({ bufferSize: 1, refCount: true })
)
```

The generic `applyTransition` function simply applies the incoming function to the remembered state. Domain knowledge lives in the individual transitions.

### Time, sharing and lifetime

- Composing the Observable describes a workflow. Subscription connects the sources and activates execution.
- No timer or scheduler is introduced here. State updates follow the actual arrival order of source notifications, synchronously or asynchronously as supplied.
- Each `scan` execution owns its accumulator. An explicit seed establishes the initial state, and `startWith` emits that state before connecting upstream.
- `shareReplay` is downstream of `scan` and `startWith`, so overlapping subscribers share the state machine and late subscribers receive the latest emitted state.
- When the reference count reaches zero during an active, nonterminated execution, upstream subscriptions close and the replay state resets. A later connection starts from the initial state. This is connection-scoped state, not durable storage.
- In RxJS 7.8.2, successful completion retains the replay buffer and completion. An error resets the shared execution for future subscribers. A source error terminates the active workflow, and completion of all merged sources completes it.
- The chosen policy suits view-scoped state. Application-wide state ownership may require a different explicit lifetime policy, to be explored in CC-09 and CC-10.
- For a live source, avoid dispatching actions from the initial-state subscriber callback before upstream is connected.

### Verification

The [reference tests](../examples/cc-01/state-machine.test.mjs) check lazy activation, ordered state transitions, the initial emission, shared computation, latest-state replay, reference-count teardown and reconnection, completion, error and immutable pure transitions. The project type-checks with strict TypeScript.

Expected trace for increment, increment, decrement, reset:

| Occurrence | Prior count | Next count |
| --- | ---: | ---: |
| Initial subscription | — | 0 |
| Increment | 0 | 1 |
| Increment | 1 | 2 |
| Decrement | 2 | 1 |
| Reset | 1 | 0 |

The combination of these operators is a minimal expression of stateful reactive application architecture. Creation of actual DOM event streams, rendering, scheduling, higher-order coordination and error recovery are intentionally separate responsibilities for later milestones.

## Revealing the underlying abstractions

| Familiar RxJS feature | Computational abstraction |
| --- | --- |
| `map` | Structure-preserving transformation in the pure mapping model |
| `scan` | State transition system |
| `pipe` | Typed function composition |
| `identity` | Neutral element of function composition |
| Transition of type `S → S` | Endomorphism |
| Composable total, pure endomorphisms of a fixed type | Monoid under composition with identity |

An Observable of transition functions applies the same general function-application pattern seen in the implementation of `pipeFromArray`. The latter reduces an array of operators during composition/application; `scan` accumulates state from source values during subscription. The common abstraction is successive application of functions.

## References

- Robert C. Martin, *Clean Code: A Handbook of Agile Software Craftsmanship* (2008).
- RxJS 7.8.2 sources: [scan](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/operators/scan.ts), [startWith](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/operators/startWith.ts), [shareReplay](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/operators/shareReplay.ts), [Observable.pipe](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/Observable.ts), [pipe and pipeFromArray](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/util/pipe.ts).
- [Project roadmap](../ROADMAP.md) and [contributors](../CONTRIBUTORS.md).

## Next milestone

CC-02 — Semantic Naming. We will develop practical rules for naming Observables, domain functions, reactive behaviors, operator parameters, composed workflows and directories.
