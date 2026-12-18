# RxJS Clean Code

**A Functional Programming–first approach to writing clean, strongly typed and semantically expressive RxJS 7.8.2 code.**

Clean RxJS code makes the reactive mental model visible in the source code.

Inspired by Robert C. Martin's *Clean Code: A Handbook of Agile Software Craftsmanship* (2008), this independent project develops programming principles, conventions and patterns specifically for reactive computation in TypeScript.

## Manifesto

> Semantic naming reveals intention. Types reveal structure. Operators reveal behavior. Composition reveals architecture.

- Think in reactive behaviors.
- Reason with types.
- Construct through algebra.
- Express through the DSL.
- Verify the behavior independently.

The application domain can change while the reusable reactive mechanism stays the same.

## A canonical workflow

Actions can carry state transition functions as values. Their arrival drives a state machine, and each transition computes the next state.

```typescript
type Transition = (state: State) => State

const state$: Observable<State> = merge(
  transitionA$,
  transitionB$,
  transitionC$
).pipe(
  scan((state, transition) => transition(state), initialState),
  startWith(initialState),
  shareReplay({ bufferSize: 1, refCount: true })
)
```

All three sources are typed as `Observable<Transition>` and `initialState` has type `State`.

| Operation | Responsibility | Type flow |
| --- | --- | --- |
| `merge` | Coordinate transition sources | `Transition* → Transition*` (multiple inputs) |
| `scan` | Apply transitions and remember state | `Transition* → State*` |
| `startWith` | Emit initial state | `State* → State*` |
| `shareReplay` | Share execution and replay latest state | `State* → State*` |

Here `A*` means `Observable<A>`. The composition is activated by subscription. Connected subscribers share the same computation. Its lifetime is explicit through reference counting. The state machine resets after the final subscriber disconnects while its upstream execution remains active.

## Start here

- [CC-01 — Clean Code Foundations](docs/CC-01-clean-code-foundations.md)
- [Project roadmap (CC-01–CC-15)](ROADMAP.md)
- [Canonical state machine example](examples/cc-01/state-machine.ts)
- [Verification tests](examples/cc-01/state-machine.test.mjs)
- [Contributors](CONTRIBUTORS.md)

## Collaboration with RxJS Explained

The companion [rxjs-explained](https://github.com/hansschenker/rxjs-explained) project provides the semantic specifications for the clean operator implementations. We follow Intuition → Specification → Implementation → Verification.

| Operator | Explanation | Implementation |
| --- | --- | --- |
| `map` | [Value transformation](https://github.com/hansschenker/rxjs-explained/blob/5d9d23246dfa2f58e669911ec12a5c4755aa5ca6/operators/map.md) | [map.ts](src/operators/transformation/map.ts) |
| `filter` | [Value selection](https://github.com/hansschenker/rxjs-explained/blob/5d9d23246dfa2f58e669911ec12a5c4755aa5ca6/operators/filter.md) | [filter.ts](src/operators/selection/filter.ts) |
| `tap` | [Side-effect execution](https://github.com/hansschenker/rxjs-explained/blob/5d9d23246dfa2f58e669911ec12a5c4755aa5ca6/operators/tap.md) | [tap.ts](src/operators/effects/tap.ts) |
| `mapTo` | [Constant value transformation](https://github.com/hansschenker/rxjs-explained/blob/13aca93aa999f6246ff5a7fca1f7930f01cd1199/operators/mapTo.md) | [mapTo.ts](src/operators/transformation/mapTo.ts) |
| `pluck` | [Property path transformation](https://github.com/hansschenker/rxjs-explained/blob/501ad34b4367780de2fce2914b45615bd8680dc2/operators/pluck.md) | [pluck.ts](src/operators/transformation/pluck.ts) |
| `pairwise` | [Adjacent pair accumulation](https://github.com/hansschenker/rxjs-explained/blob/9814b96b7f09a8b70136f1d3cb73c575099d4263/operators/pairwise.md) | [pairwise.ts](src/operators/accumulation/pairwise.ts) |
| `distinct` | [Global uniqueness filtering](https://github.com/hansschenker/rxjs-explained/blob/68ad37ed01c6653e78fda75faac79065cc202706/operators/distinct.md) | [distinct.ts](src/operators/selection/distinct.ts) |
| `distinctUntilChanged` | [Last-emitted key change detection](https://github.com/hansschenker/rxjs-explained/blob/f9900c393a2bea09c946945d69ba5a1b083500cf/operators/distinctUntilChanged.md) | [distinctUntilChanged.ts](src/operators/selection/distinctUntilChanged.ts) |
| `distinctUntilKeyChanged` | [Property-based change detection](https://github.com/hansschenker/rxjs-explained/blob/1a8737de2f880fa04bf783ac37ed9089b14d6b98/operators/distinctUntilKeyChanged.md) | [distinctUntilKeyChanged.ts](src/operators/selection/distinctUntilKeyChanged.ts) |
| `take` | [Count-controlled lifetime](https://github.com/hansschenker/rxjs-explained/blob/c21041b330ea6a3e84e67b009d8f1e2ffe999ca8/operators/take.md) | [take.ts](src/operators/lifetime/take.ts) |
| `takeWhile` | [Predicate-controlled lifetime](https://github.com/hansschenker/rxjs-explained/blob/24c5f8412343afd890dfe9c59a876ff4e27668a9/operators/takeWhile.md) | [takeWhile.ts](src/operators/lifetime/takeWhile.ts) |
| `takeUntil` | [External lifetime control](https://github.com/hansschenker/rxjs-explained/blob/7c082ba2750440a6aeeda4a3378ddf9012e6c05a/operators/takeUntil.md) | [takeUntil.ts](src/operators/lifetime/takeUntil.ts) |

- [CC-02 operator implementation batch 1](docs/CC-02-operator-batch-01.md)
- [CC-02 operator implementation batch 2](docs/CC-02-operator-batch-02.md)
- [CC-02 operator implementation batch 3](docs/CC-02-operator-batch-03.md)
- [CC-02 operator implementation batch 4](docs/CC-02-operator-batch-04.md)
- [Typed composition example](examples/cc-02/typed-workflow.ts)
- [Behavioral verification](tests/operators/operators.test.mjs)
- [Type Flow verification](tests/operators/type-flow.ts)

### Run the tests

Requires Node.js 20 or newer and npm.

```sh
npm ci
npm test
```

## Scope

The primary focus is writing clean RxJS application code with the public RxJS 7.8.2 API. Selected library internals are also being studied in small, independently verified operator batches to reveal foundational abstractions. The experimental operator implementations use a single connection adapter pinned to the 7.8.2 internal subscription API. Any proposed internal refactoring will require explicit compatibility and behavioral verification. This is an independent educational project, not an official RxJS distribution.

## Contributors and intellectual inspiration

- **Hans Schenker** — project initiator, RxJS practitioner and co-developer of the conceptual approach.
- **ChatGPT (OpenAI GPT-6.2)** — AI research, teaching, architectural analysis, documentation and example-development collaborator.
- **Robert C. Martin** — intellectual inspiration through *Clean Code*. He is not a contributor to this repository.

See [CONTRIBUTORS.md](CONTRIBUTORS.md) for attribution. RxJS is the work of the [ReactiveX/RxJS project and its contributors](https://github.com/ReactiveX/rxjs).

**Current milestone** — CC-02, Semantic Naming (operator batches 1, 2, 3 and 4 implemented and verified).
