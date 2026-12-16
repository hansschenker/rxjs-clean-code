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

### Run the reference example's tests

Requires Node.js 20 or newer and npm.

```sh
npm ci
npm test
```

## Scope

The primary focus is writing clean RxJS application code with the public RxJS 7.8.2 API. Selected library internals will be studied later to reveal foundational abstractions. Any proposed internal refactoring will require explicit compatibility and behavioral verification. This is an independent educational project, not an official RxJS distribution.

## Contributors and intellectual inspiration

- **Hans Schenker** — project initiator, RxJS practitioner and co-developer of the conceptual approach.
- **ChatGPT (OpenAI GPT-6.2)** — AI research, teaching, architectural analysis, documentation and example-development collaborator.
- **Robert C. Martin** — intellectual inspiration through *Clean Code*. He is not a contributor to this repository.

See [CONTRIBUTORS.md](CONTRIBUTORS.md) for attribution. RxJS is the work of the [ReactiveX/RxJS project and its contributors](https://github.com/ReactiveX/rxjs).

**Current milestone** — CC-01, Clean Code Foundations.
