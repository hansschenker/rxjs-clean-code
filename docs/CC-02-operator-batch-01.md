# CC-02 — Operator implementation batch 1

**RxJS 7.8.2 · map, filter, tap**

This batch joins two complementary projects.

- [RxJS Explained](https://github.com/hansschenker/rxjs-explained) establishes the semantic understanding and behavioral specifications.
- [RxJS Clean Code](../README.md) implements the behaviors using meaningful names, typed contracts and focused functions, then verifies those implementations independently.

CC-02 uses the examples to develop the broader semantic naming guidelines. The three operator implementations are a completed first batch within that milestone.

## From explanation to implementation

| Operator | Reactive responsibility | Succinct operator type | Specification | Clean implementation |
| --- | --- | --- | --- | --- |
| `map` | Value transformation | `A* → B*` | [Explanation](https://github.com/hansschenker/rxjs-explained/blob/5d9d23246dfa2f58e669911ec12a5c4755aa5ca6/operators/map.md) | [map.ts](../src/operators/transformation/map.ts) |
| `filter` | Value selection | `A* → A*` or `A* → B*` for a type guard | [Explanation](https://github.com/hansschenker/rxjs-explained/blob/5d9d23246dfa2f58e669911ec12a5c4755aa5ca6/operators/filter.md) | [filter.ts](../src/operators/selection/filter.ts) |
| `tap` | Side-effect execution | `A* → A*` | [Explanation](https://github.com/hansschenker/rxjs-explained/blob/5d9d23246dfa2f58e669911ec12a5c4755aa5ca6/operators/tap.md) | [tap.ts](../src/operators/effects/tap.ts) |

`A*` denotes `Observable<A>`. All three explanations are pinned to the same reviewed revision. The original reports supplied by Hans included a different internal implementation of `operate`. The reviewed explanations correctly identify the 7.8.2 lift and OperatorSubscriber mechanisms. Those corrected explanations and the release source are the behavioral reference.

## Semantic source organization

```text
src/
  composition/
    identity.ts
  connection/
    operator.ts
  operators/
    transformation/map.ts
    selection/filter.ts
    effects/tap.ts
  index.ts
```

Each directory reveals a computational responsibility. `identity` is a general unary function used for the empty `tap` configuration.

The implementation uses a small [connection adapter](../src/connection/operator.ts). Its only internal RxJS imports are `operate` from `rxjs/internal/util/lift` and `createOperatorSubscriber` from `rxjs/internal/operators/OperatorSubscriber`. The adapter exposes named notification handlers and a typed source-to-destination connection. It preserves the version's subscription ownership, notification exception boundaries, synchronous cancellation and finalization ordering. The new operators implement their own behavior and do not delegate to RxJS's map, filter or tap.

This is an intentional version-specific dependency, acceptable for an educational source-level refactoring pinned to 7.8.2. It would need review before upgrading RxJS, and a complete standalone reactive runtime is outside this batch. The project creates no new classes.

## Naming makes behavior visible

| Identifier | Responsibility |
| --- | --- |
| `project` | Compute the next emitted value |
| `projectedValue` | Result of the projection |
| `predicate` | Decide whether an input passes |
| `accepted` | The result of that decision |
| `sourceIndex` | The zero-based index of received source values |
| `effects` | Configured notification and lifecycle side effects |
| `sourceTerminated` | Whether tap has begun handling a source terminal notification |
| `connectSource` | Establish a linked source-side subscription |

The `sourceIndex` increments before user code runs, including rejected inputs and reentrant notification handling. The accumulator and lifecycle flag are created inside subscription setup. All shipping overloads, including map/filter `thisArg`, filter type guards and Boolean, and tap positional callbacks, remain available. The preferred application style uses closures, typed predicates and partial TapObserver objects.

## Example

```typescript
const displayReadings$: Observable<DisplayReading> = readings$.pipe(
  filter(isValidReading),
  map(toFahrenheit),
  tap(observeReading)
)
```

See [typed-workflow.ts](../examples/cc-02/typed-workflow.ts) for complete domain types and functions. The input is a temperature reading. Filter retains valid readings, map creates a display reading, and tap observes that display reading without changing its emitted type. This is a sequential first-order composition with no scheduling or sharing added. Subscription activates the workflow. Source cancellation follows the linked lifetime and side effects run only on the relevant events.

## Verification

The [behavioral suite](../tests/operators/operators.test.mjs) compares the independent implementations with official RxJS 7.8.2 and specific expected notification traces. The [type contracts](../tests/operators/type-flow.ts) check inference, type narrowing, the legacy context overloads and incompatible callbacks.

Important obligations include:

- Subscription-local indexes, laziness, reference preservation, rejected-value handling and nested-value preservation.
- Source completion/errors, thrown values, reentrancy, cancellation of synchronous and virtual-time sources, and explicit sharing.
- All six tap hooks, source terminal events, downstream cancellation, legacy callbacks, the no-handler identity case, and exception-sensitive finalization.
- 121 exhaustively generated finite input sequences for a composed workflow, checked against independent array semantics and official RxJS.
- Purely compile-time checks of positive and negative type contracts.

In particular, the source completion/error flag is set before the corresponding tap hook. A next hook exception normally triggers unsubscribe and finalize; a subscribe hook exception occurs before intermediate subscriber creation and runs neither hook. If the unsubscribe hook throws, finalization can be interrupted. The test assertions distinguish these cases and guard against simplifications that accidentally change lifetime behavior.

Run both the original CC-01 tests and the new suite with:

```sh
npm ci
npm test
npm run typecheck
```

The 30 test cases (25 new and five from CC-01) passed locally with strict TypeScript 5.9.3 and RxJS 7.8.2. The verification covers these cases only. Full upstream test-suite parity, universal behavioral equivalence and performance parity remain unestablished.

## Reference material

- [RxJS 7.8.2 map](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/operators/map.ts)
- [RxJS 7.8.2 filter](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/operators/filter.ts)
- [RxJS 7.8.2 tap](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/operators/tap.ts)
- [RxJS 7.8.2 lift](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/util/lift.ts)
- [RxJS 7.8.2 OperatorSubscriber](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/operators/OperatorSubscriber.ts)

The reviewed operator explanations were developed through Hans Schenker, GitHub Copilot source analysis and ChatGPT review. The implementation and verification were developed in collaboration with ChatGPT. See [third-party notices](../THIRD_PARTY_NOTICES.md).
