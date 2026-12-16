# B-02 — Derived Projections and Adjacent Pairs

Reference version: RxJS 7.8.2. This batch is complete.

| Operator | Explanation | Implementation | Status |
| --- | --- | --- | --- |
| `mapTo` | [Reviewed explanation](https://github.com/hansschenker/rxjs-explained/blob/13aca93aa999f6246ff5a7fca1f7930f01cd1199/operators/mapTo.md) | [Source](../src/operators/transformation/mapTo.ts) | Implemented and verified |
| `pluck` | [Reviewed explanation](https://github.com/hansschenker/rxjs-explained/blob/501ad34b4367780de2fce2914b45615bd8680dc2/operators/pluck.md) | [Source](../src/operators/transformation/pluck.ts) | Implemented and verified |
| `pairwise` | [Reviewed explanation](https://github.com/hansschenker/rxjs-explained/blob/9814b96b7f09a8b70136f1d3cb73c575099d4263/operators/pairwise.md) | [Source](../src/operators/accumulation/pairwise.ts) | Implemented and verified |

## mapTo

The arrival of a source value triggers the emission of a captured constant. The constant determines the output type. The local implementation delegates to the Clean Code map operator from B-01.

```typescript
export function mapTo<B>(constantValue: B): OperatorFunction<unknown, B> {
  return map(() => constantValue)
}
```

The complete implementation retains both public RxJS 7.8.2 overloads with deprecation annotations. It inherits the existing version-pinned connection adapter through map. No new scheduler, sharing, subscription mechanism or state machine is introduced.

The reviewed explanation corrects the initial source analysis to use the version's lift-based mapping implementation and distinguishes ordinary observer-handler exceptions from projection exceptions.

### Verification

- [Behavioral tests](../tests/operators/mapTo.test.mjs): seven new test cases checked against official RxJS 7.8.2 and expected notification traces.
- [Type Flow tests](../tests/operators/mapTo.types.ts): inference of constant types, explicit generic overload, missing constant and incompatible output checks.
- All 37 runtime tests passed locally, including the previous 30. Strict TypeScript checking passed.

## pluck

The arrival of a value activates a property path traversal. The selected value is forwarded, including undefined for a missing path. The extracted value's reference remains unchanged.

The local implementation uses a named `readPropertyPath` function and our local map implementation. It captures the path and rejects an empty path at configuration time. It does not read values until they arrive during subscription.

All eight historical public overloads are retained. The internal traversal uses `unknown` and a narrowly scoped bracket-access assertion. The precise overloads retain the existing type inference up to six keys and the unknown fallback for arbitrary string paths. They do not guarantee that all runtime paths resolve.

### Verification

- [Behavioral tests](../tests/operators/pluck.test.mjs): ten new cases against official RxJS 7.8.2, covering missing properties, references, getter and proxy behavior, propagation of errors, laziness, cancellation and virtual time.
- [Type Flow tests](../tests/operators/pluck.types.ts): one-to-six-level inference, unknown fallback, numeric and symbol keys, dynamically spread paths and compile-time rejection of incompatible types.
- All 47 runtime tests passed locally, including the previous 37. Strict TypeScript checking passed.

## pairwise

The arrival of a source value drives a subscription-local state machine.

```typescript
type PairwiseState<A> =
  | { readonly kind: 'empty' }
  | { readonly kind: 'ready'; readonly previousValue: A }
```

| Previous state | Input | Next state | Output |
| --- | --- | --- | --- |
| Empty | a | Ready(a) | None |
| Ready(p) | a | Ready(a) | [p, a] |

The local implementation explicitly distinguishes an empty state from a present value, even if the value is undefined. The transition updates state before forwarding the pair, so synchronous reentry uses the correct previous value. The operator introduces no sharing or scheduling policy. It retains the 7.8.2 fixed-length mutable output tuple type and the version-pinned connection adapter. The discriminated union favors explicit state invariants over minimizing allocations (one additional small state object per notification).

The reviewed explanation corrects the original report's version-specific subscriber implementation, duplicate-value behavior and description of ordinary observer callback exceptions.

### Verification

- [Behavioral tests](../tests/operators/pairwise.test.mjs): ten new cases checked against official RxJS 7.8.2 and expected behavior, including undefined, repeated values, reference identity, state isolation, reentry, terminal signals, cancellation and virtual time.
- [Type Flow tests](../tests/operators/pairwise.types.ts): fixed tuple inference, mixed types, composition with map and rejected invalid contracts.
- All 57 runtime tests passed locally, including the previous 47. Strict TypeScript checking passed.

## Batch outcome

All three operators have reviewed explanations, strongly typed implementations and independent reference-comparison tests. Both deprecated APIs (mapTo and pluck) retain their RxJS 7.8.2 public overloads. The verification establishes agreement for the tested cases; it is not a proof of full runtime equivalence.

Next batch (B-03): distinct, distinctUntilChanged and distinctUntilKeyChanged.
