# B-02 — Derived Projections and Adjacent Pairs

Reference version: RxJS 7.8.2. This batch is in progress.

| Operator | Explanation | Implementation | Status |
| --- | --- | --- | --- |
| `mapTo` | [Reviewed explanation](https://github.com/hansschenker/rxjs-explained/blob/13aca93aa999f6246ff5a7fca1f7930f01cd1199/operators/mapTo.md) | [Source](../src/operators/transformation/mapTo.ts) | Implemented and verified |
| `pluck` | Awaiting supplied explanation | Planned | Pending |
| `pairwise` | Awaiting supplied explanation | Planned | Pending |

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

The batch will be marked complete when all three reviewed explanations, implementations and tests have been committed and verified. The verification establishes agreement on the tested cases.
