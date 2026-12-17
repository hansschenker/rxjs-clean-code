# B-03 — Uniqueness and Change Detection

Reference version: RxJS 7.8.2. This batch is in progress.

| Operator | Explanation | Implementation | Status |
| --- | --- | --- | --- |
| `distinct` | [Reviewed explanation](https://github.com/hansschenker/rxjs-explained/blob/68ad37ed01c6653e78fda75faac79065cc202706/operators/distinct.md) | [Source](../src/operators/selection/distinct.ts) | Implemented and verified |
| `distinctUntilChanged` | [Reviewed explanation](https://github.com/hansschenker/rxjs-explained/blob/f9900c393a2bea09c946945d69ba5a1b083500cf/operators/distinctUntilChanged.md) | [Source](../src/operators/selection/distinctUntilChanged.ts) | Implemented and verified |
| `distinctUntilKeyChanged` | Awaiting supplied explanation | Planned | Pending |

## distinct

A stateful selection operator with an optional control input. Each data next selects a key; membership in the remembered set determines whether the original value is emitted. Each control next clears the set.

| Signal | State transition | Action policy |
| --- | --- | --- |
| Data next with unseen key | Add key | Emit original value |
| Data next with seen key | Retain set | None |
| Reset next | Clear set | None |
| Reset complete | Retain set | Close only reset connection |
| Data complete or either error | Terminate | Forward terminal notification and close owned connections |

The implementation explicitly types the remembered set as `Set<A | K>`. It names the configuration by responsibility (`selectKey`, `resetSignal`) and uses `ObservableInput<unknown>` because reset values are not examined. It retains native Set equality and source references, source-first connection order, and the existing linked-subscriber adapter. Public from performs the reset-input conversion without introducing a scheduler. Both owned connections belong to the downstream lifetime. No sharing is introduced.

The original source can attempt to subscribe to the reset input after a synchronous source has already terminated, with an already-closed subscriber. The local implementation deliberately preserves that observable side-effect ordering. It also commits each new key before forwarding the value; reentrant data and reset signals observe the committed state.

### Verification

- [Behavioral tests](../tests/operators/distinct.test.mjs): 14 new cases checked against official RxJS 7.8.2 and explicit expected traces. These cover key identity, selector calls, resets, reentry, lifecycle, synchronous connection order, input conversion, virtual time and cancellation.
- [Type Flow tests](../tests/operators/distinct.types.ts): preserved source type, key inference, composition with map, accepted and rejected reset inputs.
- All 71 runtime tests passed locally, including the previous 57. Strict TypeScript checking passed.


## distinctUntilChanged

This stateful selector remembers only the last emitted key. A selector is applied to every source value; a comparison policy determines whether to suppress the current value or admit it and update state.

```typescript
type ChangeState<K> =
  | { readonly kind: 'empty' }
  | { readonly kind: 'ready'; readonly lastEmittedKey: K }
```

| State | Data next | Next state | Output |
| --- | --- | --- | --- |
| Empty | First successfully selected key k | Ready(k) | Original value |
| Ready(p) | Comparator(p, k) true | Ready(p) | None |
| Ready(p) | Comparator(p, k) false | Ready(k) | Original value |

The local implementation distinguishes an absent key from an actual undefined key. Its default selector reuses our composition/identity function, and the generic default comparator uses strict equality. It preserves both public overloads, nullish runtime comparator defaults, and the source type. Named KeyComparator and KeySelector type aliases clarify configuration responsibilities. The identity assertion is confined to the default-selector boundary. The explicit state union allocates a small state object per accepted value; suppressed values leave the state unchanged.

The supplied explanation was corrected: Foo, Bar, Foo emits all three values because comparison is against the last emitted key. The original 7.8.2 signatures also have a contextual inference limitation in TypeScript 5.9.3: inline comparator arguments can be inferred as unknown when the selector follows them. Explicit type arguments or a typed comparator make the key contract visible. The original two-argument overload does not accept a nullish comparator under strict checking even though runtime uses strict equality for null or undefined.

### Verification

- [Behavioral tests](../tests/operators/distinctUntilChanged.test.mjs): 16 new cases against official RxJS 7.8.2 and independent expected behavior, including recurring keys, strict equality, custom suppression policies, object mutation, state commit before output, reentrant callbacks, errors, cancellation and time.
- [Type Flow tests](../tests/operators/distinctUntilChanged.types.ts): preserved source type, explicit key contracts, composition with map, original contextual inference and strict overload limitations, and rejected incompatible types.
- All 87 runtime tests passed locally, including the previous 71. Strict TypeScript checking passed.

Agreement is established for the tested cases. The batch will be marked complete after distinctUntilKeyChanged is implemented and verified.
