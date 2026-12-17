# B-03 — Uniqueness and Change Detection

Reference version: RxJS 7.8.2. This batch is complete.

| Operator | Explanation | Implementation | Status |
| --- | --- | --- | --- |
| `distinct` | [Reviewed explanation](https://github.com/hansschenker/rxjs-explained/blob/68ad37ed01c6653e78fda75faac79065cc202706/operators/distinct.md) | [Source](../src/operators/selection/distinct.ts) | Implemented and verified |
| `distinctUntilChanged` | [Reviewed explanation](https://github.com/hansschenker/rxjs-explained/blob/f9900c393a2bea09c946945d69ba5a1b083500cf/operators/distinctUntilChanged.md) | [Source](../src/operators/selection/distinctUntilChanged.ts) | Implemented and verified |
| `distinctUntilKeyChanged` | [Reviewed explanation](https://github.com/hansschenker/rxjs-explained/blob/1a8737de2f880fa04bf783ac37ed9089b14d6b98/operators/distinctUntilKeyChanged.md) | [Source](../src/operators/selection/distinctUntilKeyChanged.ts) | Implemented and verified |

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


## distinctUntilKeyChanged

The public operator specializes our own distinctUntilChanged using a typed property comparison policy. It reuses the state machine and connection mechanism without creating either anew.

```typescript
return distinctUntilChanged<A>((previousValue, currentValue) => {
  const previousProperty: A[K] = previousValue[propertyKey]
  const currentProperty: A[K] = currentValue[propertyKey]

  return compareProperties
    ? compareProperties(previousProperty, currentProperty)
    : previousProperty === currentProperty
})
```

The inherited state retains the last emitted complete source value, not a projected key. Both properties are read in order at comparison time. The first source value is emitted with no property read. This preserves observable getter effects, missing-property behavior and mutation semantics. Using the selector overload instead would cache a property key on arrival and would change these behaviors.

The implementation preserves both 7.8.2 public overloads and uses the existing KeyComparator type with TypeScript indexed access `A[K]`. Default property comparison uses strict equality and maintains the original truthiness rule for optional comparators. No additional scheduler, sharing or cancellation policy is introduced.

### Verification

- [Behavioral tests](../tests/operators/distinctUntilKeyChanged.test.mjs): 16 new cases against official RxJS 7.8.2 and expected behavior, covering property and reference identity, getter order, live property mutation versus projection, key types, nullish inputs, comparison policy, terminal notifications, callback exceptions, reentry and cancellation.
- [Type Flow tests](../tests/operators/distinctUntilKeyChanged.types.ts): source type preservation, indexed-access comparator types, optional, numeric and symbol keys, composition with map, rejected incompatible contracts.
- All 103 runtime tests passed locally, including the previous 87. Strict TypeScript checking passed.

## Batch outcome

All three operators now have reviewed explanations, clean strongly typed implementations and reference-comparison tests.

| Operator | State retained | Policy |
| --- | --- | --- |
| distinct | All seen keys in the current uniqueness interval | Set membership, optional reset signal |
| distinctUntilChanged | Last emitted selected key | Configured suppression comparator |
| distinctUntilKeyChanged | Last emitted complete value | Live property comparison, delegated to distinctUntilChanged |

Agreement is established for the tested cases rather than proved universally. The local implementations still use the shared version-pinned connection adapter (directly or through composition).

Next proposed batch (B-04): lifetime control with take, takeWhile and takeUntil. All three source files exist in the RxJS 7.8.2 operator directory and are not yet implemented in this repository. They express count-based, predicate-based and external-signal-based termination policies.
