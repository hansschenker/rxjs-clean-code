# B-03 — Uniqueness and Change Detection

Reference version: RxJS 7.8.2. This batch is in progress.

| Operator | Explanation | Implementation | Status |
| --- | --- | --- | --- |
| `distinct` | [Reviewed explanation](https://github.com/hansschenker/rxjs-explained/blob/68ad37ed01c6653e78fda75faac79065cc202706/operators/distinct.md) | [Source](../src/operators/selection/distinct.ts) | Implemented and verified |
| `distinctUntilChanged` | Awaiting supplied explanation | Planned | Pending |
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

Agreement is established for the tested cases. The batch will be marked complete after the remaining two operators are implemented and verified.
