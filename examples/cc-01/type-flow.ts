import type { Observable } from 'rxjs'
import { createCounterState } from './state-machine.js'
import type { State, Transition } from './state-machine.js'

// Compile-time contract examples. This function is never called by the tests.
export const verifyTypeFlow = (
  transitions$: Observable<Transition>,
  numbers$: Observable<number>
): Observable<State> => {
  const state$: Observable<State> = createCounterState(
    transitions$, transitions$, transitions$
  )

  // @ts-expect-error Numbers are not state transition functions.
  createCounterState(numbers$, transitions$, transitions$)

  // @ts-expect-error The result emits State objects, not numbers.
  const invalidState$: Observable<number> = state$

  void invalidState$
  return state$
}
