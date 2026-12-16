import { merge, scan, shareReplay, startWith } from 'rxjs'
import type { Observable } from 'rxjs'

export type State = Readonly<{ count: number }>

export type StateTransition<S> = (state: S) => S
export type Transition = StateTransition<State>

export const initialState: State = { count: 0 }

export const increment: Transition = state => ({ count: state.count + 1 })
export const decrement: Transition = state => ({ count: state.count - 1 })
export const reset: Transition = () => initialState

export const applyTransition = <S>(
  state: S,
  transition: StateTransition<S>
): S => transition(state)

export const createCounterState = (
  incrementTransitions$: Observable<Transition>,
  decrementTransitions$: Observable<Transition>,
  resetTransitions$: Observable<Transition>
): Observable<State> => {
  const state$: Observable<State> = merge(
    incrementTransitions$,
    decrementTransitions$,
    resetTransitions$
  ).pipe(
    scan(applyTransition, initialState),
    startWith(initialState),
    shareReplay({ bufferSize: 1, refCount: true })
  )

  return state$
}
