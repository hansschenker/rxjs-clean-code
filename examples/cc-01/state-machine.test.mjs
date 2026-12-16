import assert from 'node:assert/strict'
import test from 'node:test'
import { defer, EMPTY, finalize, of, Subject, throwError } from 'rxjs'
import {
  applyTransition,
  createCounterState,
  decrement,
  increment,
  initialState,
  reset
} from '../../dist/examples/cc-01/state-machine.js'

test('pure transitions compute next state without changing previous state', () => {
  const previous = Object.freeze({ count: 4 })
  assert.deepEqual(applyTransition(previous, increment), { count: 5 })
  assert.deepEqual(applyTransition(previous, decrement), { count: 3 })
  assert.deepEqual(applyTransition(previous, reset), initialState)
  assert.deepEqual(previous, { count: 4 })
})

test('the initial state and transitions follow arrival order', () => {
  const incrementTransitions$ = new Subject()
  const decrementTransitions$ = new Subject()
  const resetTransitions$ = new Subject()
  const state$ = createCounterState(
    incrementTransitions$, decrementTransitions$, resetTransitions$
  )
  const counts = []
  const subscription = state$.subscribe(state => counts.push(state.count))
  incrementTransitions$.next(increment)
  incrementTransitions$.next(increment)
  decrementTransitions$.next(decrement)
  resetTransitions$.next(reset)
  assert.deepEqual(counts, [0, 1, 2, 1, 0])
  subscription.unsubscribe()
})

test('lazy activation, shared state, replay and ref-count reset', () => {
  const transitions$ = new Subject()
  let connections = 0
  let disconnections = 0
  let applications = 0
  const countedTransitions$ = defer(() => {
    connections += 1
    return transitions$.pipe(finalize(() => { disconnections += 1 }))
  })
  const state$ = createCounterState(countedTransitions$, EMPTY, EMPTY)
  const countedIncrement = state => {
    applications += 1
    return increment(state)
  }

  assert.equal(connections, 0)
  const first = []
  const firstSubscription = state$.subscribe(state => first.push(state.count))
  transitions$.next(countedIncrement)
  const second = []
  const secondSubscription = state$.subscribe(state => second.push(state.count))
  assert.equal(connections, 1)
  assert.deepEqual(second, [1])
  transitions$.next(countedIncrement)
  assert.deepEqual(first, [0, 1, 2])
  assert.deepEqual(second, [1, 2])
  assert.equal(applications, 2)

  firstSubscription.unsubscribe()
  assert.equal(disconnections, 0)
  secondSubscription.unsubscribe()
  assert.equal(disconnections, 1)
  transitions$.next(countedIncrement)
  assert.equal(applications, 2)

  const third = []
  const thirdSubscription = state$.subscribe(state => third.push(state.count))
  assert.deepEqual(third, [0])
  assert.equal(connections, 2)
  thirdSubscription.unsubscribe()
  assert.equal(disconnections, 2)
})

test('completion retains the last state and does not reconnect', () => {
  let connections = 0
  const source$ = defer(() => {
    connections += 1
    return of(increment)
  })
  const state$ = createCounterState(source$, EMPTY, EMPTY)
  const first = []
  const second = []
  state$.subscribe({
    next: state => first.push(state.count),
    complete: () => first.push('complete')
  })
  state$.subscribe({
    next: state => second.push(state.count),
    complete: () => second.push('complete')
  })
  assert.deepEqual(first, [0, 1, 'complete'])
  assert.deepEqual(second, [1, 'complete'])
  assert.equal(connections, 1)
})

test('source error terminates execution and permits a new connection', () => {
  const failure = new Error('source failure')
  let connections = 0
  const source$ = defer(() => {
    connections += 1
    return connections === 1 ? throwError(() => failure) : of(increment)
  })
  const state$ = createCounterState(source$, EMPTY, EMPTY)
  const receivedErrors = []
  const first = []
  state$.subscribe({
    next: state => first.push(state.count),
    error: error => receivedErrors.push(error)
  })
  assert.deepEqual(first, [0])
  assert.deepEqual(receivedErrors, [failure])

  const second = []
  state$.subscribe(state => second.push(state.count))
  assert.deepEqual(second, [0, 1])
  assert.equal(connections, 2)
})
