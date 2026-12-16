import assert from 'node:assert/strict'
import test from 'node:test'
import { EMPTY, Observable, Subject, concat, defer, mapTo as reference, mergeMap, of, take, throwError } from 'rxjs'
import { TestScheduler } from 'rxjs/testing'
import { mapTo } from '../../dist/src/index.js'

const record = source$ => {
  const trace = []
  source$.subscribe({
    next: value => trace.push(['next', value]),
    error: reason => trace.push(['error', reason]),
    complete: () => trace.push(['complete'])
  })
  return trace
}

const verify = (scenario, expected) => {
  assert.deepEqual(scenario(mapTo), expected)
  assert.deepEqual(scenario(reference), expected)
}

test('mapTo substitutes one constant per next, including falsy constants', () => {
  for (const constantValue of ['x', 0, false, null, undefined, '', NaN]) {
    verify(operator => record(of(1, 2, 3).pipe(operator(constantValue))),
      [['next', constantValue], ['next', constantValue], ['next', constantValue], ['complete']])
  }
})

test('mapTo preserves object and nested Observable identity without connecting them', () => {
  const inner$ = defer(() => { throw new Error('inner Observable must remain unconnected') })
  const constantValue = { inner$ }
  for (const operator of [mapTo, reference]) {
    const trace = record(of(1, 2).pipe(operator(constantValue)))
    assert.equal(trace[0][1], constantValue)
    assert.equal(trace[1][1], constantValue)
    assert.equal(trace[0][1].inner$, inner$)
    assert.equal(record(of(1).pipe(operator(inner$)))[0][1], inner$)
  }
})

test('mapTo forwards source completion and arbitrary source errors', () => {
  const error = { failure: 'upstream' }
  verify(operator => [
    record(EMPTY.pipe(operator('x'))),
    record(throwError(() => error).pipe(operator('x'))),
    record(concat(of(1), throwError(() => error)).pipe(operator('x')))
  ], [[['complete']], [['error', error]], [['next', 'x'], ['error', error]]])
})

test('mapTo is lazy, shares the constant reference but creates independent connections', () => {
  verify(operator => {
    let connections = 0
    const constantValue = { tag: 'fixed' }
    const source$ = defer(() => { connections++; return of(0, 1) })
    const result$ = source$.pipe(operator(constantValue))
    assert.equal(connections, 0)
    const first = record(result$)
    const second = record(result$)
    assert.equal(first[0][1], second[0][1])
    return connections
  }, 2)
})

test('mapTo stops synchronous source work on downstream cancellation', () => {
  verify(operator => {
    const produced = []
    const source$ = new Observable(subscriber => {
      for (let value = 0; value < 10 && !subscriber.closed; value++) {
        produced.push(value)
        subscriber.next(value)
      }
      subscriber.complete()
      return () => produced.push('closed')
    })
    return { produced, output: record(source$.pipe(operator('x'), take(3))) }
  }, { produced: [0, 1, 2, 'closed'], output: [['next', 'x'], ['next', 'x'], ['next', 'x'], ['complete']] })
})

test('mapTo manual cancellation closes a live source without emitting completion', () => {
  verify(operator => {
    const source$ = new Subject()
    const trace = []
    const subscription = source$.pipe(operator('x')).subscribe({
      next: value => trace.push(value), complete: () => trace.push('complete')
    })
    source$.next(1)
    subscription.unsubscribe()
    source$.next(2)
    source$.complete()
    return trace
  }, ['x'])
})

test('mapTo preserves virtual timing, chains constants and composes with flattening', () => {
  for (const operator of [mapTo, reference]) {
    new TestScheduler((actual, expected) => assert.deepEqual(actual, expected)).run(
      ({ cold, expectObservable, expectSubscriptions }) => {
        const source$ = cold('-a-b-c-|', { a: 1, b: 2, c: 3 })
        const result$ = source$.pipe(operator(0), operator('x'), mergeMap(value => of(value)))
        expectObservable(result$).toBe('-x-x-x-|')
        expectSubscriptions(source$.subscriptions).toBe('^------!')
      }
    )
  }
})
