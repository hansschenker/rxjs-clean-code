import assert from 'node:assert/strict'
import test from 'node:test'
import { EMPTY, NEVER, Observable, Subject, concat, defer, of, pairwise as reference, take, throwError } from 'rxjs'
import { TestScheduler } from 'rxjs/testing'
import { pairwise, map } from '../../dist/src/index.js'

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
  assert.deepEqual(scenario(pairwise), expected)
  assert.deepEqual(scenario(reference), expected)
}

test('pairwise emits overlapping tuples and preserves repeated and nullish values', () => {
  verify(operator => record(of(undefined, undefined, null, 0, false, false, '').pipe(operator())), [
    ['next', [undefined, undefined]], ['next', [undefined, null]], ['next', [null, 0]],
    ['next', [0, false]], ['next', [false, false]], ['next', [false, '']], ['complete']
  ])
})

test('pairwise creates new tuples while preserving source references', () => {
  for (const operator of [pairwise, reference]) {
    const a = { label: 'a' }
    const b = { label: 'b' }
    const c = { label: 'c' }
    const pairs = []
    of(a, b, c).pipe(operator()).subscribe(pair => pairs.push(pair))
    assert.equal(pairs.length, 2)
    assert.notEqual(pairs[0], pairs[1])
    assert.equal(pairs[0][0], a)
    assert.equal(pairs[0][1], b)
    assert.equal(pairs[1][0], b)
    assert.equal(pairs[1][1], c)
  }
})

test('pairwise does not flush on empty or single-value completion and forwards errors', () => {
  const failure = { reason: 'source failure' }
  verify(operator => [
    record(EMPTY.pipe(operator())), record(of(1).pipe(operator())),
    record(throwError(() => failure).pipe(operator())),
    record(concat(of(1), throwError(() => failure)).pipe(operator())),
    record(concat(of(1, 2), throwError(() => failure)).pipe(operator()))
  ], [
    [['complete']], [['complete']], [['error', failure]],
    [['error', failure]], [['next', [1, 2]], ['error', failure]]
  ])
})

test('pairwise is lazy and resets state on each subscription, including reused operator functions', () => {
  verify(operator => {
    let connections = 0
    const source$ = defer(() => {
      const connection = ++connections
      return of(connection, connection + 10)
    })
    const configured = operator()
    const result$ = source$.pipe(configured)
    assert.equal(connections, 0)
    return {
      first: record(result$), second: record(result$),
      other: record(of(100, 200).pipe(configured)), connections
    }
  }, {
    first: [['next', [1, 11]], ['complete']], second: [['next', [2, 12]], ['complete']],
    other: [['next', [100, 200]], ['complete']], connections: 2
  })
})

test('pairwise tracks independent state for overlapping subscriptions to a live source', () => {
  verify(operator => {
    const source$ = new Subject()
    const result$ = source$.pipe(operator())
    const first = []
    const second = []
    result$.subscribe(pair => first.push(pair))
    source$.next('a')
    const secondSubscription = result$.subscribe(pair => second.push(pair))
    source$.next('b')
    source$.next('c')
    secondSubscription.unsubscribe()
    source$.next('d')
    source$.complete()
    return { first, second }
  }, { first: [['a', 'b'], ['b', 'c'], ['c', 'd']], second: [['b', 'c']] })
})

test('pairwise updates state before downstream delivery, even under recursive reentry', () => {
  verify(operator => {
    const source$ = new Subject()
    const trace = []
    source$.pipe(operator(), take(3)).subscribe({
      next: pair => {
        trace.push(['next', pair])
        source$.next('c')
      },
      complete: () => trace.push(['complete'])
    })
    source$.next('a')
    source$.next('b')
    source$.next('ignored')
    return trace
  }, [['next', ['a', 'b']], ['next', ['b', 'c']], ['next', ['c', 'c']], ['complete']])
})

test('pairwise propagates synchronous cancellation and source teardown', () => {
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
    const output = record(source$.pipe(operator(), take(2)))
    return { output, produced }
  }, { output: [['next', [0, 1]], ['next', [1, 2]], ['complete']], produced: [0, 1, 2, 'closed'] })
})

test('pairwise cancellation before a second value neither emits a pair nor completes', () => {
  verify(operator => {
    const output = []
    let closed = 0
    const live$ = new Subject()
    const source$ = new Observable(subscriber => {
      const upstream = live$.subscribe(subscriber)
      return () => { upstream.unsubscribe(); closed++ }
    })
    const subscription = source$.pipe(operator()).subscribe({
      next: pair => output.push(pair), complete: () => output.push('complete')
    })
    live$.next('a')
    subscription.unsubscribe()
    live$.next('b')
    live$.complete()
    return { output, closed }
  }, { output: [], closed: 1 })
})

test('pairwise preserves source timing and composes with typed value transformation', () => {
  for (const operator of [pairwise, reference]) {
    new TestScheduler((actual, expected) => assert.deepEqual(actual, expected)).run(
      ({ cold, expectObservable, expectSubscriptions }) => {
        const source$ = cold('-a--b-c---|', { a: 10, b: 15, c: 13 })
        const output$ = source$.pipe(operator(), map(([previous, current]) => current - previous))
        expectObservable(output$).toBe('----x-y---|', { x: 5, y: -2 })
        expectSubscriptions(source$.subscriptions).toBe('^---------!')
      }
    )
  }
})

test('pairwise neither emits nor terminates for NEVER and allows explicit cancellation', () => {
  for (const operator of [pairwise, reference]) {
    const trace = []
    const subscription = NEVER.pipe(operator()).subscribe({
      next: pair => trace.push(pair),
      error: reason => trace.push(reason),
      complete: () => trace.push('complete')
    })
    assert.equal(subscription.closed, false)
    subscription.unsubscribe()
    assert.equal(subscription.closed, true)
    assert.deepEqual(trace, [])
  }
})
