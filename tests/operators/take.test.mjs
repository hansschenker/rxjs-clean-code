import assert from 'node:assert/strict'
import test from 'node:test'
import { EMPTY, NEVER, Observable, Subject, concat, defer, mergeMap, of, share, take as reference, throwError } from 'rxjs'
import { TestScheduler } from 'rxjs/testing'
import { take, filter, map } from '../../dist/src/index.js'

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
  assert.deepEqual(scenario(take), expected)
  assert.deepEqual(scenario(reference), expected)
}

test('take emits the first n values and completes even if the source has more values', () => {
  verify(operator => record(of(1, 2, 3, 4).pipe(operator(2))), [
    ['next', 1], ['next', 2], ['complete']
  ])
})

test('take preserves value identity and counts every next including duplicates and undefined', () => {
  for (const operator of [take, reference]) {
    const value = { reading: 10 }
    const trace = record(of(value, value, undefined, 42).pipe(operator(3)))
    assert.equal(trace[0][1], value)
    assert.equal(trace[1][1], value)
    assert.deepEqual(trace, [['next', value], ['next', value], ['next', undefined], ['complete']])
  }
})

test('take completes immediately without upstream activation for zero and negative counts', () => {
  for (const operator of [take, reference]) {
    for (const count of [0, -0, -1, -Infinity]) {
      let connections = 0
      const source$ = defer(() => { connections++; throw new Error('must not connect') })
      const output$ = source$.pipe(operator(count))
      assert.equal(output$, EMPTY)
      assert.deepEqual(record(output$), [['complete']])
      assert.equal(connections, 0)
    }
  }
})

test('take forwards empty or early source completion and preserves early source errors', () => {
  const failure = { reason: 'source failure' }
  verify(operator => [
    record(EMPTY.pipe(operator(3))),
    record(of(1, 2).pipe(operator(3))),
    record(throwError(() => failure).pipe(operator(3))),
    record(concat(of(1, 2), throwError(() => failure)).pipe(operator(3))),
    record(concat(of(1, 2), throwError(() => failure)).pipe(operator(2)))
  ], [
    [['complete']], [['next', 1], ['next', 2], ['complete']],
    [['error', failure]], [['next', 1], ['next', 2], ['error', failure]],
    [['next', 1], ['next', 2], ['complete']]
  ])
})

test('take closes a synchronous upstream subscriber immediately after the limiting next returns', () => {
  verify(operator => {
    const events = []
    const source$ = new Observable(subscriber => {
      for (let value = 0; value < 10 && !subscriber.closed; value++) {
        events.push(['produce', value])
        subscriber.next(value)
        events.push(['closed?', subscriber.closed])
      }
      subscriber.complete()
      return () => events.push(['teardown'])
    })
    const trace = record(source$.pipe(operator(3)))
    return { trace, events }
  }, {
    trace: [['next', 0], ['next', 1], ['next', 2], ['complete']],
    events: [['produce', 0], ['closed?', false], ['produce', 1], ['closed?', false],
      ['produce', 2], ['closed?', true], ['teardown']]
  })
})

test('take counts synchronous reentry without exceeding the limit and completes once', () => {
  verify(operator => {
    const source$ = new Subject()
    const trace = []
    source$.pipe(operator(3)).subscribe({
      next: value => {
        trace.push(['next', value])
        source$.next(value + 1)
      },
      complete: () => trace.push(['complete'])
    })
    source$.next(1)
    source$.next(99)
    return trace
  }, [['next', 1], ['next', 2], ['next', 3], ['complete']])
})

test('take preserves the 7.8.2 reentrant error ordering at the limiting value', () => {
  const failure = { reason: 'reentrant upstream error' }
  verify(operator => {
    const source$ = new Subject()
    const trace = []
    source$.pipe(operator(1)).subscribe({
      next: value => {
        trace.push(['next', value])
        source$.error(failure)
      },
      error: reason => trace.push(['error', reason]),
      complete: () => trace.push(['complete'])
    })
    source$.next(1)
    return trace
  }, [['next', 1], ['error', failure]])
})

test('take respects explicit cancellation during delivery of the limiting value', () => {
  verify(operator => {
    const source$ = new Subject()
    const trace = []
    const subscription = source$.pipe(operator(2)).subscribe({
      next: value => {
        trace.push(['next', value])
        if (value === 2) subscription.unsubscribe()
      },
      complete: () => trace.push(['complete'])
    })
    source$.next(1)
    source$.next(2)
    source$.next(3)
    return { trace, closed: subscription.closed }
  }, { trace: [['next', 1], ['next', 2]], closed: true })
})

test('take preserves fractional and NaN count semantics without introducing validation', () => {
  for (const operator of [take, reference]) {
    for (const [count, expected] of [[0.5, []], [2.5, [1, 2]], [NaN, []]]) {
      const source$ = new Subject()
      const trace = []
      const subscription = source$.pipe(operator(count)).subscribe({
        next: value => trace.push(value), complete: () => trace.push('complete')
      })
      for (const value of [1, 2, 3, 4]) source$.next(value)
      assert.deepEqual(trace, expected)
      assert.equal(subscription.closed, false)
      source$.complete()
      assert.deepEqual(trace, [...expected, 'complete'])
      assert.equal(subscription.closed, true)
    }
  }
})

test('take preserves Infinity and numeric-string coercion behavior', () => {
  const failure = { reason: 'source error' }
  verify(operator => [
    record(of(1, 2, 3).pipe(operator(Infinity))),
    record(concat(of(1), throwError(() => failure)).pipe(operator(Infinity))),
    record(of(1, 2, 3).pipe(operator('2')))
  ], [
    [['next', 1], ['next', 2], ['next', 3], ['complete']],
    [['next', 1], ['error', failure]],
    [['next', 1], ['next', 2], ['complete']]
  ])
})

test('take activates lazily and has independent counters per subscription', () => {
  verify(operator => {
    let connections = 0
    const source$ = defer(() => {
      const offset = ++connections * 10
      return of(offset + 1, offset + 2, offset + 3)
    })
    const configured = operator(2)
    const result$ = source$.pipe(configured)
    assert.equal(connections, 0)
    return { first: record(result$), second: record(result$),
      other: record(of(1, 2, 3).pipe(configured)), connections }
  }, {
    first: [['next', 11], ['next', 12], ['complete']],
    second: [['next', 21], ['next', 22], ['complete']],
    other: [['next', 1], ['next', 2], ['complete']], connections: 2
  })
})

test('take after share closes only its own connection while other consumers remain', () => {
  verify(operator => {
    const live$ = new Subject()
    let connections = 0
    let teardowns = 0
    const shared$ = new Observable(subscriber => {
      connections++
      live$.subscribe(subscriber)
      return () => teardowns++
    }).pipe(share())
    const first = record(shared$.pipe(operator(1)))
    const second = record(shared$.pipe(operator(3)))
    live$.next(1)
    assert.equal(teardowns, 0)
    live$.next(2)
    live$.next(3)
    live$.next(4)
    return { first, second, connections, teardowns }
  }, {
    first: [['next', 1], ['complete']],
    second: [['next', 1], ['next', 2], ['next', 3], ['complete']], connections: 1, teardowns: 1
  })
})

test('take preserves source notification time and tears down exactly at the limit', () => {
  for (const operator of [take, reference]) {
    new TestScheduler((actual, expected) => assert.deepEqual(actual, expected)).run(
      ({ cold, expectObservable, expectSubscriptions }) => {
        const source$ = cold('-a-b-c-d-|')
        const output$ = source$.pipe(operator(2))
        expectObservable(output$).toBe('-a-(b|)')
        expectSubscriptions(source$.subscriptions).toBe('^--!')
      }
    )
  }
})

test('take counts values reaching its position in a composed workflow and preserves chain cancellation', () => {
  for (const operator of [take, reference]) {
    new TestScheduler((actual, expected) => assert.deepEqual(actual, expected)).run(
      ({ cold, expectObservable, expectSubscriptions }) => {
        const source$ = cold('-a-b-c-d-e-|', { a: 1, b: 2, c: 3, d: 4, e: 5 })
        const result$ = source$.pipe(mergeMap(value => of(value)), filter(value => value % 2 === 0),
          operator(2), map(value => value * 10), mergeMap(value => of(value)))
        expectObservable(result$).toBe('---x---(y|)', { x: 20, y: 40 })
        expectSubscriptions(source$.subscriptions).toBe('^------!')
      }
    )
  }
})

test('take allows early explicit cancellation and does not terminate NEVER with a positive count', () => {
  for (const operator of [take, reference]) {
    const trace = []
    const subscription = NEVER.pipe(operator(2)).subscribe({
      next: value => trace.push(value), complete: () => trace.push('complete')
    })
    assert.equal(subscription.closed, false)
    subscription.unsubscribe()
    assert.equal(subscription.closed, true)
    assert.deepEqual(trace, [])

    new TestScheduler((actual, expected) => assert.deepEqual(actual, expected)).run(
      ({ cold, expectObservable, expectSubscriptions }) => {
        const source$ = cold('-a-b-c-d-|')
        expectObservable(source$.pipe(operator(4)), '----!').toBe('-a-b')
        expectSubscriptions(source$.subscriptions).toBe('^---!')
      }
    )
  }
})
