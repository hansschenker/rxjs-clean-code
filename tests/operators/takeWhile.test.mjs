import assert from 'node:assert/strict'
import test from 'node:test'
import { EMPTY, NEVER, Observable, Subject, concat, defer, mergeMap, of, share, takeWhile as reference, throwError } from 'rxjs'
import { TestScheduler } from 'rxjs/testing'
import { takeWhile, filter, map, take } from '../../dist/src/index.js'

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
  assert.deepEqual(scenario(takeWhile), expected)
  assert.deepEqual(scenario(reference), expected)
}

test('takeWhile emits the accepted prefix and optionally the first rejected value', () => {
  verify(operator => [
    record(of(1, 2, 4, 1).pipe(operator(value => value < 4))),
    record(of(1, 2, 4, 1).pipe(operator(value => value < 4, false))),
    record(of(1, 2, 4, 1).pipe(operator(value => value < 4, true)))
  ], [
    [['next', 1], ['next', 2], ['complete']],
    [['next', 1], ['next', 2], ['complete']],
    [['next', 1], ['next', 2], ['next', 4], ['complete']]
  ])
})

test('takeWhile distinguishes lifetime control from ordinary filtering', () => {
  const data$ = of(1, 2, 9, 3)
  assert.deepEqual(record(data$.pipe(filter(value => value < 5))), [
    ['next', 1], ['next', 2], ['next', 3], ['complete']
  ])
  verify(operator => record(data$.pipe(operator(value => value < 5))), [
    ['next', 1], ['next', 2], ['complete']
  ])
})

test('takeWhile preserves the reference of admitted and inclusive boundary values', () => {
  for (const operator of [takeWhile, reference]) {
    const first = { value: 1 }
    const boundary = { value: 2 }
    const result = record(of(first, boundary, { value: 1 }).pipe(operator(value => value.value < 2, true)))
    assert.equal(result[0][1], first)
    assert.equal(result[1][1], boundary)
    assert.deepEqual(result[2], ['complete'])
    assert.equal(result.length, 3)
  }
})

test('takeWhile evaluates the predicate once per received next with its zero-based index', () => {
  verify(operator => {
    const calls = []
    const trace = record(of('a', 'b', 'c', 'd').pipe(operator((value, index) => {
      calls.push([value, index])
      return index < 2
    }, true)))
    return { trace, calls }
  }, {
    trace: [['next', 'a'], ['next', 'b'], ['next', 'c'], ['complete']],
    calls: [['a', 0], ['b', 1], ['c', 2]]
  })
})

test('takeWhile preserves JavaScript truthiness, Boolean constructor and runtime inclusive coercion', () => {
  verify(operator => [
    record(of(1, 2, 3, 4).pipe(operator(value => value === 3 ? null : {}))),
    record(of(1, 2, 3).pipe(operator(() => 0, true))),
    record(of('a', 'b', '', 'c').pipe(operator(Boolean))),
    record(of('a', 'b', '', 'c').pipe(operator(Boolean, true))),
    record(of(1, 2).pipe(operator(() => false, 'truthy'))),
    record(of(1, 2).pipe(operator(() => false, null)))
  ], [
    [['next', 1], ['next', 2], ['complete']],
    [['next', 1], ['complete']],
    [['next', 'a'], ['next', 'b'], ['complete']],
    [['next', 'a'], ['next', 'b'], ['next', ''], ['complete']],
    [['next', 1], ['complete']],
    [['complete']]
  ])
})

test('takeWhile forwards empty and early terminal notifications without evaluating the predicate', () => {
  const failure = { reason: 'source failure' }
  verify(operator => {
    let calls = 0
    const predicate = () => { calls++; return true }
    return {
      empty: record(EMPTY.pipe(operator(predicate))),
      immediateError: record(throwError(() => failure).pipe(operator(predicate))),
      complete: record(of(1, 2).pipe(operator(predicate))),
      error: record(concat(of(1), throwError(() => failure)).pipe(operator(predicate))),
      calls
    }
  }, {
    empty: [['complete']], immediateError: [['error', failure]],
    complete: [['next', 1], ['next', 2], ['complete']],
    error: [['next', 1], ['error', failure]], calls: 3
  })
})

test('takeWhile forwards predicate exceptions unchanged and closes a synchronous source', () => {
  const failure = { reason: 'predicate failed' }
  for (const operator of [takeWhile, reference]) {
    for (const inclusive of [false, true]) {
      const produced = []
      const source$ = new Observable(subscriber => {
        for (const value of [1, 2, 3]) {
          if (subscriber.closed) break
          produced.push(value)
          subscriber.next(value)
        }
        subscriber.complete()
        return () => produced.push('closed')
      })
      const trace = record(source$.pipe(operator(value => {
        if (value === 2) throw failure
        return true
      }, inclusive)))
      assert.deepEqual(trace, [['next', 1], ['error', failure]])
      assert.deepEqual(produced, [1, 2, 'closed'])
    }
  }
})

test('takeWhile closes synchronous work after rejection whether boundary is emitted or not', () => {
  for (const operator of [takeWhile, reference]) {
    for (const inclusive of [false, true]) {
      const produced = []
      const source$ = new Observable(subscriber => {
        for (let value = 0; value < 10 && !subscriber.closed; value++) {
          produced.push(value)
          subscriber.next(value)
        }
        return () => produced.push('closed')
      })
      const output = record(source$.pipe(operator(value => value < 2, inclusive)))
      assert.deepEqual(produced, [0, 1, 2, 'closed'])
      assert.deepEqual(output, [
        ['next', 0], ['next', 1], ...(inclusive ? [['next', 2]] : []), ['complete']
      ])
    }
  }
})

test('takeWhile advances the source index before predicate evaluation under reentry', () => {
  verify(operator => {
    const source$ = new Subject()
    const calls = []
    const trace = record(source$.pipe(operator((value, index) => {
      calls.push([value, index])
      if (value === 'outer') source$.next('inner')
      return true
    })))
    source$.next('outer')
    source$.complete()
    return { calls, trace }
  }, {
    calls: [['outer', 0], ['inner', 1]],
    trace: [['next', 'inner'], ['next', 'outer'], ['complete']]
  })
})

test('takeWhile retains 7.8.2 inclusive boundary reentry ordering rather than pre-closing the source', () => {
  verify(operator => {
    const source$ = new Subject()
    const trace = []
    const calls = []
    source$.pipe(operator((value, index) => {
      calls.push([value, index])
      return value < 3
    }, true)).subscribe({
      next: value => {
        trace.push(['next', value])
        if (value === 3) source$.next(1)
      },
      complete: () => trace.push(['complete'])
    })
    source$.next(2)
    source$.next(3)
    source$.next(2)
    return { trace, calls }
  }, {
    trace: [['next', 2], ['next', 3], ['next', 1], ['complete']],
    calls: [[2, 0], [3, 1], [1, 2]]
  })
})

test('takeWhile preserves reentrant upstream error and explicit cancellation during boundary delivery', () => {
  const failure = { reason: 'boundary error' }
  verify(operator => {
    const first$ = new Subject()
    const error = []
    first$.pipe(operator(() => false, true)).subscribe({
      next: value => { error.push(['next', value]); first$.error(failure) },
      error: reason => error.push(['error', reason]),
      complete: () => error.push(['complete'])
    })
    first$.next('boundary')
    const second$ = new Subject()
    const cancelled = []
    const subscription = second$.pipe(operator(() => false, true)).subscribe({
      next: value => { cancelled.push(['next', value]); subscription.unsubscribe() },
      complete: () => cancelled.push(['complete'])
    })
    second$.next('boundary')
    second$.next('ignored')
    return { error, cancelled }
  }, { error: [['next', 'boundary'], ['error', failure]], cancelled: [['next', 'boundary']] })
})

test('takeWhile is lazy and isolates the predicate index for each subscription', () => {
  verify(operator => {
    let connections = 0
    const calls = []
    const source$ = defer(() => { connections++; return of('a', 'b', 'c') })
    const configured = operator((value, index) => {
      calls.push(index)
      return index < 1
    })
    const result$ = source$.pipe(configured)
    assert.equal(connections, 0)
    assert.deepEqual(calls, [])
    return { first: record(result$), second: record(result$), other: record(of('x').pipe(configured)),
      connections, calls }
  }, {
    first: [['next', 'a'], ['complete']], second: [['next', 'a'], ['complete']],
    other: [['next', 'x'], ['complete']], connections: 2, calls: [0, 1, 0, 1, 0]
  })
})

test('takeWhile after share limits independent subscriber lifetimes, not the shared producer', () => {
  verify(operator => {
    const live$ = new Subject()
    let connections = 0
    let teardowns = 0
    const data$ = new Observable(subscriber => {
      connections++
      live$.subscribe(subscriber)
      return () => teardowns++
    }).pipe(share())
    const first = record(data$.pipe(operator(value => value < 2)))
    const second = record(data$.pipe(operator(value => value < 4)))
    live$.next(1)
    live$.next(2)
    assert.equal(teardowns, 0)
    live$.next(3)
    live$.next(4)
    return { first, second, connections, teardowns }
  }, {
    first: [['next', 1], ['complete']], second: [['next', 1], ['next', 2], ['next', 3], ['complete']],
    connections: 1, teardowns: 1
  })
})

test('takeWhile preserves virtual timing and boundary-driven teardown through composition', () => {
  for (const operator of [takeWhile, reference]) {
    for (const inclusive of [false, true]) {
      new TestScheduler((actual, expected) => assert.deepEqual(actual, expected)).run(
        ({ cold, expectObservable, expectSubscriptions }) => {
          const source$ = cold('-a-b-c-d-|', { a: 1, b: 2, c: 3, d: 1 })
          const output$ = source$.pipe(mergeMap(value => of(value)),
            operator(value => value < 3, inclusive), map(value => value * 10), mergeMap(value => of(value)))
          expectObservable(output$).toBe(inclusive ? '-a-b-(c|)' : '-a-b-|', { a: 10, b: 20, c: 30 })
          expectSubscriptions(source$.subscriptions).toBe('^----!')
        }
      )
    }
  }
})

test('takeWhile cancels early via local take and remains pending for NEVER', () => {
  for (const operator of [takeWhile, reference]) {
    const calls = []
    assert.deepEqual(record(of(1, 2, 3).pipe(operator(value => {
      calls.push(value)
      return true
    }), take(1))), [['next', 1], ['complete']])
    assert.deepEqual(calls, [1])
    const trace = []
    const subscription = NEVER.pipe(operator(() => true)).subscribe({
      next: value => trace.push(value), complete: () => trace.push('complete')
    })
    assert.equal(subscription.closed, false)
    subscription.unsubscribe()
    assert.equal(subscription.closed, true)
    assert.deepEqual(trace, [])
  }
})
