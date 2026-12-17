import assert from 'node:assert/strict'
import test from 'node:test'
import { EMPTY, NEVER, Observable, Subject, concat, defer, distinctUntilChanged as reference, mergeMap, of, take, throwError } from 'rxjs'
import { TestScheduler } from 'rxjs/testing'
import { distinctUntilChanged, distinct } from '../../dist/src/index.js'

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
  assert.deepEqual(scenario(distinctUntilChanged), expected)
  assert.deepEqual(scenario(reference), expected)
}

test('distinctUntilChanged admits previously emitted keys again after a different key', () => {
  verify(operator => record(of(1, 1, 2, 2, 1, 1, 3, 3, 2).pipe(operator())), [
    ['next', 1], ['next', 2], ['next', 1], ['next', 3], ['next', 2], ['complete']
  ])
  assert.deepEqual(record(of(1, 1, 2, 2, 1, 1, 3, 3, 2).pipe(distinct())), [
    ['next', 1], ['next', 2], ['next', 3], ['complete']
  ])
})

test('distinctUntilChanged uses strict equality, not SameValueZero, and preserves identity', () => {
  for (const operator of [distinctUntilChanged, reference]) {
    const first = { value: 1 }
    const second = { value: 1 }
    const values = []
    of(undefined, undefined, null, null, NaN, NaN, -0, +0, first, first, second, first)
      .pipe(operator()).subscribe(value => values.push(value))
    assert.deepEqual(values, [undefined, null, NaN, NaN, -0, first, second, first])
    assert.ok(Object.is(values[4], -0))
    assert.equal(values[5], first)
    assert.equal(values[6], second)
    assert.equal(values[7], first)
  }
})

test('distinctUntilChanged compares with the last emitted key, not the last arrival', () => {
  verify(operator => {
    const comparisons = []
    const trace = record(of(0, 1, 2, 3, 4, 5).pipe(operator((previous, current) => {
      comparisons.push([previous, current])
      return Math.abs(previous - current) < 3
    })))
    return { trace, comparisons }
  }, {
    trace: [['next', 0], ['next', 3], ['complete']],
    comparisons: [[0, 1], [0, 2], [0, 3], [3, 4], [3, 5]]
  })
})

test('distinctUntilChanged supports non-equivalence comparison policies including record highs', () => {
  verify(operator => [
    record(of(30, 31, 20, 34, 33, 29, 35, 20).pipe(operator((high, current) => current <= high))),
    record(of('a', 'b', 'c').pipe(operator(() => true))),
    record(of('a', 'a', 'a').pipe(operator(() => false)))
  ], [
    [['next', 30], ['next', 31], ['next', 34], ['next', 35], ['complete']],
    [['next', 'a'], ['complete']],
    [['next', 'a'], ['next', 'a'], ['next', 'a'], ['complete']]
  ])
})

test('distinctUntilChanged evaluates every selector and emits original objects on key changes', () => {
  for (const operator of [distinctUntilChanged, reference]) {
    const first = { name: 'Foo', age: 4 }
    const second = { name: 'Bar', age: 7 }
    const third = { name: 'Foo', age: 5 }
    const fourth = { name: 'Foo', age: 6 }
    const selected = []
    const compared = []
    const values = []
    of(first, second, third, fourth).pipe(operator((previous, current) => {
      compared.push([previous, current])
      return previous === current
    }, value => {
      selected.push(value)
      return value.name
    })).subscribe(value => values.push(value))
    assert.deepEqual(selected, [first, second, third, fourth])
    assert.deepEqual(compared, [['Foo', 'Bar'], ['Bar', 'Foo'], ['Foo', 'Foo']])
    assert.equal(values.length, 3)
    assert.equal(values[0], first)
    assert.equal(values[1], second)
    assert.equal(values[2], third)
  }
})

test('distinctUntilChanged supports nullish comparator defaults at runtime and JS truthiness', () => {
  verify(operator => [
    record(of(1, 1, 2, 1).pipe(operator(null))),
    record(of({ id: 'a' }, { id: 'a' }, { id: 'b' }).pipe(operator(undefined, value => value.id))),
    record(of({ id: 'a' }, { id: 'a' }, { id: 'b' }).pipe(operator(null, value => value.id))),
    record(of(1, 2, 3).pipe(operator(() => 'truthy'))),
    record(of(1, 1, 2).pipe(operator(() => 0)))
  ], [
    [['next', 1], ['next', 2], ['next', 1], ['complete']],
    [['next', { id: 'a' }], ['next', { id: 'b' }], ['complete']],
    [['next', { id: 'a' }], ['next', { id: 'b' }], ['complete']],
    [['next', 1], ['complete']],
    [['next', 1], ['next', 1], ['next', 2], ['complete']]
  ])
})

test('distinctUntilChanged remembers the selected key rather than rereading a mutable source object', () => {
  verify(operator => {
    const source$ = new Subject()
    const reading = { key: 'a' }
    const trace = []
    source$.pipe(operator((previous, current) => previous === current, value => value.key))
      .subscribe(value => trace.push(value.key))
    source$.next(reading)
    reading.key = 'b'
    source$.next(reading)
    source$.next(reading)
    source$.complete()
    return trace
  }, ['a', 'b'])
})

test('distinctUntilChanged commits an accepted key before downstream reentry', () => {
  verify(operator => {
    const source$ = new Subject()
    const values = []
    source$.pipe(operator()).subscribe(value => {
      values.push(value)
      if (values.length === 1) source$.next(value)
      if (value === 1) source$.next(2)
    })
    source$.next(undefined)
    source$.next(1)
    source$.next(2)
    source$.complete()
    return values
  }, [undefined, 1, 2])
})

test('distinctUntilChanged reads state after selector reentry and preserves comparator reentry ordering', () => {
  verify(operator => {
    const source$ = new Subject()
    const selectorTrace = []
    source$.pipe(operator((a, b) => a === b, value => {
      if (value === 'outer') source$.next('inner')
      return 'key'
    })).subscribe(value => selectorTrace.push(value))
    source$.next('outer')
    source$.complete()

    const other$ = new Subject()
    const comparatorTrace = []
    other$.pipe(operator((previous, current) => {
      if (current === 'outer') other$.next('inner')
      return previous === current
    })).subscribe(value => comparatorTrace.push(value))
    other$.next('first')
    other$.next('outer')
    other$.next('inner')
    other$.complete()
    return { selectorTrace, comparatorTrace }
  }, { selectorTrace: ['inner'], comparatorTrace: ['first', 'inner', 'outer', 'inner'] })
})

test('distinctUntilChanged forwards empty completion, immediate and midstream errors', () => {
  const failure = { reason: 'source failed' }
  verify(operator => [
    record(EMPTY.pipe(operator())),
    record(of(1).pipe(operator())),
    record(throwError(() => failure).pipe(operator())),
    record(concat(of(1, 1), throwError(() => failure)).pipe(operator()))
  ], [
    [['complete']], [['next', 1], ['complete']], [['error', failure]],
    [['next', 1], ['error', failure]]
  ])
})

test('distinctUntilChanged forwards selector and comparator exceptions and cancels upstream', () => {
  for (const operator of [distinctUntilChanged, reference]) {
    for (const mode of ['firstSelector', 'laterSelector', 'comparator']) {
      const failure = mode === 'comparator' ? undefined : { mode }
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
      const trace = record(source$.pipe(operator((previous, current) => {
        if (mode === 'comparator') throw failure
        return previous === current
      }, value => {
        if (mode === 'firstSelector' || (mode === 'laterSelector' && value === 2)) throw failure
        return value
      })))
      assert.deepEqual(trace, mode === 'firstSelector'
        ? [['error', failure]] : [['next', 1], ['error', failure]])
      assert.deepEqual(produced, mode === 'firstSelector' ? [1, 'closed'] : [1, 2, 'closed'])
    }
  }
})

test('distinctUntilChanged activates lazily and maintains independent state across connections', () => {
  verify(operator => {
    let connections = 0
    let selections = 0
    const source$ = defer(() => { connections++; return of(1, 1, 2) })
    const configured = operator((a, b) => a === b, value => { selections++; return value })
    const result$ = source$.pipe(configured)
    assert.equal(connections, 0)
    assert.equal(selections, 0)
    const first = record(result$)
    const second = record(result$)
    const other = record(of(2).pipe(configured))
    return { first, second, other, connections, selections }
  }, {
    first: [['next', 1], ['next', 2], ['complete']],
    second: [['next', 1], ['next', 2], ['complete']],
    other: [['next', 2], ['complete']], connections: 2, selections: 7
  })
})

test('distinctUntilChanged keeps separate state for live subscribers and cancels without completion', () => {
  verify(operator => {
    const source$ = new Subject()
    const result$ = source$.pipe(operator())
    const first = record(result$)
    source$.next('a')
    const second = []
    const subscription = result$.subscribe({
      next: value => second.push(value), complete: () => second.push('complete')
    })
    source$.next('a')
    source$.next('b')
    subscription.unsubscribe()
    source$.next('a')
    source$.complete()
    return { first, second }
  }, { first: [['next', 'a'], ['next', 'b'], ['next', 'a'], ['complete']], second: ['a', 'b'] })
})

test('distinctUntilChanged propagates synchronous early cancellation after accepted values', () => {
  verify(operator => {
    const produced = []
    const source$ = new Observable(subscriber => {
      for (const value of [1, 1, 2, 2, 3]) {
        if (subscriber.closed) break
        produced.push(value)
        subscriber.next(value)
      }
      subscriber.complete()
      return () => produced.push('closed')
    })
    return { output: record(source$.pipe(operator(), take(2))), produced }
  }, { output: [['next', 1], ['next', 2], ['complete']], produced: [1, 1, 2, 'closed'] })
})

test('distinctUntilChanged preserves virtual time and cancellation through higher-order composition', () => {
  for (const operator of [distinctUntilChanged, reference]) {
    new TestScheduler((actual, expected) => assert.deepEqual(actual, expected)).run(
      ({ cold, expectObservable, expectSubscriptions }) => {
        const source$ = cold('-a-a-b-b-a-c-|')
        const output$ = source$.pipe(mergeMap(value => of(value)), operator(), mergeMap(value => of(value)), take(3))
        expectObservable(output$).toBe('-a---b---(a|)')
        expectSubscriptions(source$.subscriptions).toBe('^--------!')
      }
    )
  }
})

test('distinctUntilChanged stays silent for NEVER and supports explicit cancellation', () => {
  for (const operator of [distinctUntilChanged, reference]) {
    const trace = []
    const subscription = NEVER.pipe(operator()).subscribe({
      next: value => trace.push(value), complete: () => trace.push('complete')
    })
    assert.equal(subscription.closed, false)
    subscription.unsubscribe()
    assert.equal(subscription.closed, true)
    assert.deepEqual(trace, [])
  }
})
