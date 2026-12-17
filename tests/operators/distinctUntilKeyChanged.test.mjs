import assert from 'node:assert/strict'
import test from 'node:test'
import { EMPTY, NEVER, Observable, Subject, concat, defer, distinctUntilKeyChanged as reference, mergeMap, of, take, throwError } from 'rxjs'
import { TestScheduler } from 'rxjs/testing'
import { distinctUntilKeyChanged, distinctUntilChanged, map } from '../../dist/src/index.js'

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
  assert.deepEqual(scenario(distinctUntilKeyChanged), expected)
  assert.deepEqual(scenario(reference), expected)
}

test('distinctUntilKeyChanged compares against last accepted objects and preserves identity', () => {
  for (const operator of [distinctUntilKeyChanged, reference]) {
    const first = { name: 'Foo', age: 4 }
    const second = { name: 'Bar', age: 7 }
    const third = { name: 'Foo', age: 5 }
    const fourth = { name: 'Foo', age: 6 }
    const values = []
    of(first, second, third, fourth).pipe(operator('name')).subscribe(value => values.push(value))
    assert.equal(values.length, 3)
    assert.equal(values[0], first)
    assert.equal(values[1], second)
    assert.equal(values[2], third)
  }
})

test('distinctUntilKeyChanged applies strict property equality, including NaN, signed zero and identity', () => {
  for (const operator of [distinctUntilKeyChanged, reference]) {
    const a = { label: 'a' }
    const b = { label: 'a' }
    const values = []
    of(undefined, undefined, null, null, NaN, NaN, -0, +0, a, a, b)
      .pipe(map(key => ({ key })), operator('key')).subscribe(value => values.push(value.key))
    assert.deepEqual(values, [undefined, null, NaN, NaN, -0, a, b])
    assert.equal(values[5], a)
    assert.equal(values[6], b)
    assert.ok(Object.is(values[4], -0))
  }
})

test('distinctUntilKeyChanged treats missing properties as undefined and supports inherited keys', () => {
  const inherited = Object.create({ key: 'a' })
  for (const operator of [distinctUntilKeyChanged, reference]) {
    const empty = {}
    const values = []
    of(empty, { key: undefined }, inherited, { key: 'a' }, { key: 'b' })
      .pipe(operator('key')).subscribe(value => values.push(value))
    assert.equal(values.length, 3)
    assert.equal(values[0], empty)
    assert.equal(values[1], inherited)
    assert.deepEqual(values[2], { key: 'b' })
  }
})

test('distinctUntilKeyChanged reads symbol and numeric property keys normally', () => {
  const symbol = Symbol('key')
  verify(operator => [
    record(of({ [symbol]: 1 }, { [symbol]: 1 }, { [symbol]: 2 }).pipe(operator(symbol))),
    record(of(['a'], ['a', 'b'], ['b']).pipe(operator(0))),
    record(of('aa', 'ab', 'ba').pipe(operator(0)))
  ], [
    [['next', { [symbol]: 1 }], ['next', { [symbol]: 2 }], ['complete']],
    [['next', ['a']], ['next', ['b']], ['complete']],
    [['next', 'aa'], ['next', 'ba'], ['complete']]
  ])
})

test('distinctUntilKeyChanged does not read any property on the first emission and reads previous then current on later comparisons', () => {
  verify(operator => {
    const calls = []
    const source$ = new Subject()
    const emitted = []
    const make = (label, key) => ({
      label, get key() { calls.push(label); return key }
    })
    source$.pipe(operator('key', (previous, current) => {
      calls.push([previous, current])
      return previous === current
    })).subscribe(value => emitted.push(value.label))
    source$.next(make('first', 1))
    assert.deepEqual(calls, [])
    source$.next(make('suppressed', 1))
    source$.next(make('accepted', 2))
    source$.next(make('next', 2))
    source$.complete()
    return { calls, emitted }
  }, {
    calls: ['first', 'suppressed', [1, 1], 'first', 'accepted', [1, 2], 'accepted', 'next', [2, 2]],
    emitted: ['first', 'accepted']
  })
})

test('distinctUntilKeyChanged rereads a mutated previous object unlike key projection', () => {
  for (const operator of [distinctUntilKeyChanged, reference]) {
    const source$ = new Subject()
    const properties = []
    const previous = { key: 'a' }
    source$.pipe(operator('key')).subscribe(value => properties.push(value.key))
    source$.next(previous)
    previous.key = 'b'
    source$.next({ key: 'a' })
    source$.next({ key: 'b' })
    source$.complete()
    assert.deepEqual(properties, ['a', 'a', 'b'])
  }
  const source$ = new Subject()
  const keys = []
  const previous = { key: 'a' }
  source$.pipe(distinctUntilChanged((a, b) => a === b, value => value.key))
    .subscribe(value => keys.push(value.key))
  source$.next(previous)
  previous.key = 'b'
  source$.next({ key: 'a' })
  source$.next({ key: 'b' })
  source$.complete()
  assert.deepEqual(keys, ['a', 'b'])
})

test('distinctUntilKeyChanged custom comparison is a suppression policy and retains only accepted objects', () => {
  verify(operator => {
    const comparisons = []
    const output = record(of(0, 1, 2, 3, 4, 5).pipe(map(key => ({ key })),
      operator('key', (previous, current) => {
        comparisons.push([previous, current])
        return Math.abs(previous - current) < 3
      })))
    return { output, comparisons }
  }, {
    output: [['next', { key: 0 }], ['next', { key: 3 }], ['complete']],
    comparisons: [[0, 1], [0, 2], [0, 3], [3, 4], [3, 5]]
  })
})

test('distinctUntilKeyChanged preserves runtime comparator truthiness and default fallback', () => {
  verify(operator => [
    record(of({ key: 1 }, { key: 2 }).pipe(operator('key', () => true))),
    record(of({ key: 1 }, { key: 1 }).pipe(operator('key', () => false))),
    record(of({ key: 1 }, { key: 1 }).pipe(operator('key', null))),
    record(of({ key: 1 }, { key: 1 }).pipe(operator('key', false))),
    record(of({ key: 1 }, { key: 2 }).pipe(operator('key', () => 'truthy')))
  ], [
    [['next', { key: 1 }], ['complete']],
    [['next', { key: 1 }], ['next', { key: 1 }], ['complete']],
    [['next', { key: 1 }], ['complete']],
    [['next', { key: 1 }], ['complete']],
    [['next', { key: 1 }], ['complete']]
  ])
})

test('distinctUntilKeyChanged accepts a first nullish value and errors only when subsequent property access fails', () => {
  for (const operator of [distinctUntilKeyChanged, reference]) {
    assert.deepEqual(record(of(null).pipe(operator('key'))), [['next', null], ['complete']])
    assert.deepEqual(record(of(undefined).pipe(operator('key'))), [['next', undefined], ['complete']])
    for (const inputs of [[null, {}], [{}, undefined]]) {
      const trace = record(of(...inputs).pipe(operator('key')))
      assert.deepEqual(trace[0], ['next', inputs[0]])
      assert.equal(trace.length, 2)
      assert.equal(trace[1][0], 'error')
      assert.ok(trace[1][1] instanceof TypeError)
    }
  }
})

test('distinctUntilKeyChanged forwards getter, proxy and comparator exceptions and cancels the source', () => {
  for (const operator of [distinctUntilKeyChanged, reference]) {
    for (const mode of ['previousGetter', 'currentProxy', 'comparator']) {
      const failure = { mode }
      const failingGetter = { get key() { throw failure } }
      const failingProxy = new Proxy({}, { get() { throw failure } })
      const first = mode === 'previousGetter' ? failingGetter : { key: 1 }
      const second = mode === 'currentProxy' ? failingProxy : { key: 2 }
      const produced = []
      const source$ = new Observable(subscriber => {
        for (const value of [first, second, { key: 3 }]) {
          if (subscriber.closed) break
          produced.push(value)
          subscriber.next(value)
        }
        subscriber.complete()
        return () => produced.push('closed')
      })
      const trace = record(source$.pipe(operator('key', (a, b) => {
        if (mode === 'comparator') throw failure
        return a === b
      })))
      assert.equal(trace.length, 2)
      assert.equal(trace[0][1], first)
      assert.equal(trace[1][0], 'error')
      assert.equal(trace[1][1], failure)
      assert.equal(produced.length, 3)
      assert.equal(produced[0], first)
      assert.equal(produced[1], second)
      assert.equal(produced[2], 'closed')
    }
  }
})

test('distinctUntilKeyChanged forwards source completion and source error without property reads', () => {
  const failure = { reason: 'source error' }
  const value = { get key() { throw new Error('must not read') } }
  for (const operator of [distinctUntilKeyChanged, reference]) {
    assert.deepEqual(record(EMPTY.pipe(operator('key'))), [['complete']])
    const completed = record(of(value).pipe(operator('key')))
    assert.equal(completed[0][1], value)
    assert.deepEqual(completed[1], ['complete'])
    const errored = record(concat(of(value), throwError(() => failure)).pipe(operator('key')))
    assert.equal(errored[0][1], value)
    assert.deepEqual(errored[1], ['error', failure])
  }
})

test('distinctUntilKeyChanged commits the last accepted object before downstream reentry', () => {
  verify(operator => {
    const source$ = new Subject()
    const output = []
    source$.pipe(operator('key')).subscribe(value => {
      output.push(value.key)
      if (value.key === 1) {
        source$.next({ key: 1 })
        source$.next({ key: 2 })
      }
    })
    source$.next({ key: 1 })
    source$.next({ key: 2 })
    source$.complete()
    return output
  }, [1, 2])
})

test('distinctUntilKeyChanged is lazy and has independent state per connection', () => {
  verify(operator => {
    let connections = 0
    const source$ = defer(() => { connections++; return of({ key: 1 }, { key: 1 }, { key: 2 }) })
    const configured = operator('key')
    const output$ = source$.pipe(configured)
    assert.equal(connections, 0)
    return { first: record(output$), second: record(output$), connections }
  }, {
    first: [['next', { key: 1 }], ['next', { key: 2 }], ['complete']],
    second: [['next', { key: 1 }], ['next', { key: 2 }], ['complete']], connections: 2
  })
})

test('distinctUntilKeyChanged propagates synchronous cancellation through delegated operator', () => {
  verify(operator => {
    const produced = []
    const source$ = new Observable(subscriber => {
      for (const value of [1, 1, 2, 2, 3]) {
        if (subscriber.closed) break
        produced.push(value)
        subscriber.next({ key: value })
      }
      subscriber.complete()
      return () => produced.push('closed')
    })
    return { trace: record(source$.pipe(operator('key'), take(2))), produced }
  }, {
    trace: [['next', { key: 1 }], ['next', { key: 2 }], ['complete']],
    produced: [1, 1, 2, 'closed']
  })
})

test('distinctUntilKeyChanged preserves virtual timing and higher-order cancellation', () => {
  for (const operator of [distinctUntilKeyChanged, reference]) {
    new TestScheduler((actual, expected) => assert.deepEqual(actual, expected)).run(
      ({ cold, expectObservable, expectSubscriptions }) => {
        const source$ = cold('-a-a-b-b-a-c-|')
        const output$ = source$.pipe(mergeMap(key => of({ key })), operator('key'),
          mergeMap(value => of(value.key)), take(3))
        expectObservable(output$).toBe('-a---b---(a|)')
        expectSubscriptions(source$.subscriptions).toBe('^--------!')
      }
    )
  }
})

test('distinctUntilKeyChanged does not terminate NEVER, and explicit cancellation delivers no complete', () => {
  for (const operator of [distinctUntilKeyChanged, reference]) {
    const trace = []
    const subscription = NEVER.pipe(operator('key')).subscribe({
      next: value => trace.push(value), complete: () => trace.push('complete')
    })
    assert.equal(subscription.closed, false)
    subscription.unsubscribe()
    assert.equal(subscription.closed, true)
    assert.deepEqual(trace, [])
    const source$ = new Subject()
    const live = []
    const liveSubscription = source$.pipe(operator('key')).subscribe({
      next: value => live.push(value.key), complete: () => live.push('complete')
    })
    source$.next({ key: 'a' })
    liveSubscription.unsubscribe()
    source$.next({ key: 'b' })
    source$.complete()
    assert.deepEqual(live, ['a'])
  }
})
