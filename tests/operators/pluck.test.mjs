import assert from 'node:assert/strict'
import test from 'node:test'
import { EMPTY, Observable, Subject, concat, defer, mergeMap, of, pluck as reference, take, throwError } from 'rxjs'
import { TestScheduler } from 'rxjs/testing'
import { pluck, map } from '../../dist/src/index.js'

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
  assert.deepEqual(scenario(pluck), expected)
  assert.deepEqual(scenario(reference), expected)
}

test('pluck reads nested values, preserving every next including unresolved paths', () => {
  const sources = [
    { a: { b: 7 } }, {}, { a: null }, { a: undefined }, { a: {} },
    null, undefined, { a: { b: null } }, { a: { b: false } },
    { a: { b: 0 } }, { a: { b: '' } }, { a: { b: undefined } }
  ]
  const expected = [7, undefined, undefined, undefined, undefined, undefined, undefined,
    null, false, 0, '', undefined]
  verify(operator => record(of(...sources).pipe(operator('a', 'b'))),
    [...expected.map(value => ['next', value]), ['complete']])
})

test('pluck accepts array indexes, symbols, inherited keys and primitive properties', () => {
  const key = Symbol('secret')
  const inherited = Object.create({ label: 'inherited' })
  verify(operator => [
    record(of(['a', 'b']).pipe(operator(0))),
    record(of({ [key]: 'symbol' }).pipe(operator(key))),
    record(of(inherited).pipe(operator('label'))),
    record(of('abc', '', 0, false).pipe(operator('length'))),
    record(of('abc').pipe(operator(1)))
  ], [
    [['next', 'a'], ['complete']],
    [['next', 'symbol'], ['complete']],
    [['next', 'inherited'], ['complete']],
    [['next', 3], ['next', 0], ['next', undefined], ['next', undefined], ['complete']],
    [['next', 'b'], ['complete']]
  ])
})

test('pluck returns extracted objects and inner Observables by reference', () => {
  const nested$ = defer(() => { throw new Error('must not subscribe') })
  const nested = { nested$ }
  for (const operator of [pluck, reference]) {
    const value$ = of({ nested })
    assert.equal(record(value$.pipe(operator('nested')))[0][1], nested)
    assert.equal(record(value$.pipe(operator('nested', 'nested$')))[0][1], nested$)
  }
})

test('pluck validates an empty path eagerly and supports long paths', () => {
  for (const operator of [pluck, reference]) {
    assert.throws(() => operator(), {
      name: 'Error', message: 'list of properties cannot be empty.'
    })
    const source$ = of({ a: { b: { c: { d: { e: { f: { name: 'deep' } } } } } } })
    assert.deepEqual(record(source$.pipe(operator('a', 'b', 'c', 'd', 'e', 'f', 'name'))),
      [['next', 'deep'], ['complete']])
  }
})

test('pluck reads getter and proxy properties once, in path order, until undefined', () => {
  verify(operator => {
    const calls = []
    const proxy = new Proxy({}, {
      get(target, key) { calls.push(String(key)); return undefined }
    })
    const input = { get first() { calls.push('first'); return proxy } }
    const result$ = of(input).pipe(operator('first', 'missing', 'neverRead'))
    assert.deepEqual(calls, [])
    return { output: record(result$), calls }
  }, { output: [['next', undefined], ['complete']], calls: ['first', 'missing'] })
})

test('pluck forwards a thrown getter or proxy trap as an operator error and stops source work', () => {
  const failure = { reason: 'property access failed' }
  for (const makeFailing of [
    () => ({ get value() { throw failure } }),
    () => new Proxy({}, { get() { throw failure } })
  ]) {
    verify(operator => {
      const produced = []
      const inputs = [{ value: 1 }, makeFailing(), { value: 3 }]
      const source$ = new Observable(subscriber => {
        for (let index = 0; index < inputs.length && !subscriber.closed; index++) {
          produced.push(index)
          subscriber.next(inputs[index])
        }
        subscriber.complete()
        return () => produced.push('closed')
      })
      return { output: record(source$.pipe(operator('value'))), produced }
    }, { output: [['next', 1], ['error', failure]], produced: [0, 1, 'closed'] })
  }
})

test('pluck forwards source completion and arbitrary errors', () => {
  const failure = { reason: 'source error' }
  verify(operator => [
    record(EMPTY.pipe(operator('a'))),
    record(throwError(() => failure).pipe(operator('a'))),
    record(concat(of({ a: 2 }), throwError(() => failure)).pipe(operator('a')))
  ], [
    [['complete']], [['error', failure]], [['next', 2], ['error', failure]]
  ])
})

test('pluck is lazy, reads current values per connection and introduces no sharing', () => {
  verify(operator => {
    let connections = 0
    let reads = 0
    const source$ = defer(() => {
      connections++
      return of({ get value() { return ++reads } })
    })
    const result$ = source$.pipe(operator('value'))
    assert.equal(connections, 0)
    assert.equal(reads, 0)
    return { first: record(result$), second: record(result$), connections, reads }
  }, {
    first: [['next', 1], ['complete']], second: [['next', 2], ['complete']],
    connections: 2, reads: 2
  })
})

test('pluck propagates early cancellation to synchronous and live sources', () => {
  verify(operator => {
    const produced = []
    const source$ = new Observable(subscriber => {
      for (let value = 0; value < 10 && !subscriber.closed; value++) {
        produced.push(value)
        subscriber.next({ value })
      }
      subscriber.complete()
      return () => produced.push('closed')
    })
    const output = record(source$.pipe(operator('value'), take(3)))
    const live$ = new Subject()
    const liveValues = []
    const subscription = live$.pipe(operator('value')).subscribe({
      next: value => liveValues.push(value), complete: () => liveValues.push('complete')
    })
    live$.next({ value: 'first' })
    subscription.unsubscribe()
    live$.next({ value: 'ignored' })
    live$.complete()
    return { produced, output, liveValues }
  }, {
    produced: [0, 1, 2, 'closed'],
    output: [['next', 0], ['next', 1], ['next', 2], ['complete']],
    liveValues: ['first']
  })
})

test('pluck composes with map, itself and higher-order flattening at source times', () => {
  for (const operator of [pluck, reference]) {
    new TestScheduler((actual, expected) => assert.deepEqual(actual, expected)).run(
      ({ cold, expectObservable, expectSubscriptions }) => {
        const source$ = cold('-a-b-c-|', { a: 1, b: 2, c: 3 })
        const result$ = source$.pipe(
          mergeMap(value => of(value)),
          map(value => ({ first: { second: value } })),
          operator('first'), operator('second'),
          mergeMap(value => of(value)),
          take(2)
        )
        expectObservable(result$).toBe('-a-(b|)', { a: 1, b: 2 })
        expectSubscriptions(source$.subscriptions).toBe('^--!')
      }
    )
  }
})
