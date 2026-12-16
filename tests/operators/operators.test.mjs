import assert from 'node:assert/strict'
import test from 'node:test'
import {
  EMPTY, NEVER, Observable, Subject, concat, defer, mergeMap, of, share, take, throwError,
  map as referenceMap, filter as referenceFilter, tap as referenceTap
} from 'rxjs'
import { TestScheduler } from 'rxjs/testing'
import { map, filter, tap } from '../../dist/src/index.js'
import { createDisplayReadings } from '../../dist/examples/cc-02/typed-workflow.js'

const clean = { map, filter, tap }
const reference = { map: referenceMap, filter: referenceFilter, tap: referenceTap }

const record = source$ => {
  const trace = []
  source$.subscribe({
    next: value => trace.push(['next', value]),
    error: reason => trace.push(['error', reason]),
    complete: () => trace.push(['complete'])
  })
  return trace
}

const verifyAgainstReference = (scenario, expected) => {
  const actual = scenario(clean)
  assert.deepEqual(actual, expected)
  assert.deepEqual(actual, scenario(reference))
}

test('map projects values and infers the input index per subscription', () => {
  verifyAgainstReference(({ map }) => {
    const result$ = of(3, 5).pipe(map((value, sourceIndex) => `${sourceIndex}:${value}`))
    return [record(result$), record(result$)]
  }, [
    [['next', '0:3'], ['next', '1:5'], ['complete']],
    [['next', '0:3'], ['next', '1:5'], ['complete']]
  ])
})

test('map emits a nested value as the original reference without flattening', () => {
  const inner$ = defer(() => { throw new Error('must not connect') })
  const output = record(of(1).pipe(map(() => inner$)))
  assert.equal(output[0][1], inner$)
  assert.deepEqual(output.slice(1), [['complete']])
})

test('filter evaluates rejected values too and preserves accepted references', () => {
  const first = { id: 1 }
  const second = { id: 2 }
  const third = { id: 3 }
  verifyAgainstReference(({ filter }) => {
    const evaluated = []
    const selected$ = of(first, second, third).pipe(filter((value, sourceIndex) => {
      evaluated.push([value.id, sourceIndex])
      return sourceIndex !== 1
    }))
    const firstTrace = record(selected$)
    assert.equal(firstTrace[0][1], first)
    assert.equal(firstTrace[1][1], third)
    return { evaluated, firstTrace }
  }, {
    evaluated: [[1, 0], [2, 1], [3, 2]],
    firstTrace: [['next', first], ['next', third], ['complete']]
  })
})

test('filter uses JavaScript truthiness including Boolean and NaN', () => {
  verifyAgainstReference(({ filter }) => record(
    of(0, '', false, null, undefined, NaN, 0n, -1, 'ok', true).pipe(filter(Boolean))
  ), [['next', -1], ['next', 'ok'], ['next', true], ['complete']])
})

test('deprecated contexts remain readable from ordinary callbacks', () => {
  verifyAgainstReference(({ map, filter }) => {
    const context = { limit: 2, factor: 10 }
    return record(of(1, 2, 3).pipe(
      filter(function (value) { return value >= this.limit }, context),
      map(function (value, index) { return value * this.factor + index }, context)
    ))
  }, [['next', 20], ['next', 31], ['complete']])
})

test('map and filter preserve terminal notifications and arbitrary thrown values', () => {
  for (const name of ['map', 'filter']) {
    const failure = { reason: 'callback failure' }
    verifyAgainstReference(operators => {
      const calls = []
      const operator = operators[name](value => {
        calls.push(value)
        if (value === 2) throw failure
        return name === 'map' ? value : true
      })
      return { output: record(of(1, 2, 3).pipe(operator)), calls }
    }, { output: [['next', 1], ['error', failure]], calls: [1, 2] })

    const sourceFailure = { reason: 'source failure' }
    verifyAgainstReference(operators => {
      const calls = []
      const operator = operators[name](value => {
        calls.push(value)
        return name === 'map' ? value : true
      })
      return {
        empty: record(EMPTY.pipe(operator)),
        error: record(concat(of(1), throwError(() => sourceFailure)).pipe(operator)),
        calls
      }
    }, { empty: [['complete']], error: [['next', 1], ['error', sourceFailure]], calls: [1] })
  }
})

test('all three operators connect lazily and stop synchronous source work after take', () => {
  for (const name of ['map', 'filter', 'tap']) {
    verifyAgainstReference(operators => {
      const trace = []
      const source$ = new Observable(subscriber => {
        trace.push('connect')
        for (let value = 1; value <= 5 && !subscriber.closed; value++) {
          trace.push(['produce', value])
          subscriber.next(value)
        }
        subscriber.complete()
        return () => trace.push('teardown')
      })
      const output$ = source$.pipe(
        operators[name](value => {
          trace.push(['callback', value])
          return name === 'filter' ? true : value
        }),
        take(2)
      )
      assert.deepEqual(trace, [])
      output$.subscribe({
        next: value => trace.push(['next', value]),
        complete: () => trace.push('complete')
      })
      return trace
    }, ['connect', ['produce', 1], ['callback', 1], ['next', 1],
      ['produce', 2], ['callback', 2], ['next', 2], 'complete', 'teardown'])
  }
})

test('map indexes follow reentrant input arrivals before callback invocation', () => {
  verifyAgainstReference(({ map }) => {
    const source$ = new Subject()
    const trace = []
    const subscription = source$.pipe(map((value, index) => {
      if (value === 1) source$.next(2)
      return [value, index]
    })).subscribe(value => trace.push(value))
    source$.next(1)
    subscription.unsubscribe()
    return trace
  }, [[2, 1], [1, 0]])
})

test('filter indexes belong to each subscriber and each stage of composition', () => {
  verifyAgainstReference(({ filter }) => {
    const firstStage = []
    const secondStage = []
    const selected$ = of(1, 2, 3, 4).pipe(
      filter((value, index) => { firstStage.push(index); return value % 2 === 0 }),
      filter((value, index) => { secondStage.push(index); return true })
    )
    return { firstStage, secondStage, result: [record(selected$), record(selected$)] }
  }, {
    firstStage: [0, 1, 2, 3, 0, 1, 2, 3],
    secondStage: [0, 1, 0, 1],
    result: [
      [['next', 2], ['next', 4], ['complete']],
      [['next', 2], ['next', 4], ['complete']]
    ]
  })
})

test('operators add no sharing; an explicit share distributes one execution', () => {
  verifyAgainstReference(({ map }) => {
    const source$ = new Subject()
    let calls = 0
    const mapped$ = source$.pipe(map((value, index) => { calls++; return [value, index] }))
    const first = []
    const second = []
    const a = mapped$.subscribe(value => first.push(value))
    source$.next(10)
    const b = mapped$.subscribe(value => second.push(value))
    source$.next(20)
    a.unsubscribe()
    b.unsubscribe()
    const shared$ = mapped$.pipe(share())
    const sharedFirst = []
    const sharedSecond = []
    const c = shared$.subscribe(value => sharedFirst.push(value))
    const d = shared$.subscribe(value => sharedSecond.push(value))
    source$.next(30)
    c.unsubscribe()
    d.unsubscribe()
    return { calls, first, second, sharedFirst, sharedSecond }
  }, {
    calls: 4, first: [[10, 0], [20, 1]], second: [[20, 0]],
    sharedFirst: [[30, 0]], sharedSecond: [[30, 0]]
  })
})

test('tap no-handler forms return the source itself', () => {
  const source$ = of(1)
  for (const operator of [tap(), tap(null), tap(null, null, null)]) {
    assert.equal(operator(source$), source$)
  }
  assert.notEqual(tap({})(source$), source$)
})

test('tap observes and forwards the original object, ignoring effect results', () => {
  const value = { id: 1 }
  verifyAgainstReference(({ tap }) => {
    const observed = []
    const output = record(of(value).pipe(tap(input => {
      observed.push(input)
      return { unrelated: true }
    })))
    assert.equal(observed[0], value)
    assert.equal(output[0][1], value)
    return { observed, output }
  }, { observed: [value], output: [['next', value], ['complete']] })
})

test('tap preserves observer method context, including Subject observers', () => {
  verifyAgainstReference(({ tap }) => {
    const observer = {
      values: [],
      next(value) { this.values.push(value) }
    }
    const mirrored$ = new Subject()
    const mirrored = []
    mirrored$.subscribe(value => mirrored.push(value))
    const output = record(of(1, 2).pipe(tap(observer), tap(mirrored$)))
    return { output, observed: observer.values, mirrored }
  }, {
    output: [['next', 1], ['next', 2], ['complete']], observed: [1, 2], mirrored: [1, 2]
  })
})

const tapLifecycle = (tapOperator, mode, failingHook) => {
  const trace = []
  const failure = 'hook failure'
  const sourceFailure = 'source failure'
  const cause$ = new Subject()
  const source$ = new Observable(subscriber => {
    trace.push('source connect')
    cause$.subscribe(subscriber)
    return () => trace.push('source teardown')
  })
  const runHook = (hook, payload) => {
    trace.push(payload === undefined ? hook : [hook, payload])
    if (hook === failingHook) throw failure
  }
  const output$ = source$.pipe(tapOperator({
    subscribe: () => runHook('subscribe'),
    next: value => runHook('effect next', value),
    error: reason => runHook('effect error', reason),
    complete: () => runHook('effect complete'),
    unsubscribe: () => runHook('unsubscribe'),
    finalize: () => runHook('finalize')
  }))
  assert.deepEqual(trace, [])
  const connected$ = mode === 'take' ? output$.pipe(take(1)) : output$
  const subscription = connected$.subscribe({
    next: value => trace.push(['sink next', value]),
    error: reason => trace.push(['sink error', reason]),
    complete: () => trace.push('sink complete')
  })
  cause$.next(1)
  if (mode === 'complete') cause$.complete()
  if (mode === 'error') cause$.error(sourceFailure)
  subscription.unsubscribe()
  cause$.next(2)
  return trace
}

const prefix = ['subscribe', 'source connect', ['effect next', 1], ['sink next', 1]]

test('tap source completion calls complete and finalize without unsubscribe', () => {
  verifyAgainstReference(({ tap }) => tapLifecycle(tap, 'complete'), [
    ...prefix, 'effect complete', 'sink complete', 'source teardown', 'finalize'
  ])
})

test('tap source error calls error and finalize without unsubscribe', () => {
  verifyAgainstReference(({ tap }) => tapLifecycle(tap, 'error'), [
    ...prefix, ['effect error', 'source failure'], ['sink error', 'source failure'],
    'source teardown', 'finalize'
  ])
})

test('tap explicit cancellation and downstream take invoke unsubscribe then finalize', () => {
  verifyAgainstReference(({ tap }) => tapLifecycle(tap, 'cancel'), [
    ...prefix, 'source teardown', 'unsubscribe', 'finalize'
  ])
  verifyAgainstReference(({ tap }) => tapLifecycle(tap, 'take'), [
    ...prefix, 'sink complete', 'source teardown', 'unsubscribe', 'finalize'
  ])
})

test('tap next-hook exception errors downstream without calling its error hook', () => {
  verifyAgainstReference(({ tap }) => tapLifecycle(tap, 'cancel', 'effect next'), [
    'subscribe', 'source connect', ['effect next', 1], ['sink error', 'hook failure'],
    'source teardown', 'unsubscribe', 'finalize'
  ])
})

test('tap subscribe-hook exception occurs before upstream connects or hooks are registered', () => {
  verifyAgainstReference(({ tap }) => tapLifecycle(tap, 'cancel', 'subscribe'), [
    'subscribe', ['sink error', 'hook failure']
  ])
})

test('tap error-hook and complete-hook exceptions become downstream errors', () => {
  verifyAgainstReference(({ tap }) => tapLifecycle(tap, 'error', 'effect error'), [
    ...prefix, ['effect error', 'source failure'], ['sink error', 'hook failure'],
    'source teardown', 'finalize'
  ])
  verifyAgainstReference(({ tap }) => tapLifecycle(tap, 'complete', 'effect complete'), [
    ...prefix, 'effect complete', ['sink error', 'hook failure'], 'source teardown', 'finalize'
  ])
})

test('tap throwing unsubscribe hook skips finalize and aggregates teardown failure', () => {
  verifyAgainstReference(({ tap }) => {
    const trace = []
    const sub = NEVER.pipe(tap({
      unsubscribe: () => { trace.push('unsubscribe'); throw 'teardown failure' },
      finalize: () => trace.push('finalize')
    })).subscribe()
    try {
      sub.unsubscribe()
      assert.fail('expected unsubscription failure')
    } catch (error) {
      trace.push([error.name, error.errors])
    }
    return trace
  }, ['unsubscribe', ['UnsubscriptionError', ['teardown failure']]])
})

test('tap supports legacy positional notifications and repeated connections', () => {
  verifyAgainstReference(({ tap }) => {
    const trace = []
    const op = tap(value => trace.push(['effect', value]), err => trace.push(['effect error', err]),
      () => trace.push('effect complete'))
    const outputs = [record(of(1).pipe(op)), record(throwError(() => 'source failure').pipe(op))]
    return { trace, outputs }
  }, {
    trace: [['effect', 1], 'effect complete', ['effect error', 'source failure']],
    outputs: [[['next', 1], ['complete']], [['error', 'source failure']]]
  })
})

test('map, filter and tap preserve virtual notification times and source cancellation', () => {
  for (const operators of [clean, reference]) {
    const scheduler = new TestScheduler((actual, expected) => assert.deepEqual(actual, expected))
    scheduler.run(({ cold, expectObservable, expectSubscriptions }) => {
      const source$ = cold('-a-b-c-d-|', { a: 1, b: 2, c: 3, d: 4 })
      const result$ = source$.pipe(
        operators.filter(value => value % 2 === 0),
        operators.map(value => value * 10),
        operators.tap(() => {}),
        take(1)
      )
      expectObservable(result$).toBe('---(b|)', { b: 20 })
      expectSubscriptions(source$.subscriptions).toBe('^--!')
    })
  }
})

test('map, filter and tap preserve coordinated higher-order cancellation', () => {
  // A source-side teardown is observable even when the downstream closes early.
  verifyAgainstReference(({ map, filter, tap }) => {
    const trace = []
    const source$ = new Observable(subscriber => {
      for (let value = 1; value <= 3 && !subscriber.closed; value++) {
        trace.push(['outer', value])
        subscriber.next(value)
      }
      subscriber.complete()
      return () => trace.push('outer close')
    })
    const inner = value => new Observable(subscriber => {
      for (let index = 0; index < 3 && !subscriber.closed; index++) {
        trace.push(['inner', index])
        subscriber.next(value + index)
      }
      subscriber.complete()
      return () => trace.push('inner close')
    })
    const values = record(source$.pipe(
      map(value => value + 1),
      filter(value => value % 2 === 0),
      mergeMap(inner),
      tap(value => trace.push(['effect', value])),
      take(1)
    ))
    return { trace, values }
  }, {
    trace: [['outer', 1], ['inner', 0], ['effect', 2], 'inner close', 'outer close'],
    values: [['next', 2], ['complete']]
  })
})

test('121 exhaustive finite input sequences agree with independent array semantics', () => {
  const alphabet = [-1, 0, 1]
  const sequences = [[]]
  let frontier = [[]]
  for (let length = 1; length <= 4; length++) {
    frontier = frontier.flatMap(prefix => alphabet.map(value => [...prefix, value]))
    sequences.push(...frontier)
  }
  assert.equal(sequences.length, 121)
  for (const input of sequences) {
    const expected = input.filter((value, index) => (value + index) % 2 === 0)
      .map((value, index) => `${index}:${value}`)
    verifyAgainstReference(({ map, filter, tap }) => {
      const effects = []
      const output = record(of(...input).pipe(
        filter((value, index) => (value + index) % 2 === 0),
        map((value, index) => `${index}:${value}`),
        tap(value => effects.push(value))
      ))
      return { effects, output }
    }, { effects: expected, output: [...expected.map(value => ['next', value]), ['complete']] })
  }
})

test('canonical typed workflow selects, transforms and observes display readings', () => {
  const observed = []
  const readings$ = of({ sensorId: 'A', celsius: 0 },
    { sensorId: 'B', celsius: NaN }, { sensorId: 'C', celsius: 100 })
  const displayReadings$ = createDisplayReadings(readings$, value => observed.push(value))
  assert.deepEqual(observed, [])
  const expected = [{ sensorId: 'A', fahrenheit: 32 }, { sensorId: 'C', fahrenheit: 212 }]
  assert.deepEqual(record(displayReadings$),
    [...expected.map(value => ['next', value]), ['complete']])
  assert.deepEqual(observed, expected)
})
