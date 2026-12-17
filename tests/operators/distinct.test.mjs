import assert from 'node:assert/strict'
import test from 'node:test'
import { EMPTY, NEVER, Observable, Subject, concat, defer, distinct as reference, mergeMap, of, take, throwError } from 'rxjs'
import { TestScheduler } from 'rxjs/testing'
import { distinct } from '../../dist/src/index.js'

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
  assert.deepEqual(scenario(distinct), expected)
  assert.deepEqual(scenario(reference), expected)
}

test('distinct selects the first occurrence of every key across the sequence', () => {
  verify(operator => record(of(1, 1, 2, 2, 1, 3, 2, 4, 1).pipe(operator())), [
    ['next', 1], ['next', 2], ['next', 3], ['next', 4], ['complete']
  ])
})

test('distinct uses SameValueZero and preserves original reference and signed zero', () => {
  for (const operator of [distinct, reference]) {
    const first = { value: 1 }
    const second = { value: 1 }
    const values = []
    of(NaN, NaN, -0, +0, null, null, undefined, undefined, first, first, second)
      .pipe(operator()).subscribe(value => values.push(value))
    assert.deepEqual(values, [NaN, -0, null, undefined, first, second])
    assert.equal(values[4], first)
    assert.equal(values[5], second)
    assert.ok(Object.is(values[1], -0))
  }
})

test('distinct calls the selector once per next and emits the original source values', () => {
  const first = { id: 'a', data: 1 }
  const second = { id: 'b', data: 2 }
  const duplicate = { id: 'a', data: 3 }
  for (const operator of [distinct, reference]) {
    const calls = []
    const values = []
    of(first, second, duplicate).pipe(operator(value => {
      calls.push(value)
      return value.id
    })).subscribe(value => values.push(value))
    assert.deepEqual(calls, [first, second, duplicate])
    assert.equal(values.length, 2)
    assert.equal(values[0], first)
    assert.equal(values[1], second)
  }
})

test('distinct clears keys on every reset next, ignores completion, and adds no output on reset', () => {
  verify(operator => {
    const data$ = new Subject()
    const reset$ = new Subject()
    const trace = record(data$.pipe(operator(undefined, reset$)))
    data$.next('a')
    data$.next('a')
    reset$.next(undefined)
    data$.next('a')
    reset$.next(false)
    data$.next('a')
    reset$.complete()
    data$.next('a')
    data$.next('b')
    data$.complete()
    return trace
  }, [['next', 'a'], ['next', 'a'], ['next', 'a'], ['next', 'b'], ['complete']])
})

test('distinct owns independent sets and upstream connections for each subscription', () => {
  verify(operator => {
    let connects = 0
    let resets = 0
    const live$ = new Subject()
    const reset$ = new Subject()
    const data$ = defer(() => { connects++; return live$ })
    const signal$ = defer(() => { resets++; return reset$ })
    const output$ = data$.pipe(operator(undefined, signal$))
    assert.equal(connects, 0)
    assert.equal(resets, 0)
    const first = record(output$)
    live$.next('a')
    const second = record(output$)
    live$.next('a')
    live$.next('b')
    reset$.next(null)
    live$.next('a')
    live$.complete()
    return { first, second, connects, resets }
  }, {
    first: [['next', 'a'], ['next', 'b'], ['next', 'a'], ['complete']],
    second: [['next', 'a'], ['next', 'b'], ['next', 'a'], ['complete']],
    connects: 2, resets: 2
  })
})

test('distinct commits state before emission, including reentrant duplicates and reset signals', () => {
  verify(operator => {
    const data$ = new Subject()
    const reset$ = new Subject()
    const values = []
    data$.pipe(operator(undefined, reset$)).subscribe(value => {
      values.push(value)
      if (values.length === 1) {
        data$.next(value)
        reset$.next()
        data$.next(value)
      }
    })
    data$.next('a')
    data$.next('a')
    data$.complete()
    return values
  }, ['a', 'a'])
})

test('distinct propagates source errors and stops work on a thrown key selector', () => {
  const failure = { reason: 'key selector failure' }
  verify(operator => {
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
    const output = record(source$.pipe(operator(value => {
      if (value === 2) throw failure
      return value
    })))
    return {
      produced, output, empty: record(EMPTY.pipe(operator())),
      sourceError: record(concat(of(1), throwError(() => failure)).pipe(operator()))
    }
  }, {
    produced: [1, 2, 'closed'], output: [['next', 1], ['error', failure]],
    empty: [['complete']], sourceError: [['next', 1], ['error', failure]]
  })
})

test('distinct closes both owned connections on reset error, source completion, source error or cancellation', () => {
  const failure = { reason: 'failure' }
  for (const operator of [distinct, reference]) {
    for (const end of ['resetError', 'sourceComplete', 'sourceError', 'unsubscribe']) {
      const data$ = new Subject()
      const reset$ = new Subject()
      const teardown = []
      const wrap = (subject, name) => new Observable(subscriber => {
        subject.subscribe(subscriber)
        return () => teardown.push(name)
      })
      const trace = []
      const subscription = wrap(data$, 'source').pipe(operator(undefined, wrap(reset$, 'reset'))).subscribe({
        next: value => trace.push(['next', value]),
        error: reason => trace.push(['error', reason]),
        complete: () => trace.push(['complete'])
      })
      data$.next('a')
      if (end === 'resetError') reset$.error(failure)
      if (end === 'sourceComplete') data$.complete()
      if (end === 'sourceError') data$.error(failure)
      if (end === 'unsubscribe') subscription.unsubscribe()
      assert.equal(subscription.closed, true)
      assert.deepEqual(teardown.sort(), ['reset', 'source'])
      data$.next('b')
      reset$.next()
      assert.deepEqual(trace, [
        ['next', 'a'],
        ...(end === 'sourceComplete' ? [['complete']] :
          end === 'unsubscribe' ? [] : [['error', failure]])
      ])
    }
  }
})

test('distinct preserves source-first connection order even for synchronous completion', () => {
  verify(operator => {
    const events = []
    const source$ = new Observable(subscriber => {
      events.push('source connected')
      subscriber.next(1)
      subscriber.next(1)
      subscriber.complete()
      return () => events.push('source closed')
    })
    const reset$ = new Observable(subscriber => {
      events.push(['reset connected', subscriber.closed])
      subscriber.next(undefined)
      return () => events.push('reset closed')
    })
    const output = record(source$.pipe(operator(undefined, reset$)))
    return { output, events }
  }, {
    output: [['next', 1], ['complete']],
    events: ['source connected', 'source closed', ['reset connected', true], 'reset closed']
  })
})

test('distinct accepts a synchronous array reset after the source has connected', () => {
  verify(operator => {
    const subject = new Subject()
    const source$ = new Observable(subscriber => {
      subscriber.next('a')
      subject.subscribe(subscriber)
    })
    const trace = record(source$.pipe(operator(undefined, ['reset'])))
    subject.next('a')
    subject.next('a')
    subject.complete()
    return trace
  }, [['next', 'a'], ['next', 'a'], ['complete']])
})

test('distinct accepts a promise reset at the notification time of that input', async () => {
  for (const operator of [distinct, reference]) {
    const source$ = new Subject()
    const reset = Promise.resolve(undefined)
    const trace = record(source$.pipe(operator(undefined, reset)))
    source$.next(1)
    source$.next(1)
    await reset
    source$.next(1)
    source$.complete()
    assert.deepEqual(trace, [['next', 1], ['next', 1], ['complete']])
  }
})

test('distinct stops synchronous source work when downstream take is satisfied', () => {
  verify(operator => {
    const produced = []
    const source$ = new Observable(subscriber => {
      for (const value of [1, 1, 2, 3, 4]) {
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

test('distinct preserves virtual source times, reset timing and coordinated cancellation', () => {
  for (const operator of [distinct, reference]) {
    new TestScheduler((actual, expected) => assert.deepEqual(actual, expected)).run(
      ({ cold, hot, expectObservable, expectSubscriptions }) => {
        const data$ = cold('-a-a-b-a-a-c-|')
        const reset$ = hot('------r-------')
        const output$ = data$.pipe(mergeMap(value => of(value)), operator(undefined, reset$), take(4))
        expectObservable(output$).toBe('-a---b-a---(c|)')
        expectSubscriptions(data$.subscriptions).toBe('^----------!')
        expectSubscriptions(reset$.subscriptions).toBe('^----------!')
      }
    )
  }
})

test('distinct remains silent for NEVER and can be cancelled', () => {
  for (const operator of [distinct, reference]) {
    const trace = []
    const subscription = NEVER.pipe(operator(undefined, EMPTY)).subscribe({
      next: value => trace.push(value),
      complete: () => trace.push('complete')
    })
    assert.equal(subscription.closed, false)
    subscription.unsubscribe()
    assert.equal(subscription.closed, true)
    assert.deepEqual(trace, [])
  }
})
