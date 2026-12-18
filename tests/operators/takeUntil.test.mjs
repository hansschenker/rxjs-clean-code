import assert from 'node:assert/strict'
import test from 'node:test'
import { EMPTY, NEVER, Observable, Subject, Subscriber, concat, defer, mergeMap, of, share, takeUntil as reference, throwError } from 'rxjs'
import { TestScheduler } from 'rxjs/testing'
import { takeUntil, map, take } from '../../dist/src/index.js'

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
  assert.deepEqual(scenario(takeUntil), expected)
  assert.deepEqual(scenario(reference), expected)
}

test('takeUntil forwards only original data values and completes on the first control next', () => {
  for (const operator of [takeUntil, reference]) {
    const data$ = new Subject()
    const control$ = new Subject()
    const first = { value: 1 }
    const second = { value: 2 }
    const trace = record(data$.pipe(operator(control$)))
    data$.next(first)
    data$.next(second)
    control$.next(undefined)
    data$.next({ value: 3 })
    control$.next('ignored')
    assert.equal(trace[0][1], first)
    assert.equal(trace[1][1], second)
    assert.deepEqual(trace, [['next', first], ['next', second], ['complete']])
  }
})

test('takeUntil activates the control before the data and skips data on synchronous control next or error', () => {
  const failure = { reason: 'control failure' }
  verify(operator => {
    const events = []
    const data$ = new Observable(subscriber => {
      events.push('data connected')
      subscriber.next(1)
      subscriber.complete()
    })
    const makeControl = mode => new Observable(subscriber => {
      events.push('control connected')
      if (mode === 'next') subscriber.next(false)
      else subscriber.error(failure)
      return () => events.push('control closed')
    })
    const first = record(data$.pipe(operator(makeControl('next'))))
    const second = record(data$.pipe(operator(makeControl('error'))))
    return { events, first, second }
  }, {
    events: ['control connected', 'control closed', 'control connected', 'control closed'],
    first: [['complete']], second: [['error', failure]]
  })
})

test('takeUntil ignores control completion and activates data only after a synchronous control has completed', () => {
  verify(operator => {
    const events = []
    const control$ = new Observable(subscriber => {
      events.push('control connected')
      subscriber.complete()
      return () => events.push('control closed')
    })
    const data$ = new Observable(subscriber => {
      events.push('data connected')
      subscriber.next(1)
      subscriber.complete()
      return () => events.push('data closed')
    })
    return { trace: record(data$.pipe(operator(control$))), events }
  }, {
    trace: [['next', 1], ['complete']],
    events: ['control connected', 'control closed', 'data connected', 'data closed']
  })
})

test('takeUntil ignores live control completion without ending the data connection', () => {
  verify(operator => {
    const data$ = new Subject()
    const control$ = new Subject()
    const trace = record(data$.pipe(operator(control$)))
    data$.next(1)
    control$.complete()
    data$.next(2)
    data$.complete()
    return trace
  }, [['next', 1], ['next', 2], ['complete']])
})

test('takeUntil forwards early source completion or error, including synchronous failure', () => {
  const failure = { reason: 'source failure' }
  verify(operator => [
    record(EMPTY.pipe(operator(NEVER))),
    record(of(1, 2).pipe(operator(EMPTY))),
    record(concat(of(1), throwError(() => failure)).pipe(operator(NEVER))),
    record(new Observable(() => { throw failure }).pipe(operator(NEVER)))
  ], [
    [['complete']], [['next', 1], ['next', 2], ['complete']],
    [['next', 1], ['error', failure]], [['error', failure]]
  ])
})

test('takeUntil closes both owned lifetimes in every result termination path', () => {
  const failure = { reason: 'failure' }
  for (const operator of [takeUntil, reference]) {
    for (const end of ['controlNext', 'controlError', 'dataComplete', 'dataError', 'unsubscribe']) {
      const data$ = new Subject()
      const control$ = new Subject()
      const closed = []
      const wrap = (subject, label) => new Observable(subscriber => {
        subject.subscribe(subscriber)
        return () => closed.push(label)
      })
      const trace = []
      const subscription = wrap(data$, 'data').pipe(operator(wrap(control$, 'control'))).subscribe({
        next: value => trace.push(['next', value]),
        error: reason => trace.push(['error', reason]),
        complete: () => trace.push(['complete'])
      })
      data$.next('a')
      if (end === 'controlNext') control$.next('stop')
      if (end === 'controlError') control$.error(failure)
      if (end === 'dataComplete') data$.complete()
      if (end === 'dataError') data$.error(failure)
      if (end === 'unsubscribe') subscription.unsubscribe()
      assert.equal(subscription.closed, true)
      assert.deepEqual(closed.sort(), ['control', 'data'])
      control$.next('ignored')
      data$.next('ignored')
      assert.deepEqual(trace, [
        ['next', 'a'],
        ...(end === 'unsubscribe' ? [] : end.endsWith('Error') ? [['error', failure]] : [['complete']])
      ])
    }
  }
})

test('takeUntil directly connects the data source to the destination subscriber', () => {
  for (const operator of [takeUntil, reference]) {
    const destination = new Subscriber()
    let received
    const source$ = new Observable(subscriber => {
      received = subscriber
      subscriber.complete()
    })
    source$.pipe(operator(EMPTY)).subscribe(destination)
    assert.equal(received, destination)
    assert.equal(destination.closed, true)
  }
})

test('takeUntil synchronous stop signal during data delivery stops further source work', () => {
  verify(operator => {
    const control$ = new Subject()
    const produced = []
    const trace = []
    const data$ = new Observable(subscriber => {
      for (let value = 0; value < 10 && !subscriber.closed; value++) {
        produced.push(value)
        subscriber.next(value)
      }
      return () => produced.push('closed')
    })
    data$.pipe(operator(control$)).subscribe({
      next: value => {
        trace.push(['next', value])
        if (value === 2) control$.next()
      },
      complete: () => trace.push(['complete'])
    })
    return { trace, produced }
  }, {
    trace: [['next', 0], ['next', 1], ['next', 2], ['complete']],
    produced: [0, 1, 2, 'closed']
  })
})

test('takeUntil accepts array and iterable control inputs and stops synchronous iteration at the first next', () => {
  verify(operator => {
    let dataConnections = 0
    const data$ = defer(() => { dataConnections++; return of(1) })
    const effects = []
    function* controlValues() {
      try {
        effects.push('first')
        yield 0
        effects.push('second')
        yield 1
      } finally {
        effects.push('closed')
      }
    }
    return {
      array: record(data$.pipe(operator([undefined, 1]))),
      empty: record(data$.pipe(operator([]))),
      iterable: record(data$.pipe(operator(controlValues()))),
      effects, dataConnections
    }
  }, {
    array: [['complete']], empty: [['next', 1], ['complete']],
    iterable: [['complete']], effects: ['first', 'closed'], dataConnections: 1
  })
})

test('takeUntil resolves and rejects Promise control inputs according to their notification timing', async () => {
  const failure = { reason: 'control rejected' }
  for (const operator of [takeUntil, reference]) {
    const data$ = new Subject()
    const resolving = Promise.resolve(undefined)
    const resolved = record(data$.pipe(operator(resolving)))
    data$.next(1)
    await resolving
    data$.next(2)
    assert.deepEqual(resolved, [['next', 1], ['complete']])

    const other$ = new Subject()
    const rejecting = Promise.reject(failure)
    const rejected = record(other$.pipe(operator(rejecting)))
    other$.next(1)
    await rejecting.catch(() => undefined)
    other$.next(2)
    assert.deepEqual(rejected, [['next', 1], ['error', failure]])
  }
})

test('takeUntil errors on invalid control input during subscription without activating data', () => {
  for (const operator of [takeUntil, reference]) {
    let connections = 0
    const data$ = defer(() => { connections++; return of(1) })
    const configured = operator({})
    const result$ = data$.pipe(configured)
    assert.equal(connections, 0)
    const trace = record(result$)
    assert.equal(trace.length, 1)
    assert.equal(trace[0][0], 'error')
    assert.ok(trace[0][1] instanceof TypeError)
    assert.equal(connections, 0)
  }
})

test('takeUntil is lazy and creates independent control and data connections for repeated subscriptions', () => {
  verify(operator => {
    const events = []
    const control$ = defer(() => { events.push('control'); return EMPTY })
    const data$ = defer(() => { events.push('data'); return of(1, 2) })
    const configured = operator(control$)
    const result$ = data$.pipe(configured)
    assert.deepEqual(events, [])
    return { first: record(result$), second: record(result$), events }
  }, {
    first: [['next', 1], ['next', 2], ['complete']],
    second: [['next', 1], ['next', 2], ['complete']],
    events: ['control', 'data', 'control', 'data']
  })
})

test('takeUntil with a plain Subject does not remember a past stop signal for later subscriptions', () => {
  verify(operator => {
    const data$ = new Subject()
    const control$ = new Subject()
    const output$ = data$.pipe(operator(control$))
    const first = record(output$)
    data$.next(1)
    control$.next()
    const second = record(output$)
    data$.next(2)
    control$.next()
    return { first, second }
  }, {
    first: [['next', 1], ['complete']], second: [['next', 2], ['complete']]
  })
})

test('takeUntil closes only the owned branch of a shared producer', () => {
  verify(operator => {
    const live$ = new Subject()
    const firstControl$ = new Subject()
    const secondControl$ = new Subject()
    let connections = 0
    let teardowns = 0
    const shared$ = new Observable(subscriber => {
      connections++
      live$.subscribe(subscriber)
      return () => teardowns++
    }).pipe(share())
    const first = record(shared$.pipe(operator(firstControl$)))
    const second = record(shared$.pipe(operator(secondControl$)))
    live$.next(1)
    firstControl$.next()
    assert.equal(teardowns, 0)
    live$.next(2)
    secondControl$.next()
    return { first, second, connections, teardowns }
  }, {
    first: [['next', 1], ['complete']],
    second: [['next', 1], ['next', 2], ['complete']], connections: 1, teardowns: 1
  })
})

test('takeUntil preserves virtual notification timing and coordinated cancellation through composition', () => {
  for (const operator of [takeUntil, reference]) {
    new TestScheduler((actual, expected) => assert.deepEqual(actual, expected)).run(
      ({ cold, expectObservable, expectSubscriptions }) => {
        const data$ = cold('-a-b-c-d-|', { a: 1, b: 2, c: 3, d: 4 })
        const control$ = cold('----s----|')
        const output$ = data$.pipe(mergeMap(value => of(value)), operator(control$), map(value => value * 10))
        expectObservable(output$).toBe('-a-b|', { a: 10, b: 20 })
        expectSubscriptions(data$.subscriptions).toBe('^---!')
        expectSubscriptions(control$.subscriptions).toBe('^---!')
      }
    )
  }
})

test('takeUntil control-first connection order resolves same-frame cold notifications before data', () => {
  for (const operator of [takeUntil, reference]) {
    new TestScheduler((actual, expected) => assert.deepEqual(actual, expected)).run(
      ({ cold, expectObservable, expectSubscriptions }) => {
        const data$ = cold('-a-b-c-|')
        const control$ = cold('---s---|')
        expectObservable(data$.pipe(operator(control$))).toBe('-a-|')
        expectSubscriptions(data$.subscriptions).toBe('^--!')
        expectSubscriptions(control$.subscriptions).toBe('^--!')
      }
    )
  }
})

test('takeUntil allows downstream local take to cancel both connections and NEVER remains open', () => {
  verify(operator => {
    const closed = []
    const control$ = new Observable(() => () => closed.push('control'))
    const data$ = new Observable(subscriber => {
      for (const value of [1, 2, 3]) {
        if (subscriber.closed) break
        subscriber.next(value)
      }
      return () => closed.push('data')
    })
    const trace = record(data$.pipe(operator(control$), take(2)))
    const pending = NEVER.pipe(operator(NEVER)).subscribe()
    assert.equal(pending.closed, false)
    pending.unsubscribe()
    return { trace, closed: closed.sort() }
  }, { trace: [['next', 1], ['next', 2], ['complete']], closed: ['control', 'data'] })
})
