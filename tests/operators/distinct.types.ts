import { of, Subject } from 'rxjs'
import type { MonoTypeOperatorFunction, Observable } from 'rxjs'
import { distinct, map } from '../../src/index.js'

type Equal<A, B> =
  (<T>() => T extends A ? 1 : 2) extends (<T>() => T extends B ? 1 : 2) ? true : false
type Expect<T extends true> = T

type Reading = { sensorId: string; value: number }

export const verifyDistinctTypes = (): void => {
  const numbers$ = of(1, 2, 1).pipe(distinct())
  type Numbers = Expect<Equal<typeof numbers$, Observable<number>>>

  const readings$: Observable<Reading> = of({ sensorId: 'a', value: 42 })
  const unique$ = readings$.pipe(distinct(reading => reading.sensorId))
  type Unique = Expect<Equal<typeof unique$, Observable<Reading>>>

  const values$ = readings$.pipe(distinct(reading => reading.sensorId), map(reading => reading.value))
  type Values = Expect<Equal<typeof values$, Observable<number>>>

  const explicit: MonoTypeOperatorFunction<Reading> = distinct<Reading, string>(reading => reading.sensorId)
  const reset$ = new Subject<void>()
  const withReset$ = readings$.pipe(distinct(undefined, reset$))
  type WithReset = Expect<Equal<typeof withReset$, Observable<Reading>>>

  const inputs = [
    of('reset'),
    ['reset'],
    Promise.resolve(),
    new Set([1]),
    (async function* () { yield 'reset' })(),
    new ReadableStream<string>()
  ] as const
  for (const resetSignal of inputs) {
    const output$ = readings$.pipe(distinct(reading => reading.sensorId, resetSignal))
    type Output = Expect<Equal<typeof output$, Observable<Reading>>>
  }
  void explicit
  // @ts-expect-error Selector must be a function.
  readings$.pipe(distinct('sensorId'))
  // @ts-expect-error Selector must operate on the source value type.
  readings$.pipe(distinct(reading => reading.missing))
  // @ts-expect-error Reset signal must be an ObservableInput.
  readings$.pipe(distinct(undefined, {}))
  // @ts-expect-error Type remains the source value type, not the key type.
  const keys$: Observable<string> = unique$
  void keys$
}
