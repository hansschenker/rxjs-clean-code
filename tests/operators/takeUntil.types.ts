import { of, Subject } from 'rxjs'
import type { MonoTypeOperatorFunction, Observable } from 'rxjs'
import { takeUntil, map } from '../../src/index.js'

type Equal<A, B> =
  (<T>() => T extends A ? 1 : 2) extends (<T>() => T extends B ? 1 : 2) ? true : false
type Expect<T extends true> = T
type Reading = { sensorId: string; value: number }

export const verifyTakeUntilTypes = (): void => {
  const readings$: Observable<Reading> = of({ sensorId: 'a', value: 42 })
  const stop$ = new Subject<void>()
  const result$ = readings$.pipe(takeUntil(stop$))
  type Result = Expect<Equal<typeof result$, Observable<Reading>>>

  const otherControl$ = of({ reason: 'finished', code: 1 })
  const other$ = readings$.pipe(takeUntil(otherControl$))
  type Other = Expect<Equal<typeof other$, Observable<Reading>>>

  const operator: MonoTypeOperatorFunction<Reading> = takeUntil<Reading>(stop$)
  const values$ = readings$.pipe(operator, map(reading => reading.value))
  type Values = Expect<Equal<typeof values$, Observable<number>>>

  const inputs = [
    ['stop'],
    Promise.resolve(),
    new Set([1]),
    (async function* () { yield 'stop' })(),
    new ReadableStream<string>()
  ] as const
  for (const control of inputs) {
    const output$ = readings$.pipe(takeUntil(control))
    type Output = Expect<Equal<typeof output$, Observable<Reading>>>
  }
  const mixed$ = of('a', 1, undefined).pipe(takeUntil(stop$))
  type Mixed = Expect<Equal<typeof mixed$, Observable<string | number | undefined>>>

  // @ts-expect-error An external control input is required.
  takeUntil()
  // @ts-expect-error A predicate is not an ObservableInput.
  readings$.pipe(takeUntil((reading: Reading) => reading.value < 10))
  // @ts-expect-error An arbitrary object is not an ObservableInput.
  readings$.pipe(takeUntil({ reason: 'stop' }))
  // @ts-expect-error Control values cannot change the data output type.
  const wrong$: Observable<string> = result$
  void wrong$
}
