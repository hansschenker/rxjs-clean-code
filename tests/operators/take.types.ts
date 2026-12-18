import { of } from 'rxjs'
import type { MonoTypeOperatorFunction, Observable } from 'rxjs'
import { take, map, filter } from '../../src/index.js'

type Equal<A, B> =
  (<T>() => T extends A ? 1 : 2) extends (<T>() => T extends B ? 1 : 2) ? true : false
type Expect<T extends true> = T
type Reading = { sensorId: string; value: number }

export const verifyTakeTypes = (): void => {
  const numbers$ = of(1, 2, 3).pipe(take(2))
  type Numbers = Expect<Equal<typeof numbers$, Observable<number>>>

  const readings$: Observable<Reading> = of({ sensorId: 'a', value: 42 })
  const first$ = readings$.pipe(take(1))
  type First = Expect<Equal<typeof first$, Observable<Reading>>>

  const empty$ = readings$.pipe(take(0))
  type Empty = Expect<Equal<typeof empty$, Observable<Reading>>>

  const operator: MonoTypeOperatorFunction<Reading> = take<Reading>(2)
  const values$ = readings$.pipe(
    filter(reading => reading.value > 0),
    operator,
    map(reading => reading.value)
  )
  type Values = Expect<Equal<typeof values$, Observable<number>>>

  const mixed$ = of('a', 1, undefined).pipe(take(1))
  type Mixed = Expect<Equal<typeof mixed$, Observable<string | number | undefined>>>

  // @ts-expect-error Count is mandatory.
  take()
  // @ts-expect-error Count must be numeric.
  readings$.pipe(take('2'))
  // @ts-expect-error The source element type is preserved.
  const wrong$: Observable<string> = first$
  void wrong$
}
