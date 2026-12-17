import { of, distinctUntilChanged as reference } from 'rxjs'
import type { Observable, MonoTypeOperatorFunction } from 'rxjs'
import { distinctUntilChanged, map } from '../../src/index.js'
import type { KeyComparator, KeySelector } from '../../src/index.js'

type Equal<A, B> =
  (<T>() => T extends A ? 1 : 2) extends (<T>() => T extends B ? 1 : 2) ? true : false
type Expect<T extends true> = T
type Reading = { sensorId: string; value: number }

export const verifyDistinctUntilChangedTypes = (): void => {
  const readings$: Observable<Reading> = of({ sensorId: 'a', value: 42 })
  const default$ = readings$.pipe(distinctUntilChanged())
  type Default = Expect<Equal<typeof default$, Observable<Reading>>>

  const byValue$ = readings$.pipe(distinctUntilChanged((previous, current) => {
    type Previous = Expect<Equal<typeof previous, Reading>>
    type Current = Expect<Equal<typeof current, Reading>>
    return previous.value === current.value
  }))
  type ByValue = Expect<Equal<typeof byValue$, Observable<Reading>>>

  const byKey$ = readings$.pipe(distinctUntilChanged((previous, current) => {
    // In TS 5.9.3, the earlier comparator is contextually typed as unknown
    // before the later selector has inferred K. Explicit annotation avoids this.
    type Previous = Expect<Equal<typeof previous, unknown>>
    type Current = Expect<Equal<typeof current, unknown>>
    return previous === current
  }, reading => reading.sensorId))
  type ByKey = Expect<Equal<typeof byKey$, Observable<Reading>>>
  const referenceByKey$ = readings$.pipe(reference((previous, current) => {
    type Previous = Expect<Equal<typeof previous, unknown>>
    type Current = Expect<Equal<typeof current, unknown>>
    return previous === current
  }, reading => reading.sensorId))
  type ReferenceByKey = Expect<Equal<typeof referenceByKey$, Observable<Reading>>>

  const compare: KeyComparator<string> = (previous, current) => previous === current
  const select: KeySelector<Reading, string> = reading => reading.sensorId
  const operator: MonoTypeOperatorFunction<Reading> =
    distinctUntilChanged<Reading, string>(compare, select)
  const values$ = readings$.pipe(operator, map(reading => reading.value))
  type Values = Expect<Equal<typeof values$, Observable<number>>>

  const undefined$ = of(undefined, 1, undefined).pipe(distinctUntilChanged())
  type UndefinedValues = Expect<Equal<typeof undefined$, Observable<number | undefined>>>

  // @ts-expect-error Comparator must be a function.
  readings$.pipe(distinctUntilChanged('sensorId'))
  // @ts-expect-error Invalid key property.
  readings$.pipe(distinctUntilChanged(compare, reading => reading.missing))
  // @ts-expect-error Comparator and selected key types disagree.
  readings$.pipe(distinctUntilChanged((previous: number, current: number) => previous === current, reading => reading.sensorId))
  // @ts-expect-error Invalid comparator property.
  readings$.pipe(distinctUntilChanged((previous, current) => previous.missing === current.sensorId))
  // @ts-expect-error The exact 7.8.2 two-argument overload requires a comparator.
  readings$.pipe(distinctUntilChanged(undefined, reading => reading.sensorId))
  // @ts-expect-error The reference signature has the same strict-mode limitation.
  readings$.pipe(reference(undefined, reading => reading.sensorId))
  // @ts-expect-error The output preserves source values, not selected keys.
  const keys$: Observable<string> = byKey$
  void keys$
}
