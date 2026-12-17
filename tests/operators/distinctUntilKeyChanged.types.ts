import { of, distinctUntilKeyChanged as reference } from 'rxjs'
import type { Observable, MonoTypeOperatorFunction } from 'rxjs'
import { distinctUntilKeyChanged, map } from '../../src/index.js'
import type { KeyComparator } from '../../src/index.js'

type Equal<A, B> =
  (<T>() => T extends A ? 1 : 2) extends (<T>() => T extends B ? 1 : 2) ? true : false
type Expect<T extends true> = T

type Reading = { sensorId: string; value: number; optional?: boolean }

export const verifyDistinctUntilKeyChangedTypes = (): void => {
  const readings$: Observable<Reading> = of({ sensorId: 'a', value: 42 })
  const default$ = readings$.pipe(distinctUntilKeyChanged('sensorId'))
  type Default = Expect<Equal<typeof default$, Observable<Reading>>>

  const byKey$ = readings$.pipe(distinctUntilKeyChanged('sensorId', (previous, current) => {
    type Previous = Expect<Equal<typeof previous, string>>
    type Current = Expect<Equal<typeof current, string>>
    return previous.toLowerCase() === current.toLowerCase()
  }))
  type ByKey = Expect<Equal<typeof byKey$, Observable<Reading>>>

  const reference$ = readings$.pipe(reference('sensorId', (previous, current) => {
    type Previous = Expect<Equal<typeof previous, string>>
    type Current = Expect<Equal<typeof current, string>>
    return previous === current
  }))
  type Reference = Expect<Equal<typeof reference$, Observable<Reading>>>

  const compare: KeyComparator<number> = (previous, current) => previous === current
  const operator: MonoTypeOperatorFunction<Reading> =
    distinctUntilKeyChanged<Reading, 'value'>('value', compare)
  const values$ = readings$.pipe(operator, map(reading => reading.value))
  type Values = Expect<Equal<typeof values$, Observable<number>>>

  const optional$ = readings$.pipe(distinctUntilKeyChanged('optional', (previous, current) => {
    type Previous = Expect<Equal<typeof previous, boolean | undefined>>
    type Current = Expect<Equal<typeof current, boolean | undefined>>
    return previous === current
  }))
  type Optional = Expect<Equal<typeof optional$, Observable<Reading>>>

  const symbol = Symbol('key')
  const symbol$ = of({ [symbol]: 'x' }).pipe(distinctUntilKeyChanged(symbol))
  type SymbolKey = Expect<Equal<typeof symbol$, Observable<{ [symbol]: string }>>>
  const numeric$ = of({ 0: 'x' }).pipe(distinctUntilKeyChanged(0))
  type NumericKey = Expect<Equal<typeof numeric$, Observable<{ 0: string }>>>

  // @ts-expect-error Property must exist on the source type.
  readings$.pipe(distinctUntilKeyChanged('missing'))
  // @ts-expect-error Property must exist even with a comparator.
  readings$.pipe(distinctUntilKeyChanged('missing', () => true))
  // @ts-expect-error Comparator type must match the selected property.
  readings$.pipe(distinctUntilKeyChanged('sensorId', compare))
  // @ts-expect-error Second overload requires a comparator when passed.
  readings$.pipe(distinctUntilKeyChanged('sensorId', undefined))
  // @ts-expect-error Output retains the full object type.
  const keys$: Observable<string> = byKey$
  void keys$
}
