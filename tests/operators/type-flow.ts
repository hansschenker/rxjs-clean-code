import { of } from 'rxjs'
import type { Observable, OperatorFunction, MonoTypeOperatorFunction } from 'rxjs'
import { map, filter, tap } from '../../src/index.js'

type Equal<A, B> =
  (<T>() => T extends A ? 1 : 2) extends (<T>() => T extends B ? 1 : 2) ? true : false
type Expect<T extends true> = T

// This function is type-checked without running its negative test cases.
export const verifyOperatorTypes = (
  numbers$: Observable<number>,
  mixed$: Observable<number | string>,
  nullable$: Observable<number | null | undefined>,
  falsy$: Observable<false | 0 | ''>
): void => {
  const labels$ = numbers$.pipe(map((value, index) => `${index}:${value.toFixed()}`))
  type MapType = Expect<Equal<typeof labels$, Observable<string>>>

  const selected$ = mixed$.pipe(filter((value): value is number => typeof value === 'number'))
  type FilterGuardType = Expect<Equal<typeof selected$, Observable<number>>>

  const truthy$ = nullable$.pipe(filter(Boolean))
  type BooleanType = Expect<Equal<typeof truthy$, Observable<number>>>
  const empty$ = falsy$.pipe(filter(Boolean))
  type FalsyType = Expect<Equal<typeof empty$, Observable<never>>>

  const regular$ = numbers$.pipe(filter((value, index): boolean => value > index))
  type FilterType = Expect<Equal<typeof regular$, Observable<number>>>

  const observed$ = labels$.pipe(tap(value => value.toUpperCase()))
  type TapType = Expect<Equal<typeof observed$, Observable<string>>>
  const unchanged$ = labels$.pipe(tap())
  type TapIdentityType = Expect<Equal<typeof unchanged$, Observable<string>>>

  const projected: OperatorFunction<number, string> = map(value => value.toString())
  const selected: MonoTypeOperatorFunction<number> = filter(value => value > 0)
  const observed: MonoTypeOperatorFunction<number> = tap({ next: value => value.toFixed() })

  const context = { factor: 2 }
  const fromContext$ = numbers$.pipe(
    map(function (value: number) { return value * this.factor }, context)
  )
  type MapContextType = Expect<Equal<typeof fromContext$, Observable<number>>>
  const guardedWithContext$ = mixed$.pipe(
    filter(function (value: number | string): value is number {
      return typeof value === 'number' && value > this.factor
    }, context)
  )
  type GuardContextType = Expect<Equal<typeof guardedWithContext$, Observable<number>>>

  const union$ = of('one', 'two')
  const composed$ = union$.pipe(map(value => value.length), filter(value => value > 2), tap())
  type ComposedType = Expect<Equal<typeof composed$, Observable<number>>>

  // @ts-expect-error The projector must accept source numbers.
  numbers$.pipe(map((value: string) => value.length))
  // @ts-expect-error The predicate must accept source numbers.
  numbers$.pipe(filter((value: string) => value.length > 0))
  // @ts-expect-error Tap receives the existing number type.
  numbers$.pipe(tap((value: string) => value.toUpperCase()))
  // @ts-expect-error map requires a projection.
  map()
  // @ts-expect-error filter requires a predicate.
  filter()
  // @ts-expect-error tap cannot change the source value type.
  const invalid$: Observable<string> = numbers$.pipe(tap(value => value.toString()))
  void [projected, selected, observed, invalid$]
}
