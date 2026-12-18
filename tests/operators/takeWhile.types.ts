import { of, takeWhile as reference } from 'rxjs'
import type { Observable, MonoTypeOperatorFunction } from 'rxjs'
import { takeWhile, map } from '../../src/index.js'

type Equal<A, B> =
  (<T>() => T extends A ? 1 : 2) extends (<T>() => T extends B ? 1 : 2) ? true : false
type Expect<T extends true> = T
type Value = string | number

export const verifyTakeWhileTypes = (): void => {
  const values$: Observable<Value> = of('a', 1)
  const isString = (value: Value): value is string => typeof value === 'string'

  const strings$ = values$.pipe(takeWhile(isString))
  type Strings = Expect<Equal<typeof strings$, Observable<string>>>
  const exclusive$ = values$.pipe(takeWhile(isString, false))
  type Exclusive = Expect<Equal<typeof exclusive$, Observable<string>>>
  const inclusive$ = values$.pipe(takeWhile(isString, true))
  type Inclusive = Expect<Equal<typeof inclusive$, Observable<Value>>>

  const inferred$ = values$.pipe(takeWhile(value => typeof value === 'number'))
  type Inferred = Expect<Equal<typeof inferred$, Observable<number>>>
  const referenceInferred$ = values$.pipe(reference(value => typeof value === 'number'))
  type ReferenceInferred = Expect<Equal<typeof referenceInferred$, Observable<number>>>
  const ordinary$ = values$.pipe(takeWhile((value): boolean => typeof value === 'number'))
  type Ordinary = Expect<Equal<typeof ordinary$, Observable<Value>>>

  const literal$ = of(false as const, 0 as const, 0n as const, '' as const, 'hi' as const, null, undefined)
  type Literal = false | 0 | 0n | '' | 'hi' | null | undefined
  const truthy$ = literal$.pipe(takeWhile(Boolean))
  type Truthy = Expect<Equal<typeof truthy$, Observable<'hi'>>>
  const truthyExclusive$ = literal$.pipe(takeWhile(Boolean, false))
  type TruthyExclusive = Expect<Equal<typeof truthyExclusive$, Observable<'hi'>>>
  const truthyInclusive$ = literal$.pipe(takeWhile(Boolean, true))
  type TruthyInclusive = Expect<Equal<typeof truthyInclusive$, Observable<Literal>>>
  const allFalsy$ = of(false as const, 0 as const, 0n as const, '' as const, null, undefined).pipe(takeWhile(Boolean))
  type AllFalsy = Expect<Equal<typeof allFalsy$, Observable<never>>>
  const alwaysFalse$ = of(1, 2, 3).pipe(takeWhile(() => false as const))
  type AlwaysFalse = Expect<Equal<typeof alwaysFalse$, Observable<number>>>

  const indexed: MonoTypeOperatorFunction<Value> = takeWhile<Value>((value, sourceIndex): boolean => {
    type Index = Expect<Equal<typeof sourceIndex, number>>
    type Input = Expect<Equal<typeof value, Value>>
    return sourceIndex < 2
  })
  const lengths$ = values$.pipe(indexed, takeWhile(isString), map(value => value.length))
  type Lengths = Expect<Equal<typeof lengths$, Observable<number>>>

  // @ts-expect-error A predicate is required.
  takeWhile()
  // @ts-expect-error Predicate must return boolean.
  values$.pipe(takeWhile(() => 'yes'))
  // @ts-expect-error Inclusive type-guard output can contain the rejected subtype.
  const invalid$: Observable<string> = inclusive$
  // @ts-expect-error The inclusive parameter must be boolean.
  values$.pipe(takeWhile(isString, 'true'))
  void invalid$
}
