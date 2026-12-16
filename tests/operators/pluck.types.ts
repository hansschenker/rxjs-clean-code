import { of } from 'rxjs'
import type { Observable } from 'rxjs'
import { pluck } from '../../src/index.js'

type Equal<A, B> =
  (<T>() => T extends A ? 1 : 2) extends (<T>() => T extends B ? 1 : 2) ? true : false
type Expect<T extends true> = T

export const verifyPluckTypes = (): void => {
  const one$ = of({ name: 'a' }).pipe(pluck('name'))
  const two$ = of({ a: { name: 'a' } }).pipe(pluck('a', 'name'))
  const three$ = of({ a: { b: { name: 'a' } } }).pipe(pluck('a', 'b', 'name'))
  const four$ = of({ a: { b: { c: { name: 'a' } } } }).pipe(pluck('a', 'b', 'c', 'name'))
  const five$ = of({ a: { b: { c: { d: { name: 'a' } } } } }).pipe(pluck('a', 'b', 'c', 'd', 'name'))
  const six$ = of({ a: { b: { c: { d: { e: { name: 'a' } } } } } }).pipe(pluck('a', 'b', 'c', 'd', 'e', 'name'))
  const seven$ = of({ a: { b: { c: { d: { e: { f: { name: 'a' } } } } } } }).pipe(pluck('a', 'b', 'c', 'd', 'e', 'f', 'name'))
  type One = Expect<Equal<typeof one$, Observable<string>>>
  type Two = Expect<Equal<typeof two$, Observable<string>>>
  type Three = Expect<Equal<typeof three$, Observable<string>>>
  type Four = Expect<Equal<typeof four$, Observable<string>>>
  type Five = Expect<Equal<typeof five$, Observable<string>>>
  type Six = Expect<Equal<typeof six$, Observable<string>>>
  type Seven = Expect<Equal<typeof seven$, Observable<unknown>>>

  const missing$ = of({ name: 'a' }).pipe(pluck('missing'))
  type Missing = Expect<Equal<typeof missing$, Observable<unknown>>>
  const dynamicPath = ['a', 'name']
  const dynamic$ = of({ a: { name: 'a' } }).pipe(pluck(...dynamicPath))
  type Dynamic = Expect<Equal<typeof dynamic$, Observable<unknown>>>
  const array$ = of(['a']).pipe(pluck(0))
  type ArrayIndex = Expect<Equal<typeof array$, Observable<string>>>
  const symbol = Symbol('key')
  const symbol$ = of({ [symbol]: 'a' }).pipe(pluck(symbol))
  type SymbolKey = Expect<Equal<typeof symbol$, Observable<string>>>

  // A 7.8.2 compatibility limitation: the string fallback accepts an empty path,
  // although operator construction throws if actually called.
  const empty$ = of({ name: 'a' }).pipe(pluck())
  type Empty = Expect<Equal<typeof empty$, Observable<unknown>>>

  // @ts-expect-error Numeric key is unrelated to the input object's key set.
  of({ name: 'a' }).pipe(pluck(1))
  // @ts-expect-error An unknown property path does not prove a numeric result.
  const invalid$: Observable<number> = missing$
  void invalid$
}
