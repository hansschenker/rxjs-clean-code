import { of } from 'rxjs'
import type { Observable, OperatorFunction } from 'rxjs'
import { mapTo } from '../../src/index.js'

type Equal<A, B> =
  (<T>() => T extends A ? 1 : 2) extends (<T>() => T extends B ? 1 : 2) ? true : false
type Expect<T extends true> = T

export const verifyMapToTypes = (): void => {
  const numbers$ = of('one', 'two').pipe(mapTo(47))
  const strings$ = of(1, 2).pipe(mapTo('constant'))
  const undefined$ = of(1, 2).pipe(mapTo(undefined))
  const literal$ = of(1).pipe(mapTo<'ready'>('ready'))
  type NumericOutput = Expect<Equal<typeof numbers$, Observable<number>>>
  type StringOutput = Expect<Equal<typeof strings$, Observable<string>>>
  type UndefinedOutput = Expect<Equal<typeof undefined$, Observable<undefined>>>
  type LiteralOutput = Expect<Equal<typeof literal$, Observable<'ready'>>>

  const legacy: OperatorFunction<number, string> = mapTo<number, string>('x')
  const legacy$ = of(1).pipe(legacy)
  type LegacyOutput = Expect<Equal<typeof legacy$, Observable<string>>>

  // @ts-expect-error The constant argument is required.
  mapTo()
  // @ts-expect-error The output type follows the constant rather than the source.
  const invalid$: Observable<number> = strings$
  void invalid$
}
