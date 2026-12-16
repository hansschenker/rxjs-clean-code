import { of } from 'rxjs'
import type { Observable, OperatorFunction } from 'rxjs'
import { pairwise, map } from '../../src/index.js'

type Equal<A, B> =
  (<T>() => T extends A ? 1 : 2) extends (<T>() => T extends B ? 1 : 2) ? true : false
type Expect<T extends true> = T

export const verifyPairwiseTypes = (): void => {
  const readings$ = of(10, 12, 15)
  const pairs$ = readings$.pipe(pairwise())
  type Pairs = Expect<Equal<typeof pairs$, Observable<[number, number]>>>

  const changes$ = readings$.pipe(pairwise(), map(([previous, current]) => current - previous))
  type Changes = Expect<Equal<typeof changes$, Observable<number>>>

  const mixed$ = of('a', 4, undefined).pipe(pairwise())
  type Mixed = Expect<Equal<typeof mixed$, Observable<[string | number | undefined, string | number | undefined]>>>

  const operator: OperatorFunction<number, [number, number]> = pairwise<number>()
  const typed$: Observable<[number, number]> = readings$.pipe(operator)
  void typed$

  // @ts-expect-error No configuration arguments are accepted.
  pairwise('extra')
  // @ts-expect-error A pair stream is not a scalar stream.
  const scalar$: Observable<number> = pairs$
  // @ts-expect-error Both tuple elements have the source value type.
  const incompatible$: Observable<[number, string]> = pairs$
  void scalar$
  void incompatible$
}
