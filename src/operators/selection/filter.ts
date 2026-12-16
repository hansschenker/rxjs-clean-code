// Educational refactoring of RxJS 7.8.2 filter (Apache-2.0). See THIRD_PARTY_NOTICES.md.
import type { MonoTypeOperatorFunction, OperatorFunction, TruthyTypesOf } from 'rxjs'
import { connectSource, createOperator } from '../../connection/operator.js'

export type Predicate<A> = (value: A, sourceIndex: number) => boolean
export type TypeGuard<A, B extends A> = (value: A, sourceIndex: number) => value is B

/** @deprecated Prefer capturing the context in a closure. */
export function filter<A, B extends A, Context>(
  predicate: (this: Context, value: A, sourceIndex: number) => value is B,
  context: Context
): OperatorFunction<A, B>

export function filter<A, B extends A>(
  predicate: TypeGuard<A, B>
): OperatorFunction<A, B>

export function filter<A>(
  predicate: BooleanConstructor
): OperatorFunction<A, TruthyTypesOf<A>>

/** @deprecated Prefer capturing the context in a closure. */
export function filter<A, Context>(
  predicate: (this: Context, value: A, sourceIndex: number) => boolean,
  context: Context
): MonoTypeOperatorFunction<A>

export function filter<A>(predicate: Predicate<A>): MonoTypeOperatorFunction<A>

export function filter<A>(
  predicate: Predicate<A>,
  context?: unknown
): MonoTypeOperatorFunction<A> {
  return createOperator<A, A>((source$, destination) => {
    let sourceIndex = 0

    connectSource(source$, destination, {
      next: value => {
        const accepted = predicate.call(context, value, sourceIndex++)
        if (accepted) {
          destination.next(value)
        }
      }
    })
  })
}
