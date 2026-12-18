// Educational refactoring of RxJS 7.8.2 takeWhile (Apache-2.0). See THIRD_PARTY_NOTICES.md.
import type { MonoTypeOperatorFunction, OperatorFunction, TruthyTypesOf } from 'rxjs'
import type { Predicate, TypeGuard } from '../selection/filter.js'
import { connectSource, createOperator } from '../../connection/operator.js'

export function takeWhile<A>(
  shouldContinue: BooleanConstructor,
  includeBoundaryValue: true
): MonoTypeOperatorFunction<A>

export function takeWhile<A>(
  shouldContinue: BooleanConstructor,
  includeBoundaryValue: false
): OperatorFunction<A, TruthyTypesOf<A>>

export function takeWhile<A>(
  shouldContinue: BooleanConstructor
): OperatorFunction<A, TruthyTypesOf<A>>

export function takeWhile<A, B extends A>(
  shouldContinue: TypeGuard<A, B>
): OperatorFunction<A, B>

export function takeWhile<A, B extends A>(
  shouldContinue: TypeGuard<A, B>,
  includeBoundaryValue: false
): OperatorFunction<A, B>

export function takeWhile<A>(
  shouldContinue: Predicate<A>,
  includeBoundaryValue?: boolean
): MonoTypeOperatorFunction<A>

export function takeWhile<A>(
  shouldContinue: Predicate<A>,
  includeBoundaryValue = false
): MonoTypeOperatorFunction<A> {
  return createOperator<A, A>((source$, destination) => {
    let sourceIndex = 0

    connectSource(source$, destination, {
      next: value => {
        const continues = shouldContinue(value, sourceIndex++)

        if (continues || includeBoundaryValue) {
          destination.next(value)
        }

        // The inclusive boundary is delivered before completion, as in 7.8.2.
        if (!continues) {
          destination.complete()
        }
      }
    })
  })
}
