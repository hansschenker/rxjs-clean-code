// Educational refactoring of RxJS 7.8.2 map (Apache-2.0). See THIRD_PARTY_NOTICES.md.
import type { OperatorFunction } from 'rxjs'
import { connectSource, createOperator } from '../../connection/operator.js'

export type Projection<A, B> = (value: A, sourceIndex: number) => B

export function map<A, B>(
  project: Projection<A, B>
): OperatorFunction<A, B>

/** @deprecated Prefer capturing the context in a closure. */
export function map<A, B, Context>(
  project: (this: Context, value: A, sourceIndex: number) => B,
  context: Context
): OperatorFunction<A, B>

export function map<A, B>(
  project: Projection<A, B>,
  context?: unknown
): OperatorFunction<A, B> {
  return createOperator<A, B>((source$, destination) => {
    let sourceIndex = 0

    connectSource(source$, destination, {
      next: value => {
        const projectedValue: B = project.call(context, value, sourceIndex++)
        destination.next(projectedValue)
      }
    })
  })
}
