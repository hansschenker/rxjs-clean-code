// Educational refactoring of RxJS 7.8.2 pairwise (Apache-2.0). See THIRD_PARTY_NOTICES.md.
import type { OperatorFunction } from 'rxjs'
import { connectSource, createOperator } from '../../connection/operator.js'

type PairwiseState<A> =
  | { readonly kind: 'empty' }
  | { readonly kind: 'ready'; readonly previousValue: A }

export function pairwise<A>(): OperatorFunction<A, [A, A]> {
  return createOperator<A, [A, A]>((source$, destination) => {
    let state: PairwiseState<A> = { kind: 'empty' }

    connectSource(source$, destination, {
      next: currentValue => {
        const previousState = state
        state = { kind: 'ready', previousValue: currentValue }

        if (previousState.kind === 'ready') {
          destination.next([previousState.previousValue, currentValue])
        }
      }
    })
  })
}
