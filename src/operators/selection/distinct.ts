// Educational refactoring of RxJS 7.8.2 distinct (Apache-2.0). See THIRD_PARTY_NOTICES.md.
import { from } from 'rxjs'
import type { MonoTypeOperatorFunction, ObservableInput } from 'rxjs'
import { connectSource, createOperator } from '../../connection/operator.js'

export function distinct<A, K>(
  selectKey?: (value: A) => K,
  resetSignal?: ObservableInput<unknown>
): MonoTypeOperatorFunction<A> {
  return createOperator<A, A>((source$, destination) => {
    const seenKeys = new Set<A | K>()

    connectSource(source$, destination, {
      next: value => {
        const key = selectKey ? selectKey(value) : value
        if (seenKeys.has(key)) return

        seenKeys.add(key)
        destination.next(value)
      }
    })

    // Preserve 7.8.2 connection order, including synchronous sources.
    if (resetSignal) {
      connectSource(from(resetSignal), destination, {
        next: () => seenKeys.clear(),
        complete: () => undefined
      })
    }
  })
}
