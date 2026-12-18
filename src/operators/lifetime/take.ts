// Educational refactoring of RxJS 7.8.2 take (Apache-2.0). See THIRD_PARTY_NOTICES.md.
import { EMPTY } from 'rxjs'
import type { MonoTypeOperatorFunction } from 'rxjs'
import { connectSource, createOperator } from '../../connection/operator.js'

export function take<A>(maximumCount: number): MonoTypeOperatorFunction<A> {
  if (maximumCount <= 0) {
    return () => EMPTY
  }

  return createOperator<A, A>((source$, destination) => {
    let receivedCount = 0

    connectSource(source$, destination, {
      next: value => {
        receivedCount += 1

        if (receivedCount <= maximumCount) {
          destination.next(value)

          // Re-read the counter after delivery: downstream may have reentered.
          if (maximumCount <= receivedCount) {
            destination.complete()
          }
        }
      }
    })
  })
}
