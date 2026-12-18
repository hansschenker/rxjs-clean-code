// Educational refactoring of RxJS 7.8.2 takeUntil (Apache-2.0). See THIRD_PARTY_NOTICES.md.
import { from } from 'rxjs'
import type { MonoTypeOperatorFunction, ObservableInput } from 'rxjs'
import { connectSource, createOperator } from '../../connection/operator.js'

export function takeUntil<A>(
  stopSignal: ObservableInput<unknown>
): MonoTypeOperatorFunction<A> {
  return createOperator<A, A>((data$, destination) => {
    const control$ = from(stopSignal)

    // Establish the lifetime control before activating the data source.
    connectSource(control$, destination, {
      next: () => destination.complete(),
      complete: () => undefined
    })

    // A synchronous control next or error may already have closed the result.
    if (!destination.closed) {
      data$.subscribe(destination)
    }
  })
}
