import type { Observable, Subscriber } from 'rxjs'
import { createOperatorSubscriber } from 'rxjs/internal/operators/OperatorSubscriber'

// The only boundary to the version-pinned RxJS 7.8.2 operator machinery.
export { operate as createOperator } from 'rxjs/internal/util/lift'

export type SourceHandlers<A> = {
  readonly next: (value: A) => void
  readonly complete?: () => void
  readonly error?: (error: unknown) => void
  readonly finalize?: () => void
}

// The intermediate subscriber belongs to the downstream subscriber before
// the source starts. This preserves cancellation even for synchronous sources.
export const connectSource = <A, B>(
  source$: Observable<A>,
  destination: Subscriber<B>,
  handlers: SourceHandlers<A>
): void => {
  source$.subscribe(createOperatorSubscriber<A>(
    destination,
    handlers.next,
    handlers.complete,
    handlers.error,
    handlers.finalize
  ))
}
