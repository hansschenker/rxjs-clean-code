// Educational refactoring of RxJS 7.8.2 tap (Apache-2.0). See THIRD_PARTY_NOTICES.md.
import type { MonoTypeOperatorFunction, TapObserver } from 'rxjs'
export type { TapObserver } from 'rxjs'
import { identity } from '../../composition/identity.js'
import { connectSource, createOperator } from '../../connection/operator.js'

export type NextEffect<A> = (value: A) => void
type ErrorEffect = TapObserver<never>['error']
type CompleteEffect = () => void

// Positional callbacks in 7.8.2 can contain null or undefined.
type Effects<A> = {
  [K in keyof TapObserver<A>]?: TapObserver<A>[K] | null | undefined
}

const normalizeEffects = <A>(
  observerOrNext: Partial<TapObserver<A>> | NextEffect<A> | null | undefined,
  error: ErrorEffect | null | undefined,
  complete: CompleteEffect | null | undefined
): Effects<A> | null | undefined => {
  if (typeof observerOrNext === 'function' || error || complete) {
    // The positional overload accepts a next callback or an absent value.
    return { next: observerOrNext as NextEffect<A> | null | undefined, error, complete }
  }
  return observerOrNext
}

export function tap<A>(
  observerOrNext?: Partial<TapObserver<A>> | NextEffect<A>
): MonoTypeOperatorFunction<A>

/** @deprecated Pass a partial TapObserver instead of positional callbacks. */
export function tap<A>(
  next?: NextEffect<A> | null,
  error?: ErrorEffect | null,
  complete?: CompleteEffect | null
): MonoTypeOperatorFunction<A>

export function tap<A>(
  observerOrNext?: Partial<TapObserver<A>> | NextEffect<A> | null,
  error?: ErrorEffect | null,
  complete?: CompleteEffect | null
): MonoTypeOperatorFunction<A> {
  const effects = normalizeEffects(observerOrNext, error, complete)

  if (!effects) {
    return identity
  }

  return createOperator<A, A>((source$, destination) => {
    effects.subscribe?.()
    let sourceTerminated = false

    connectSource(source$, destination, {
      next: value => {
        effects.next?.(value)
        destination.next(value)
      },
      error: reason => {
        sourceTerminated = true
        effects.error?.(reason)
        destination.error(reason)
      },
      complete: () => {
        sourceTerminated = true
        effects.complete?.()
        destination.complete()
      },
      finalize: () => {
        if (!sourceTerminated) {
          effects.unsubscribe?.()
        }
        effects.finalize?.()
      }
    })
  })
}
