// Educational refactoring of RxJS 7.8.2 distinctUntilChanged (Apache-2.0). See THIRD_PARTY_NOTICES.md.
import type { MonoTypeOperatorFunction } from 'rxjs'
import { identity } from '../../composition/identity.js'
import { connectSource, createOperator } from '../../connection/operator.js'

export type KeyComparator<K> = (previousKey: K, currentKey: K) => boolean
export type KeySelector<A, K> = (value: A) => K

type ChangeState<K> =
  | { readonly kind: 'empty' }
  | { readonly kind: 'ready'; readonly lastEmittedKey: K }

const strictlyEqual = <K>(previousKey: K, currentKey: K): boolean =>
  previousKey === currentKey

export function distinctUntilChanged<A>(
  compareKeys?: KeyComparator<A>
): MonoTypeOperatorFunction<A>

export function distinctUntilChanged<A, K>(
  compareKeys: KeyComparator<K>,
  selectKey: KeySelector<A, K>
): MonoTypeOperatorFunction<A>

export function distinctUntilChanged<A, K>(
  compareKeys?: KeyComparator<K>,
  // Without a selector, the first public overload guarantees K is A.
  selectKey: KeySelector<A, K> = identity as KeySelector<A, K>
): MonoTypeOperatorFunction<A> {
  const keysEqual = compareKeys ?? strictlyEqual

  return createOperator<A, A>((source$, destination) => {
    let state: ChangeState<K> = { kind: 'empty' }

    connectSource(source$, destination, {
      next: value => {
        const currentKey = selectKey(value)
        if (state.kind === 'ready' && keysEqual(state.lastEmittedKey, currentKey)) return

        state = { kind: 'ready', lastEmittedKey: currentKey }
        destination.next(value)
      }
    })
  })
}
