// Educational refactoring of RxJS 7.8.2 distinctUntilKeyChanged (Apache-2.0). See THIRD_PARTY_NOTICES.md.
import type { MonoTypeOperatorFunction } from 'rxjs'
import { distinctUntilChanged } from './distinctUntilChanged.js'
import type { KeyComparator } from './distinctUntilChanged.js'

export function distinctUntilKeyChanged<A>(
  propertyKey: keyof A
): MonoTypeOperatorFunction<A>

export function distinctUntilKeyChanged<A, K extends keyof A>(
  propertyKey: K,
  compareProperties: KeyComparator<A[K]>
): MonoTypeOperatorFunction<A>

export function distinctUntilKeyChanged<A, K extends keyof A>(
  propertyKey: K,
  compareProperties?: KeyComparator<A[K]>
): MonoTypeOperatorFunction<A> {
  return distinctUntilChanged<A>((previousValue, currentValue) => {
    // Read both properties when comparing; do not cache a projected key.
    const previousProperty: A[K] = previousValue[propertyKey]
    const currentProperty: A[K] = currentValue[propertyKey]

    return compareProperties
      ? compareProperties(previousProperty, currentProperty)
      : previousProperty === currentProperty
  })
}
