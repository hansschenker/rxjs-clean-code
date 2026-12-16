// Educational refactoring of RxJS 7.8.2 mapTo (Apache-2.0). See THIRD_PARTY_NOTICES.md.
import type { OperatorFunction } from 'rxjs'
import { map } from './map.js'

/** @deprecated The 7.8.2 API recommends map(() => constantValue). */
export function mapTo<B>(constantValue: B): OperatorFunction<unknown, B>

/** @deprecated Retained for the 7.8.2 explicit input/output type overload. */
export function mapTo<A, B>(constantValue: B): OperatorFunction<A, B>

export function mapTo<B>(constantValue: B): OperatorFunction<unknown, B> {
  return map(() => constantValue)
}
