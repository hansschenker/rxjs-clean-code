// Educational refactoring of RxJS 7.8.2 pluck (Apache-2.0). See THIRD_PARTY_NOTICES.md.
import type { OperatorFunction } from 'rxjs'
import { map } from './map.js'

// Dynamic bracket access follows JavaScript property lookup semantics.
// The assertion describes access at this boundary, without coercing any value.
const readPropertyPath = (
  sourceValue: unknown,
  propertyPath: readonly PropertyKey[]
): unknown => {
  let currentValue = sourceValue

  for (const propertyKey of propertyPath) {
    currentValue = (currentValue as Record<PropertyKey, unknown> | null | undefined)?.[propertyKey]

    if (currentValue === undefined) {
      return undefined
    }
  }

  return currentValue
}

/** @deprecated Prefer map with optional chaining. Retained for RxJS 7.8.2. */
export function pluck<
  A,
  K1 extends keyof A
>(key1: K1): OperatorFunction<A, A[K1]>

/** @deprecated Prefer map with optional chaining. Retained for RxJS 7.8.2. */
export function pluck<
  A,
  K1 extends keyof A,
  K2 extends keyof A[K1]
>(key1: K1, key2: K2): OperatorFunction<A, A[K1][K2]>

/** @deprecated Prefer map with optional chaining. Retained for RxJS 7.8.2. */
export function pluck<
  A,
  K1 extends keyof A,
  K2 extends keyof A[K1],
  K3 extends keyof A[K1][K2]
>(key1: K1, key2: K2, key3: K3): OperatorFunction<A, A[K1][K2][K3]>

/** @deprecated Prefer map with optional chaining. Retained for RxJS 7.8.2. */
export function pluck<
  A,
  K1 extends keyof A,
  K2 extends keyof A[K1],
  K3 extends keyof A[K1][K2],
  K4 extends keyof A[K1][K2][K3]
>(key1: K1, key2: K2, key3: K3, key4: K4): OperatorFunction<A, A[K1][K2][K3][K4]>

/** @deprecated Prefer map with optional chaining. Retained for RxJS 7.8.2. */
export function pluck<
  A,
  K1 extends keyof A,
  K2 extends keyof A[K1],
  K3 extends keyof A[K1][K2],
  K4 extends keyof A[K1][K2][K3],
  K5 extends keyof A[K1][K2][K3][K4]
>(key1: K1, key2: K2, key3: K3, key4: K4, key5: K5): OperatorFunction<A, A[K1][K2][K3][K4][K5]>

/** @deprecated Prefer map with optional chaining. Retained for RxJS 7.8.2. */
export function pluck<
  A,
  K1 extends keyof A,
  K2 extends keyof A[K1],
  K3 extends keyof A[K1][K2],
  K4 extends keyof A[K1][K2][K3],
  K5 extends keyof A[K1][K2][K3][K4],
  K6 extends keyof A[K1][K2][K3][K4][K5]
>(key1: K1, key2: K2, key3: K3, key4: K4, key5: K5, key6: K6): OperatorFunction<A, A[K1][K2][K3][K4][K5][K6]>

/** @deprecated Prefer map with optional chaining. Retained for RxJS 7.8.2. */
export function pluck<
  A,
  K1 extends keyof A,
  K2 extends keyof A[K1],
  K3 extends keyof A[K1][K2],
  K4 extends keyof A[K1][K2][K3],
  K5 extends keyof A[K1][K2][K3][K4],
  K6 extends keyof A[K1][K2][K3][K4][K5]
>(key1: K1, key2: K2, key3: K3, key4: K4, key5: K5, key6: K6, ...remainingKeys: string[]): OperatorFunction<A, unknown>

/** @deprecated Prefer map with optional chaining. Retained for RxJS 7.8.2. */
export function pluck<A>(...propertyPath: string[]): OperatorFunction<A, unknown>

export function pluck<A>(...propertyPath: PropertyKey[]): OperatorFunction<A, unknown> {
  if (propertyPath.length === 0) {
    throw new Error('list of properties cannot be empty.')
  }

  return map(sourceValue => readPropertyPath(sourceValue, propertyPath))
}
