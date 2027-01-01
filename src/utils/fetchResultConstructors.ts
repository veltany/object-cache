

import type { Tag } from "../types";
import {  definedOnly } from './../core/lib/utils';

/** Helper constructors for fetcher results. */
export function fetched<T>(
  value: T,
  overrides?: { readonly ttlMs?: number; readonly staleTtlMs?: number; readonly tags?: readonly Tag[] },
): { readonly kind: 'value'; readonly value: T; readonly ttlMs?: number; readonly staleTtlMs?: number; readonly tags?: readonly Tag[] } {
  return { kind: 'value', value, ...definedOnly(overrides) };
}

export function notFound<T = never>(): { readonly kind: 'not-found' } & { readonly _t?: T } {
  return { kind: 'not-found' };
}

export function uncacheable<T>(value: T): { readonly kind: 'uncacheable'; readonly value: T } {
  return { kind: 'uncacheable', value };
}
