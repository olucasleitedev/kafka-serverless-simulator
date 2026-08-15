/**
 * Kafka DefaultPartitioner uses Murmur2, then (hash & 0x7fffffff) % numPartitions.
 * Teaching model — enough to keep the same key on the same partition.
 */
const SEED = 0x9747b28c
const M = 0x5bd1e995
const R = 24

export function murmur2(key: string): number {
  const data = new TextEncoder().encode(key)
  const length = data.length
  let h = (SEED ^ length) >>> 0
  const length4 = length >> 2

  for (let i = 0; i < length4; i++) {
    const i4 = i << 2
    let k =
      (data[i4] & 0xff) |
      ((data[i4 + 1] & 0xff) << 8) |
      ((data[i4 + 2] & 0xff) << 16) |
      ((data[i4 + 3] & 0xff) << 24)
    k = Math.imul(k, M)
    k ^= k >>> R
    k = Math.imul(k, M)
    h = Math.imul(h, M) ^ k
  }

  const offset = length4 << 2
  const remaining = length % 4
  if (remaining === 3) h ^= (data[offset + 2] & 0xff) << 16
  if (remaining >= 2) h ^= (data[offset + 1] & 0xff) << 8
  if (remaining >= 1) {
    h ^= data[offset] & 0xff
    h = Math.imul(h, M)
  }

  h ^= h >>> 13
  h = Math.imul(h, M)
  h ^= h >>> 15
  return h >>> 0
}

export function partitionForKey(key: string, numPartitions: number): number {
  if (numPartitions <= 0) return 0
  return (murmur2(key) & 0x7fffffff) % numPartitions
}

export function assignPartitions(
  partitionCount: number,
  consumerIds: string[],
): Record<string, number[]> {
  const assignment: Record<string, number[]> = {}
  for (const id of consumerIds) assignment[id] = []
  if (consumerIds.length === 0 || partitionCount <= 0) return assignment

  for (let p = 0; p < partitionCount; p++) {
    assignment[consumerIds[p % consumerIds.length]].push(p)
  }
  return assignment
}

export function matchesHeaderFilter(
  headers: Record<string, string>,
  filter?: Record<string, string>,
): boolean {
  if (!filter || Object.keys(filter).length === 0) return true
  return Object.entries(filter).every(([k, v]) => headers[k] === v)
}
