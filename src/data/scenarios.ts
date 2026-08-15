import type { ScenarioMeta, SimEdge, SimNode, TopologySnapshot } from '../types'
import { assignPartitions } from '../lib/partitioner'

export const SCENARIOS: ScenarioMeta[] = [
  {
    id: 'partition-key',
    label: 'Particionamento por Key (Roteamento Exato)',
    hint: 'A mesma message key sempre cai na mesma partition (Murmur2). Ordem é garantida apenas dentro da partition.',
  },
  {
    id: 'consumer-groups',
    label: 'Consumer Groups (Publish / Subscribe)',
    hint: 'Cada consumer group recebe uma cópia de todas as mensagens. Offsets são independentes — o analogo Kafka do fanout.',
  },
  {
    id: 'rebalance',
    label: 'Rebalance & Paralelismo (1 partition = 1 consumer)',
    hint: 'No mesmo group, cada partition tem no máximo um consumidor. Extra consumers ficam ociosos. Sem key, o producer faz round-robin.',
  },
  {
    id: 'dlt-retention',
    label: 'Dead Letter Topic & Retention (TTL)',
    hint: 'Nack (commit manual) ou retention expirada envia o registro para o Dead Letter Topic. Consumir não apaga o log.',
  },
  {
    id: 'headers',
    label: 'Headers (Filtro por Metadados)',
    hint: 'Kafka NÃO roteia por headers no broker. O filtro acontece no consumidor — diferente do Headers Exchange do AMQP.',
  },
  {
    id: 'serverless',
    label: 'Kafka Serverless (Quotas & Hot Partition)',
    hint: 'MSK Serverless esconde brokers e escala capacidade. Você ainda desenha keys e partitions — hot key estoura a cota da partition.',
  },
]

function node(partial: Partial<SimNode> & Pick<SimNode, 'id' | 'kind' | 'name' | 'x' | 'y'>): SimNode {
  return {
    sent: 0,
    processed: 0,
    consumed: 0,
    failed: 0,
    skipped: 0,
    autoProduce: false,
    assignedPartitions: [],
    committed: {},
    status: 'idle',
    latencyMs: 700,
    commitMode: 'auto',
    ...partial,
  }
}

function applyGroupAssignment(nodes: SimNode[], topicId: string, groupId: string) {
  const topic = nodes.find((n) => n.id === topicId)
  const count = topic?.partitionCount ?? 0
  const members = nodes.filter((n) => n.kind === 'consumer' && n.groupId === groupId)
  const assignment = assignPartitions(
    count,
    members.map((m) => m.id),
  )
  for (const member of members) {
    member.assignedPartitions = assignment[member.id] ?? []
    member.status = member.assignedPartitions.length ? 'idle' : 'unassigned'
    member.committed = Object.fromEntries(member.assignedPartitions.map((p) => [p, 0]))
  }
}

function partitionNodes(topicId: string, topicName: string, ys: number[], xs = 56): SimNode[] {
  return ys.map((y, i) =>
    node({
      id: `${topicId}-p${i}`,
      kind: 'partition',
      name: `${topicName}-${i}`,
      x: xs,
      y,
      partitionIndex: i,
      parentTopicId: topicId,
    }),
  )
}

function partitionEdges(topicId: string, count: number, label: string): SimEdge[] {
  return Array.from({ length: count }, (_, i) => ({
    id: `e-${topicId}-p${i}`,
    from: topicId,
    to: `${topicId}-p${i}`,
    label,
    kind: 'route' as const,
  }))
}

function consumeEdges(topicId: string, consumers: { id: string; partitions: number[] }[]): SimEdge[] {
  const edges: SimEdge[] = []
  for (const c of consumers) {
    for (const p of c.partitions) {
      edges.push({
        id: `e-${topicId}-p${p}-${c.id}`,
        from: `${topicId}-p${p}`,
        to: c.id,
        label: 'consume',
        kind: 'consume',
      })
    }
  }
  return edges
}

export function buildScenario(id: ScenarioMeta['id']): TopologySnapshot {
  switch (id) {
    case 'partition-key':
      return keyed()
    case 'consumer-groups':
      return groups()
    case 'rebalance':
      return rebalance()
    case 'dlt-retention':
      return dlt()
    case 'headers':
      return headers()
    case 'serverless':
      return serverless()
  }
}

function keyed(): TopologySnapshot {
  const topicId = 'topic-orders'
  const nodes: SimNode[] = [
    node({ id: 'prod-api', kind: 'producer', name: 'API Backend', x: 10, y: 46 }),
    node({
      id: topicId,
      kind: 'topic',
      name: 'orders.events',
      topicName: 'orders.events',
      x: 32,
      y: 46,
      partitionCount: 3,
      retentionMs: 120_000,
    }),
    ...partitionNodes(topicId, 'orders.events', [18, 46, 74], 56),
    node({
      id: 'c-order',
      kind: 'consumer',
      name: 'Order Worker #1',
      x: 82,
      y: 18,
      groupId: 'order-service',
      commitMode: 'auto',
    }),
    node({
      id: 'c-pay',
      kind: 'consumer',
      name: 'Payment Worker #1',
      x: 82,
      y: 46,
      groupId: 'order-service',
      commitMode: 'auto',
    }),
    node({
      id: 'c-mail',
      kind: 'consumer',
      name: 'Mailer Worker #1',
      x: 82,
      y: 74,
      groupId: 'order-service',
      commitMode: 'manual',
      latencyMs: 1100,
    }),
  ]
  applyGroupAssignment(nodes, topicId, 'order-service')
  const members = nodes.filter((n) => n.groupId === 'order-service')
  const edges: SimEdge[] = [
    { id: 'e-prod', from: 'prod-api', to: topicId, label: 'produce', kind: 'produce' },
    ...partitionEdges(topicId, 3, 'hash(key) % 3'),
    ...consumeEdges(
      topicId,
      members.map((m) => ({ id: m.id, partitions: m.assignedPartitions })),
    ),
  ]
  return { nodes, edges, records: [], roundRobin: { [topicId]: 0 } }
}

function groups(): TopologySnapshot {
  const topicId = 'topic-notify'
  const nodes: SimNode[] = [
    node({ id: 'prod-api', kind: 'producer', name: 'Checkout API', x: 10, y: 46 }),
    node({
      id: topicId,
      kind: 'topic',
      name: 'notifications',
      topicName: 'notifications',
      x: 32,
      y: 46,
      partitionCount: 3,
      retentionMs: 120_000,
    }),
    ...partitionNodes(topicId, 'notifications', [18, 46, 74], 54),
    node({
      id: 'c-email',
      kind: 'consumer',
      name: 'Email Service',
      x: 82,
      y: 18,
      groupId: 'email-service',
    }),
    node({
      id: 'c-push',
      kind: 'consumer',
      name: 'Push Service',
      x: 82,
      y: 46,
      groupId: 'push-service',
    }),
    node({
      id: 'c-audit',
      kind: 'consumer',
      name: 'Audit Service',
      x: 82,
      y: 74,
      groupId: 'audit-service',
      commitMode: 'manual',
    }),
  ]
  for (const g of ['email-service', 'push-service', 'audit-service']) {
    applyGroupAssignment(nodes, topicId, g)
  }
  const consumers = nodes.filter((n) => n.kind === 'consumer')
  const edges: SimEdge[] = [
    { id: 'e-prod', from: 'prod-api', to: topicId, label: 'produce', kind: 'produce' },
    ...partitionEdges(topicId, 3, 'hash(key) % 3'),
    ...consumeEdges(
      topicId,
      consumers.map((m) => ({ id: m.id, partitions: m.assignedPartitions })),
    ),
  ]
  return { nodes, edges, records: [], roundRobin: { [topicId]: 0 } }
}

function rebalance(): TopologySnapshot {
  const topicId = 'topic-jobs'
  const nodes: SimNode[] = [
    node({ id: 'prod-api', kind: 'producer', name: 'Job Publisher', x: 10, y: 46 }),
    node({
      id: topicId,
      kind: 'topic',
      name: 'jobs.run',
      topicName: 'jobs.run',
      x: 32,
      y: 46,
      partitionCount: 3,
      retentionMs: 180_000,
    }),
    ...partitionNodes(topicId, 'jobs.run', [18, 46, 74], 56),
    node({
      id: 'c-a',
      kind: 'consumer',
      name: 'Worker #1',
      x: 82,
      y: 28,
      groupId: 'job-workers',
    }),
    node({
      id: 'c-b',
      kind: 'consumer',
      name: 'Worker #2',
      x: 82,
      y: 64,
      groupId: 'job-workers',
    }),
  ]
  applyGroupAssignment(nodes, topicId, 'job-workers')
  const members = nodes.filter((n) => n.groupId === 'job-workers')
  const edges: SimEdge[] = [
    { id: 'e-prod', from: 'prod-api', to: topicId, label: 'produce', kind: 'produce' },
    ...partitionEdges(topicId, 3, 'round-robin | hash(key)'),
    ...consumeEdges(
      topicId,
      members.map((m) => ({ id: m.id, partitions: m.assignedPartitions })),
    ),
  ]
  return { nodes, edges, records: [], roundRobin: { [topicId]: 0 } }
}

function dlt(): TopologySnapshot {
  const topicId = 'topic-payments'
  const dltId = 'dlt-payments'
  const nodes: SimNode[] = [
    node({ id: 'prod-api', kind: 'producer', name: 'Payments API', x: 8, y: 38 }),
    node({
      id: topicId,
      kind: 'topic',
      name: 'payments.process',
      topicName: 'payments.process',
      x: 28,
      y: 38,
      partitionCount: 2,
      retentionMs: 8_000,
    }),
    ...partitionNodes(topicId, 'payments.process', [18, 52], 50),
    node({
      id: 'c-pay',
      kind: 'consumer',
      name: 'Payment Worker #1',
      x: 76,
      y: 18,
      groupId: 'payments',
      commitMode: 'manual',
      latencyMs: 900,
    }),
    node({
      id: dltId,
      kind: 'dlt',
      name: 'payments.dlt',
      topicName: 'payments.dlt',
      x: 76,
      y: 68,
      partitionCount: 1,
    }),
  ]
  applyGroupAssignment(nodes, topicId, 'payments')
  const members = nodes.filter((n) => n.groupId === 'payments')
  const edges: SimEdge[] = [
    { id: 'e-prod', from: 'prod-api', to: topicId, label: 'produce', kind: 'produce' },
    ...partitionEdges(topicId, 2, 'hash(key) % 2'),
    ...consumeEdges(
      topicId,
      members.map((m) => ({ id: m.id, partitions: m.assignedPartitions })),
    ),
    { id: 'e-dlt-0', from: `${topicId}-p0`, to: dltId, label: 'nack / TTL', kind: 'dlt' },
    { id: 'e-dlt-1', from: `${topicId}-p1`, to: dltId, label: 'nack / TTL', kind: 'dlt' },
  ]
  return { nodes, edges, records: [], roundRobin: { [topicId]: 0 } }
}

function headers(): TopologySnapshot {
  const topicId = 'topic-events'
  const nodes: SimNode[] = [
    node({ id: 'prod-api', kind: 'producer', name: 'Event Gateway', x: 10, y: 46 }),
    node({
      id: topicId,
      kind: 'topic',
      name: 'domain.events',
      topicName: 'domain.events',
      x: 32,
      y: 46,
      partitionCount: 3,
      retentionMs: 120_000,
    }),
    ...partitionNodes(topicId, 'domain.events', [18, 46, 74], 54),
    node({
      id: 'c-order',
      kind: 'consumer',
      name: 'Orders App',
      x: 82,
      y: 18,
      groupId: 'orders-app',
      headerFilter: { 'event-type': 'order.created' },
    }),
    node({
      id: 'c-pay',
      kind: 'consumer',
      name: 'Payments App',
      x: 82,
      y: 46,
      groupId: 'payments-app',
      headerFilter: { 'event-type': 'payment.paid' },
    }),
    node({
      id: 'c-mail',
      kind: 'consumer',
      name: 'Mailer App',
      x: 82,
      y: 74,
      groupId: 'mailer-app',
      headerFilter: { 'event-type': 'email.send' },
      commitMode: 'manual',
    }),
  ]
  for (const g of ['orders-app', 'payments-app', 'mailer-app']) {
    applyGroupAssignment(nodes, topicId, g)
  }
  const consumers = nodes.filter((n) => n.kind === 'consumer')
  const edges: SimEdge[] = [
    { id: 'e-prod', from: 'prod-api', to: topicId, label: 'produce', kind: 'produce' },
    ...partitionEdges(topicId, 3, 'key → partition'),
    ...consumeEdges(
      topicId,
      consumers.map((m) => ({ id: m.id, partitions: m.assignedPartitions })),
    ),
  ]
  return { nodes, edges, records: [], roundRobin: { [topicId]: 0 } }
}

function serverless(): TopologySnapshot {
  const topicId = 'topic-orders'
  const nodes: SimNode[] = [
    node({ id: 'prod-api', kind: 'producer', name: 'API Backend', x: 10, y: 30 }),
    node({
      id: topicId,
      kind: 'topic',
      name: 'orders.events',
      topicName: 'orders.events',
      x: 34,
      y: 46,
      partitionCount: 3,
      retentionMs: 120_000,
      serverless: true,
    }),
    ...partitionNodes(topicId, 'orders.events', [18, 46, 74], 58),
    node({
      id: 'c-svc',
      kind: 'consumer',
      name: 'Order Service',
      x: 84,
      y: 28,
      groupId: 'order-service',
    }),
    node({
      id: 'c-bi',
      kind: 'consumer',
      name: 'Analytics',
      x: 84,
      y: 64,
      groupId: 'analytics',
    }),
  ]
  applyGroupAssignment(nodes, topicId, 'order-service')
  applyGroupAssignment(nodes, topicId, 'analytics')
  const consumers = nodes.filter((n) => n.kind === 'consumer')
  const edges: SimEdge[] = [
    { id: 'e-prod', from: 'prod-api', to: topicId, label: 'produce', kind: 'produce' },
    ...partitionEdges(topicId, 3, 'key → partition'),
    ...consumeEdges(
      topicId,
      consumers.map((m) => ({ id: m.id, partitions: m.assignedPartitions })),
    ),
  ]
  return { nodes, edges, records: [], roundRobin: { [topicId]: 0 } }
}

export function rebuildConsumeEdges(nodes: SimNode[], edges: SimEdge[]): SimEdge[] {
  const kept = edges.filter((e) => e.kind !== 'consume')
  const topics = nodes.filter((n) => n.kind === 'topic')
  const extra: SimEdge[] = []
  for (const topic of topics) {
    const consumers = nodes.filter((n) => n.kind === 'consumer')
    extra.push(
      ...consumeEdges(
        topic.id,
        consumers.map((m) => ({ id: m.id, partitions: m.assignedPartitions })),
      ),
    )
  }
  return [...kept, ...extra]
}
