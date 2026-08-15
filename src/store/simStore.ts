import { create } from 'zustand'
import { MESSAGE_PRESETS } from '../data/presets'
import { buildScenario, rebuildConsumeEdges, SCENARIOS } from '../data/scenarios'
import { uid } from '../lib/id'
import { assignPartitions, matchesHeaderFilter, partitionForKey } from '../lib/partitioner'
import type {
  CommitMode,
  FlyingPacket,
  LogEntry,
  NodeKind,
  PublishForm,
  ScenarioId,
  SimEdge,
  SimNode,
  SimRecord,
} from '../types'

const PACKET_MS = 720
const HOT_RATIO = 0.62
const SERVERLESS_PARTITION_BURST = 8

export type PanelTab = 'envio' | 'partitions' | 'nos' | 'logs' | 'workers'

interface SimState {
  scenarioId: ScenarioId
  theme: 'dark' | 'light'
  guideOpen: boolean
  addOpen: boolean
  nodes: SimNode[]
  edges: SimEdge[]
  records: SimRecord[]
  packets: FlyingPacket[]
  logs: LogEntry[]
  roundRobin: Record<string, number>
  form: PublishForm
  tab: PanelTab
  inspectPartitionId: string | null
  trafficOn: boolean
  trafficRate: number
  lastTrafficAt: number
  hotPartitions: Record<string, boolean>
  quotaAlerts: string[]

  loadScenario: (id: ScenarioId) => void
  setTheme: (theme: 'dark' | 'light') => void
  setGuideOpen: (open: boolean) => void
  setAddOpen: (open: boolean) => void
  setTab: (tab: PanelTab) => void
  setForm: (patch: Partial<PublishForm>) => void
  applyPreset: (id: string) => void
  inspect: (id: string | null) => void
  publish: (fromProducerId?: string) => void
  toggleAutoProduce: (producerId: string) => void
  toggleTraffic: () => void
  setTrafficRate: (rate: number) => void
  setCommitMode: (consumerId: string, mode: CommitMode) => void
  setLatency: (consumerId: string, ms: number) => void
  ack: (consumerId: string) => void
  nack: (consumerId: string) => void
  addNode: (kind: NodeKind, name: string, extra?: { groupId?: string; topicId?: string }) => void
  removeNode: (id: string) => void
  tick: (now: number) => void
  exportJson: () => string
  importJson: (raw: string) => void
}

function log(level: LogEntry['level'], message: string): LogEntry {
  return { id: uid('log'), ts: Date.now(), level, message }
}

function emptyForm(topicId: string): PublishForm {
  const preset = MESSAGE_PRESETS[0]
  return {
    topicId,
    key: preset.key,
    headers: JSON.stringify(preset.headers, null, 2),
    payload: JSON.stringify(preset.payload, null, 2),
    preset: preset.id,
  }
}

function firstTopicId(nodes: SimNode[]): string {
  return nodes.find((n) => n.kind === 'topic')?.id ?? ''
}

function parseHeaders(raw: string): Record<string, string> {
  try {
    const value = JSON.parse(raw) as unknown
    if (!value || typeof value !== 'object' || Array.isArray(value)) return {}
    return Object.fromEntries(
      Object.entries(value as Record<string, unknown>).map(([k, v]) => [k, String(v)]),
    )
  } catch {
    return {}
  }
}

function highWatermark(records: SimRecord[], topic: string, partition: number): number {
  const offsets = records
    .filter((r) => r.topic === topic && r.partition === partition)
    .map((r) => r.offset)
  return offsets.length ? Math.max(...offsets) + 1 : 0
}

function partitionRecords(
  records: SimRecord[],
  topic: string,
  partition: number,
): SimRecord[] {
  return records
    .filter((r) => r.topic === topic && r.partition === partition && r.status !== 'dlq')
    .sort((a, b) => a.offset - b.offset)
}

function dltNode(nodes: SimNode[]): SimNode | undefined {
  return nodes.find((n) => n.kind === 'dlt')
}

function rebalanceGroup(nodes: SimNode[], topicId: string, groupId: string) {
  const topic = nodes.find((n) => n.id === topicId)
  const count = topic?.partitionCount ?? 0
  const members = nodes.filter((n) => n.kind === 'consumer' && n.groupId === groupId)
  const assignment = assignPartitions(
    count,
    members.map((m) => m.id),
  )
  for (const member of members) {
    const next = assignment[member.id] ?? []
    const committed = { ...member.committed }
    for (const p of next) {
      if (committed[p] == null) committed[p] = 0
    }
    member.assignedPartitions = next
    member.committed = committed
    if (member.processing && !next.includes(member.processing.partition)) {
      member.processing = undefined
    }
    member.status = member.processing ? 'processing' : next.length ? 'idle' : 'unassigned'
  }
}

function refreshConsumeEdges(nodes: SimNode[], edges: SimEdge[]): SimEdge[] {
  return rebuildConsumeEdges(nodes, edges)
}

const boot = buildScenario('partition-key')

export const useSimStore = create<SimState>((set, get) => ({
  scenarioId: 'partition-key',
  theme: 'dark',
  guideOpen: false,
  addOpen: false,
  nodes: boot.nodes,
  edges: boot.edges,
  records: [],
  packets: [],
  logs: [
    log('info', 'Simulador Kafka Serverless pronto. Publique uma mensagem para ver o fluxo.'),
  ],
  roundRobin: boot.roundRobin,
  form: emptyForm(firstTopicId(boot.nodes)),
  tab: 'envio',
  inspectPartitionId: null,
  trafficOn: false,
  trafficRate: 1,
  lastTrafficAt: 0,
  hotPartitions: {},
  quotaAlerts: [],

  loadScenario: (id) => {
    const snap = buildScenario(id)
    set({
      scenarioId: id,
      nodes: snap.nodes,
      edges: snap.edges,
      records: snap.records,
      packets: [],
      roundRobin: snap.roundRobin,
      form: emptyForm(firstTopicId(snap.nodes)),
      inspectPartitionId: null,
      trafficOn: false,
      lastTrafficAt: 0,
      hotPartitions: {},
      quotaAlerts: [],
      logs: [
        log('info', `Cenário carregado: ${SCENARIOS.find((s) => s.id === id)?.label}`),
      ],
    })
  },

  setTheme: (theme) => {
    document.documentElement.dataset.theme = theme
    set({ theme })
  },
  setGuideOpen: (guideOpen) => set({ guideOpen }),
  setAddOpen: (addOpen) => set({ addOpen }),
  setTab: (tab) => set({ tab }),
  setForm: (patch) => set({ form: { ...get().form, ...patch } }),

  applyPreset: (id) => {
    const preset = MESSAGE_PRESETS.find((p) => p.id === id)
    if (!preset) return
    set({
      form: {
        ...get().form,
        preset: id,
        key: preset.key,
        headers: JSON.stringify(preset.headers, null, 2),
        payload: JSON.stringify(preset.payload, null, 2),
      },
    })
  },

  inspect: (inspectPartitionId) => set({ inspectPartitionId, tab: inspectPartitionId ? 'partitions' : get().tab }),

  toggleAutoProduce: (producerId) =>
    set({
      nodes: get().nodes.map((n) =>
        n.id === producerId ? { ...n, autoProduce: !n.autoProduce } : n,
      ),
    }),

  toggleTraffic: () => set({ trafficOn: !get().trafficOn, lastTrafficAt: 0 }),
  setTrafficRate: (trafficRate) => set({ trafficRate }),

  setCommitMode: (consumerId, mode) =>
    set({
      nodes: get().nodes.map((n) => (n.id === consumerId ? { ...n, commitMode: mode } : n)),
    }),

  setLatency: (consumerId, ms) =>
    set({
      nodes: get().nodes.map((n) => (n.id === consumerId ? { ...n, latencyMs: ms } : n)),
    }),

  publish: (fromProducerId) => {
    const state = get()
    const topic = state.nodes.find((n) => n.id === state.form.topicId && n.kind === 'topic')
    const producer =
      state.nodes.find((n) => n.id === fromProducerId && n.kind === 'producer') ??
      state.nodes.find((n) => n.kind === 'producer')
    if (!topic || !producer) {
      set({ logs: [log('error', 'Nenhum tópico ou producer disponível.'), ...state.logs].slice(0, 200) })
      return
    }

    const numPartitions = topic.partitionCount ?? 1
    const key = state.form.key.trim() === '' ? null : state.form.key.trim()
    const headers = parseHeaders(state.form.headers)
    let partition: number
    const roundRobin = { ...state.roundRobin }

    if (key) {
      partition = partitionForKey(key, numPartitions)
    } else {
      partition = (roundRobin[topic.id] ?? 0) % numPartitions
      roundRobin[topic.id] = partition + 1
    }

    const topicName = topic.topicName ?? topic.name
    const offset = highWatermark(state.records, topicName, partition)
    const record: SimRecord = {
      id: uid('rec'),
      topic: topicName,
      key,
      partition,
      offset,
      headers,
      payload: state.form.payload,
      timestamp: Date.now(),
      expiresAt: topic.retentionMs ? Date.now() + topic.retentionMs : undefined,
      status: 'stored',
    }

    const partitionNodeId = `${topic.id}-p${partition}`
    const now = performance.now()
    const packets: FlyingPacket[] = [
      {
        id: uid('pkt'),
        from: producer.id,
        to: topic.id,
        recordId: record.id,
        key,
        color: 'var(--producer)',
        startedAt: now,
        duration: PACKET_MS,
      },
      {
        id: uid('pkt'),
        from: topic.id,
        to: partitionNodeId,
        recordId: record.id,
        key,
        color: 'var(--topic)',
        startedAt: now + PACKET_MS * 0.55,
        duration: PACKET_MS,
      },
    ]

    const why = key
      ? `key "${key}" → murmur2 % ${numPartitions} = partition ${partition}`
      : `sem key → round-robin partition ${partition}`

    set({
      records: [...state.records, record],
      packets: [...state.packets, ...packets],
      roundRobin,
      nodes: state.nodes.map((n) => {
        if (n.id === producer.id) return { ...n, sent: n.sent + 1 }
        if (n.id === topic.id) return { ...n, processed: n.processed + 1 }
        return n
      }),
      logs: [log('ok', `Produce em ${topicName}: ${why} (offset ${offset})`), ...state.logs].slice(0, 200),
    })
  },

  ack: (consumerId) => {
    const state = get()
    const consumer = state.nodes.find((n) => n.id === consumerId)
    if (!consumer?.processing) return
    const { partition } = consumer.processing
    const nextCommitted = { ...consumer.committed, [partition]: (consumer.committed[partition] ?? 0) + 1 }
    set({
      nodes: state.nodes.map((n) =>
        n.id === consumerId
          ? {
              ...n,
              processing: undefined,
              status: n.assignedPartitions.length ? 'idle' : 'unassigned',
              committed: nextCommitted,
              consumed: n.consumed + 1,
            }
          : n,
      ),
      logs: [
        log(
          'ok',
          `${consumer.name} commit offset ${nextCommitted[partition]} na partition ${partition} — o log do tópico permanece`,
        ),
        ...state.logs,
      ].slice(0, 200),
    })
  },

  nack: (consumerId) => {
    const state = get()
    const consumer = state.nodes.find((n) => n.id === consumerId)
    if (!consumer?.processing) return
    const record = state.records.find((r) => r.id === consumer.processing?.recordId)
    const dlt = dltNode(state.nodes)
    const now = performance.now()
    const packets = [...state.packets]
    let records = state.records.map((r) =>
      r.id === record?.id ? { ...r, status: 'dlq' as const } : r,
    )

    if (record && dlt) {
      const dltName = dlt.topicName ?? dlt.name
      const offset = highWatermark(records, dltName, 0)
      const copy: SimRecord = {
        ...record,
        id: uid('rec'),
        topic: dltName,
        partition: 0,
        offset,
        status: 'stored',
        timestamp: Date.now(),
      }
      records = [...records, copy]
      const topic = state.nodes.find((n) => n.kind === 'topic')
      const fromId = topic ? `${topic.id}-p${consumer.processing.partition}` : consumer.id
      packets.push({
        id: uid('pkt'),
        from: fromId,
        to: dlt.id,
        recordId: copy.id,
        key: record.key,
        color: 'var(--dlt)',
        startedAt: now,
        duration: PACKET_MS,
      })
    }

    set({
      records,
      packets,
      nodes: state.nodes.map((n) => {
        if (n.id === consumerId) {
          return {
            ...n,
            processing: undefined,
            status: n.assignedPartitions.length ? 'idle' : 'unassigned',
            failed: n.failed + 1,
          }
        }
        if (dlt && n.id === dlt.id) return { ...n, processed: n.processed + 1 }
        return n
      }),
      logs: [
        log(
          'error',
          `${consumer.name} nack na partition ${consumer.processing.partition}${dlt ? ` → ${dlt.name}` : ''} (offset NÃO avança)`,
        ),
        ...state.logs,
      ].slice(0, 200),
    })
  },

  addNode: (kind, name, extra) => {
    const state = get()
    const topic = state.nodes.find((n) => n.id === (extra?.topicId ?? firstTopicId(state.nodes)))
    if (!topic && kind !== 'producer' && kind !== 'topic') return

    const id = uid(kind)
    let nodes = [...state.nodes]
    let edges = [...state.edges]

    if (kind === 'producer') {
      nodes.push({
        id,
        kind,
        name,
        x: 10,
        y: 18,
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
      })
      if (topic) {
        edges.push({ id: uid('e'), from: id, to: topic.id, label: 'produce', kind: 'produce' })
      }
    } else if (kind === 'consumer' && topic) {
      const groupId = extra?.groupId || 'new-group'
      nodes.push({
        id,
        kind,
        name,
        x: 84,
        y: 12 + (nodes.filter((n) => n.kind === 'consumer').length % 5) * 16,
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
        groupId,
      })
      rebalanceGroup(nodes, topic.id, groupId)
      edges = refreshConsumeEdges(nodes, edges)
      nodes = [...nodes]
    } else if (kind === 'partition' && topic) {
      const index = topic.partitionCount ?? 0
      topic.partitionCount = index + 1
      nodes = nodes.map((n) => (n.id === topic.id ? { ...n, partitionCount: index + 1 } : n))
      nodes.push({
        id: `${topic.id}-p${index}`,
        kind: 'partition',
        name: `${topic.topicName ?? topic.name}-${index}`,
        x: 56,
        y: 12 + index * 18,
        sent: 0,
        processed: 0,
        consumed: 0,
        failed: 0,
        skipped: 0,
        autoProduce: false,
        assignedPartitions: [],
        committed: {},
        status: 'idle',
        partitionIndex: index,
        parentTopicId: topic.id,
      })
      edges.push({
        id: uid('e'),
        from: topic.id,
        to: `${topic.id}-p${index}`,
        label: `p${index}`,
        kind: 'route',
      })
      const groups = [...new Set(nodes.filter((n) => n.kind === 'consumer').map((n) => n.groupId).filter(Boolean))] as string[]
      for (const g of groups) rebalanceGroup(nodes, topic.id, g)
      edges = refreshConsumeEdges(nodes, edges)
    }

    set({
      nodes,
      edges,
      addOpen: false,
      logs: [log('info', `Nó ${kind} "${name}" adicionado.`), ...state.logs].slice(0, 200),
    })
  },

  removeNode: (id) => {
    const state = get()
    const target = state.nodes.find((n) => n.id === id)
    if (!target || target.kind === 'topic' || target.kind === 'partition') return
    let nodes = state.nodes.filter((n) => n.id !== id)
    let edges = state.edges.filter((e) => e.from !== id && e.to !== id)
    if (target.kind === 'consumer' && target.groupId) {
      const topic = nodes.find((n) => n.kind === 'topic')
      if (topic) {
        rebalanceGroup(nodes, topic.id, target.groupId)
        edges = refreshConsumeEdges(nodes, edges)
      }
    }
    set({
      nodes,
      edges,
      logs: [log('warn', `Nó "${target.name}" removido. Rebalance disparado.`), ...state.logs].slice(0, 200),
    })
  },

  tick: (now) => {
    const state = get()
    let nodes = state.nodes
    let records = state.records
    let packets = state.packets.filter((p) => now - p.startedAt < p.duration + 80)
    let logs = state.logs
    let mutated = false

    const pushLog = (level: LogEntry['level'], message: string) => {
      logs = [log(level, message), ...logs].slice(0, 200)
      mutated = true
    }

    const dlt = dltNode(nodes)
    const expired = records.filter(
      (r) => r.status === 'stored' && r.expiresAt && r.expiresAt <= Date.now() && r.topic !== (dlt?.topicName ?? dlt?.name),
    )
    if (expired.length) {
      mutated = true
      records = records.map((r) => (expired.some((e) => e.id === r.id) ? { ...r, status: 'expired' } : r))
      if (dlt) {
        const extra: SimRecord[] = []
        for (const r of expired) {
          const dltName = dlt.topicName ?? dlt.name
          extra.push({
            ...r,
            id: uid('rec'),
            topic: dltName,
            partition: 0,
            offset: highWatermark([...records, ...extra], dltName, 0),
            status: 'stored',
            timestamp: Date.now(),
          })
        }
        records = [...records, ...extra]
        nodes = nodes.map((n) => (n.id === dlt.id ? { ...n, processed: n.processed + extra.length } : n))
        pushLog('warn', `${expired.length} registro(s) expiraram pela retention e foram para ${dlt.name}`)
      } else {
        pushLog('warn', `${expired.length} registro(s) expiraram pela retention`)
      }
    }

    nodes = nodes.map((n) => {
      if (n.kind !== 'consumer' || !n.processing) return n
      if (n.commitMode === 'manual') return n
      if (now < n.processing.finishAt) return n
      mutated = true
      const partition = n.processing.partition
      const nextCommitted = { ...n.committed, [partition]: (n.committed[partition] ?? 0) + 1 }
      return {
        ...n,
        processing: undefined,
        status: n.assignedPartitions.length ? 'idle' : 'unassigned',
        committed: nextCommitted,
        consumed: n.consumed + 1,
      }
    })

    const topic = nodes.find((n) => n.kind === 'topic')
    if (topic) {
      const topicName = topic.topicName ?? topic.name
      nodes = nodes.map((n) => {
        if (n.kind !== 'consumer') return n
        if (n.status === 'unassigned' || n.processing) return n

        for (const p of n.assignedPartitions) {
          const committed = n.committed[p] ?? 0
          const next = partitionRecords(records, topicName, p).find((r) => r.offset >= committed && r.status === 'stored')
          if (!next) continue

          mutated = true
          const fromId = `${topic.id}-p${p}`
          packets = [
            ...packets,
            {
              id: uid('pkt'),
              from: fromId,
              to: n.id,
              recordId: next.id,
              key: next.key,
              color: 'var(--consumer)',
              startedAt: now,
              duration: PACKET_MS,
            },
          ]

          if (!matchesHeaderFilter(next.headers, n.headerFilter)) {
            const nextCommitted = { ...n.committed, [p]: next.offset + 1 }
            pushLog(
              'info',
              `${n.name} skip offset ${next.offset} (header ${JSON.stringify(n.headerFilter)} não bateu) — offset avança, log permanece`,
            )
            return {
              ...n,
              committed: nextCommitted,
              skipped: n.skipped + 1,
              status: 'idle',
            }
          }

          return {
            ...n,
            status: 'processing' as const,
            processing: {
              recordId: next.id,
              partition: p,
              finishAt: now + (n.latencyMs ?? 700),
            },
          }
        }
        return n
      })
    }

    const producers = nodes.filter((n) => n.kind === 'producer' && n.autoProduce)
    if (producers.length) {
      const interval = 1000 / Math.max(state.trafficRate, 0.2)
      if (!state.lastTrafficAt || now - state.lastTrafficAt >= interval) {
        mutated = true
        set({ lastTrafficAt: now })
        get().publish(producers[0].id)
        return
      }
    } else if (state.trafficOn) {
      const interval = 1000 / Math.max(state.trafficRate, 0.2)
      if (!state.lastTrafficAt || now - state.lastTrafficAt >= interval) {
        set({ lastTrafficAt: now })
        get().publish()
        return
      }
    }

    const hotPartitions: Record<string, boolean> = {}
    const quotaAlerts: string[] = []
    if (topic) {
      const topicName = topic.topicName ?? topic.name
      const count = topic.partitionCount ?? 0
      const totals = Array.from({ length: count }, (_, i) =>
        records.filter((r) => r.topic === topicName && r.partition === i).length,
      )
      const sum = totals.reduce((a, b) => a + b, 0)
      totals.forEach((total, i) => {
        if (sum >= 6 && total / sum >= HOT_RATIO) {
          hotPartitions[`${topic.id}-p${i}`] = true
        }
      })

      if (topic.serverless) {
        const windowStart = Date.now() - 1000
        totals.forEach((_, i) => {
          const recent = records.filter(
            (r) => r.topic === topicName && r.partition === i && r.timestamp >= windowStart,
          ).length
          if (recent >= SERVERLESS_PARTITION_BURST) {
            quotaAlerts.push(`Partition ${i} perto da cota serverless (${recent} msg/s). Hot key?`)
          }
        })
      }
    }

    const hotChanged = JSON.stringify(hotPartitions) !== JSON.stringify(state.hotPartitions)
    const quotaChanged = quotaAlerts.join() !== state.quotaAlerts.join()

    if (!mutated && packets.length === state.packets.length && !hotChanged && !quotaChanged) return

    set({
      nodes,
      records,
      packets,
      logs,
      hotPartitions,
      quotaAlerts,
    })
  },

  exportJson: () => {
    const { scenarioId, nodes, edges, records, form } = get()
    return JSON.stringify({ scenarioId, nodes, edges, records, form }, null, 2)
  },

  importJson: (raw) => {
    try {
      const data = JSON.parse(raw) as Partial<SimState>
      if (!data.nodes || !data.edges) throw new Error('JSON inválido')
      set({
        scenarioId: (data.scenarioId as ScenarioId) ?? get().scenarioId,
        nodes: data.nodes,
        edges: data.edges,
        records: data.records ?? [],
        packets: [],
        form: data.form ?? get().form,
        logs: [log('ok', 'Topologia importada.'), ...get().logs].slice(0, 200),
      })
    } catch (error) {
      set({
        logs: [log('error', `Falha ao importar: ${(error as Error).message}`), ...get().logs].slice(0, 200),
      })
    }
  },
}))

export function partitionLag(
  records: SimRecord[],
  topicName: string,
  partition: number,
  committed: number,
): number {
  const hwm = highWatermark(records, topicName, partition)
  return Math.max(0, hwm - committed)
}

export function recordsForPartition(records: SimRecord[], topicName: string, partition: number) {
  return partitionRecords(records, topicName, partition)
}

export { highWatermark, SCENARIOS }
