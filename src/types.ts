export type ScenarioId =
  | 'partition-key'
  | 'consumer-groups'
  | 'rebalance'
  | 'dlt-retention'
  | 'headers'
  | 'serverless'

export type NodeKind = 'producer' | 'topic' | 'partition' | 'consumer' | 'dlt'

export type CommitMode = 'auto' | 'manual'

export type ConsumerStatus = 'idle' | 'processing' | 'unassigned' | 'error'

export type EdgeKind = 'produce' | 'route' | 'consume' | 'dlt'

export type LogLevel = 'info' | 'ok' | 'warn' | 'error'

export interface SimRecord {
  id: string
  topic: string
  key: string | null
  partition: number
  offset: number
  headers: Record<string, string>
  payload: string
  timestamp: number
  expiresAt?: number
  status: 'stored' | 'consumed' | 'expired' | 'dlq' | 'skipped'
}

export interface SimNode {
  id: string
  kind: NodeKind
  name: string
  x: number
  y: number
  sent: number
  processed: number
  consumed: number
  failed: number
  skipped: number
  autoProduce: boolean
  topicName?: string
  partitionCount?: number
  partitionIndex?: number
  parentTopicId?: string
  retentionMs?: number
  serverless?: boolean
  groupId?: string
  commitMode?: CommitMode
  latencyMs?: number
  assignedPartitions: number[]
  committed: Record<number, number>
  status: ConsumerStatus
  headerFilter?: Record<string, string>
  processing?: {
    recordId: string
    partition: number
    finishAt: number
  }
}

export interface SimEdge {
  id: string
  from: string
  to: string
  label: string
  kind: EdgeKind
}

export interface LogEntry {
  id: string
  ts: number
  level: LogLevel
  message: string
}

export interface FlyingPacket {
  id: string
  from: string
  to: string
  recordId: string
  key: string | null
  color: string
  startedAt: number
  duration: number
}

export interface PublishForm {
  topicId: string
  key: string
  headers: string
  payload: string
  preset: string
}

export interface ScenarioMeta {
  id: ScenarioId
  label: string
  hint: string
}

export interface TopologySnapshot {
  nodes: SimNode[]
  edges: SimEdge[]
  records: SimRecord[]
  roundRobin: Record<string, number>
}
