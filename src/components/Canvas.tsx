import { useEffect, useMemo, useRef, useState } from 'react'
import { useSimStore } from '../store/simStore'
import type { SimNode } from '../types'

function statusLabel(node: SimNode): string {
  if (node.kind === 'partition') return ''
  if (node.status === 'processing') return 'Processando'
  if (node.status === 'unassigned') return 'Ocioso (sem partition)'
  if (node.status === 'error') return 'Erro'
  return 'Ocioso'
}

function kindLabel(node: SimNode): string {
  switch (node.kind) {
    case 'producer':
      return 'PRODUCER'
    case 'topic':
      return node.serverless ? 'SERVERLESS TOPIC' : 'TOPIC'
    case 'partition':
      return 'LOG / PARTITION'
    case 'consumer':
      return 'CONSUMER'
    case 'dlt':
      return 'DEAD LETTER TOPIC'
  }
}

export function NodeCard({
  node,
  count,
  hot,
}: {
  node: SimNode
  count?: number
  hot?: boolean
}) {
  const publish = useSimStore((s) => s.publish)
  const toggleAuto = useSimStore((s) => s.toggleAutoProduce)
  const inspect = useSimStore((s) => s.inspect)
  const ack = useSimStore((s) => s.ack)
  const nack = useSimStore((s) => s.nack)

  return (
    <article className={`knode knode-${node.kind} ${hot ? 'is-hot' : ''}`}>
      <header className="knode-head">
        <span className="knode-kind">{kindLabel(node)}</span>
        {node.kind === 'consumer' && (
          <span className={`badge ${node.commitMode === 'manual' ? 'badge-manual' : 'badge-auto'}`}>
            {node.commitMode === 'manual' ? 'MANUAL' : 'AUTO'}
          </span>
        )}
        {node.kind === 'topic' && <span className="badge badge-topic">{node.partitionCount} partitions</span>}
        {hot && <span className="badge badge-hot">HOT</span>}
      </header>
      <h3>{node.name}</h3>
      {node.kind === 'producer' && (
        <>
          <p className="knode-stat">Enviadas: {node.sent}</p>
          <div className="knode-actions">
            <button type="button" className="btn btn-primary btn-sm" onClick={() => publish(node.id)}>
              Enviar
            </button>
            <button
              type="button"
              className={`btn btn-ghost btn-sm ${node.autoProduce ? 'is-on' : ''}`}
              onClick={() => toggleAuto(node.id)}
            >
              Auto
            </button>
          </div>
        </>
      )}
      {node.kind === 'topic' && (
        <>
          <p className="knode-stat">Processadas: {node.processed}</p>
          <p className="knode-muted">
            {node.serverless ? 'Brokers abstraídos · cota por partition' : `${node.partitionCount} partitions ativas`}
          </p>
        </>
      )}
      {node.kind === 'partition' && (
        <>
          <p className="knode-stat">{count ? `${count} registros` : 'VAZIA'}</p>
          <p className="knode-muted">append-only log · offset local</p>
          <div className="knode-actions">
            <button type="button" className="btn btn-ghost btn-sm" onClick={() => inspect(node.id)}>
              Inspecionar
            </button>
          </div>
        </>
      )}
      {node.kind === 'consumer' && (
        <>
          <p className="knode-stat">{statusLabel(node)}</p>
          <p className="knode-muted">
            group <code>{node.groupId}</code>
            {node.assignedPartitions.length
              ? ` · p[${node.assignedPartitions.join(', ')}]`
              : ' · nenhuma partition'}
          </p>
          {node.headerFilter && (
            <p className="knode-muted">filtro {JSON.stringify(node.headerFilter)}</p>
          )}
          <p className="knode-muted">
            ok {node.consumed} · skip {node.skipped} · fail {node.failed}
          </p>
          {node.commitMode === 'manual' && node.processing && (
            <div className="knode-actions">
              <button type="button" className="btn btn-primary btn-sm" onClick={() => ack(node.id)}>
                Commit
              </button>
              <button type="button" className="btn btn-danger btn-sm" onClick={() => nack(node.id)}>
                Nack
              </button>
            </div>
          )}
        </>
      )}
      {node.kind === 'dlt' && (
        <>
          <p className="knode-stat">Recebidas: {node.processed}</p>
          <p className="knode-muted">nack · retention expirada</p>
        </>
      )}
    </article>
  )
}

export function Canvas() {
  const nodes = useSimStore((s) => s.nodes)
  const edges = useSimStore((s) => s.edges)
  const packets = useSimStore((s) => s.packets)
  const records = useSimStore((s) => s.records)
  const hotPartitions = useSimStore((s) => s.hotPartitions)
  const scenarioId = useSimStore((s) => s.scenarioId)
  const wrapRef = useRef<HTMLDivElement>(null)
  const [size, setSize] = useState({ w: 1, h: 1 })
  const [now, setNow] = useState(() => performance.now())

  useEffect(() => {
    const el = wrapRef.current
    if (!el) return
    const ro = new ResizeObserver(() => {
      const r = el.getBoundingClientRect()
      setSize({ w: r.width, h: r.height })
    })
    ro.observe(el)
    return () => ro.disconnect()
  }, [])

  useEffect(() => {
    let raf = 0
    const loop = (t: number) => {
      setNow(t)
      raf = requestAnimationFrame(loop)
    }
    raf = requestAnimationFrame(loop)
    return () => cancelAnimationFrame(raf)
  }, [])

  const centers = useMemo(() => {
    const map: Record<string, { x: number; y: number }> = {}
    for (const n of nodes) {
      map[n.id] = { x: (n.x / 100) * size.w, y: (n.y / 100) * size.h }
    }
    return map
  }, [nodes, size])

  const topic = nodes.find((n) => n.kind === 'topic')

  return (
    <div className="canvas" ref={wrapRef}>
      {scenarioId === 'serverless' && (
        <div className="serverless-cloud">
          <span>Amazon MSK Serverless</span>
          <small>brokers, disco e replication factor ficam com o provedor</small>
        </div>
      )}
      <svg className="canvas-edges" width={size.w} height={size.h}>
        {edges.map((edge) => {
          const a = centers[edge.from]
          const b = centers[edge.to]
          if (!a || !b) return null
          const mx = (a.x + b.x) / 2
          const my = (a.y + b.y) / 2
          return (
            <g key={edge.id} className={`edge edge-${edge.kind}`}>
              <line x1={a.x} y1={a.y} x2={b.x} y2={b.y} />
              <text x={mx} y={my - 8}>
                {edge.label}
              </text>
            </g>
          )
        })}
      </svg>
      {packets.map((p) => {
        const a = centers[p.from]
        const b = centers[p.to]
        if (!a || !b) return null
        const t = Math.max(0, Math.min(1, (now - p.startedAt) / p.duration))
        if (t <= 0 || t >= 1) return null
        const e = 1 - (1 - t) ** 3
        const x = a.x + (b.x - a.x) * e
        const y = a.y + (b.y - a.y) * e
        return (
          <div
            key={p.id}
            className="packet"
            style={{ left: x, top: y, background: p.color }}
            title={p.key ?? '(sem key)'}
          >
            <span>{p.key ?? '∅'}</span>
          </div>
        )
      })}
      {nodes.map((node) => {
        const topicName = topic?.topicName ?? topic?.name ?? ''
        const count =
          node.kind === 'partition'
            ? records.filter(
                (r) =>
                  r.topic === topicName &&
                  r.partition === node.partitionIndex &&
                  r.status !== 'dlq' &&
                  r.status !== 'expired',
              ).length
            : node.kind === 'dlt'
              ? records.filter((r) => r.topic === (node.topicName ?? node.name)).length
              : undefined
        return (
          <div
            key={node.id}
            className="knode-wrap"
            style={{ left: `${node.x}%`, top: `${node.y}%` }}
          >
            <NodeCard node={node} count={count} hot={hotPartitions[node.id]} />
          </div>
        )
      })}
    </div>
  )
}
