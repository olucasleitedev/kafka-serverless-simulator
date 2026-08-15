import { MESSAGE_PRESETS } from '../data/presets'
import { highWatermark, recordsForPartition, useSimStore } from '../store/simStore'

const TABS = [
  { id: 'envio', label: 'ENVIO' },
  { id: 'partitions', label: 'PARTITIONS' },
  { id: 'nos', label: 'NÓS' },
  { id: 'logs', label: 'LOGS' },
  { id: 'workers', label: 'WORKERS' },
] as const

export function ControlPanel() {
  const tab = useSimStore((s) => s.tab)
  const setTab = useSimStore((s) => s.setTab)
  const form = useSimStore((s) => s.form)
  const setForm = useSimStore((s) => s.setForm)
  const applyPreset = useSimStore((s) => s.applyPreset)
  const publish = useSimStore((s) => s.publish)
  const nodes = useSimStore((s) => s.nodes)
  const records = useSimStore((s) => s.records)
  const logs = useSimStore((s) => s.logs)
  const inspectPartitionId = useSimStore((s) => s.inspectPartitionId)
  const inspect = useSimStore((s) => s.inspect)
  const trafficOn = useSimStore((s) => s.trafficOn)
  const trafficRate = useSimStore((s) => s.trafficRate)
  const toggleTraffic = useSimStore((s) => s.toggleTraffic)
  const setTrafficRate = useSimStore((s) => s.setTrafficRate)
  const setCommitMode = useSimStore((s) => s.setCommitMode)
  const setLatency = useSimStore((s) => s.setLatency)
  const ack = useSimStore((s) => s.ack)
  const nack = useSimStore((s) => s.nack)
  const removeNode = useSimStore((s) => s.removeNode)
  const quotaAlerts = useSimStore((s) => s.quotaAlerts)

  const topics = nodes.filter((n) => n.kind === 'topic')
  const partitions = nodes.filter((n) => n.kind === 'partition')
  const consumers = nodes.filter((n) => n.kind === 'consumer')
  const topic = topics[0]
  const topicName = topic?.topicName ?? topic?.name ?? ''
  const inspected = partitions.find((p) => p.id === inspectPartitionId)

  return (
    <aside className="panel">
      <div className="panel-head">
        <h2>Painel de Controle</h2>
        <nav className="tabs">
          {TABS.map((t) => (
            <button
              key={t.id}
              type="button"
              className={tab === t.id ? 'is-active' : ''}
              onClick={() => setTab(t.id)}
            >
              {t.label}
            </button>
          ))}
        </nav>
      </div>

      <div className="panel-body">
        {tab === 'envio' && (
          <section className="stack">
            <h3>Publicar registro Kafka</h3>
            {quotaAlerts.map((a) => (
              <p key={a} className="alert">
                {a}
              </p>
            ))}
            <label>
              Exemplo pré-configurado
              <select value={form.preset} onChange={(e) => applyPreset(e.target.value)}>
                {MESSAGE_PRESETS.map((p) => (
                  <option key={p.id} value={p.id}>
                    {p.label}
                  </option>
                ))}
              </select>
            </label>
            <label>
              Tópico
              <select value={form.topicId} onChange={(e) => setForm({ topicId: e.target.value })}>
                {topics.map((t) => (
                  <option key={t.id} value={t.id}>
                    {t.name}
                  </option>
                ))}
              </select>
            </label>
            <label>
              Message key
              <input
                value={form.key}
                onChange={(e) => setForm({ key: e.target.value })}
                placeholder="vazia = round-robin"
              />
            </label>
            <label>
              Headers (metadados)
              <textarea
                rows={4}
                value={form.headers}
                onChange={(e) => setForm({ headers: e.target.value })}
              />
            </label>
            <label>
              Payload (JSON / texto)
              <textarea
                rows={8}
                value={form.payload}
                onChange={(e) => setForm({ payload: e.target.value })}
              />
            </label>
            <button type="button" className="btn btn-primary btn-block" onClick={() => publish()}>
              Publicar mensagem
            </button>
          </section>
        )}

        {tab === 'partitions' && (
          <section className="stack">
            <h3>Log das partitions</h3>
            <div className="chip-row">
              {partitions.map((p) => (
                <button
                  key={p.id}
                  type="button"
                  className={`chip ${inspected?.id === p.id ? 'is-on' : ''}`}
                  onClick={() => inspect(p.id)}
                >
                  {p.name}
                </button>
              ))}
            </div>
            {inspected ? (
              <ul className="record-list">
                {recordsForPartition(records, topicName, inspected.partitionIndex ?? 0).map((r) => (
                  <li key={r.id}>
                    <header>
                      <strong>offset {r.offset}</strong>
                      <span>{r.status}</span>
                    </header>
                    <p>
                      key: <code>{r.key ?? 'null'}</code>
                    </p>
                    <pre>{r.payload}</pre>
                  </li>
                ))}
                {recordsForPartition(records, topicName, inspected.partitionIndex ?? 0).length === 0 && (
                  <li className="empty">Partition vazia — o log ainda não recebeu registros.</li>
                )}
              </ul>
            ) : (
              <p className="hint">Selecione uma partition para ver offsets, keys e payload.</p>
            )}
          </section>
        )}

        {tab === 'nos' && (
          <section className="stack">
            <h3>Topologia</h3>
            <ul className="node-list">
              {nodes.map((n) => (
                <li key={n.id}>
                  <div>
                    <strong>{n.name}</strong>
                    <small>
                      {n.kind}
                      {n.groupId ? ` · ${n.groupId}` : ''}
                    </small>
                  </div>
                  {(n.kind === 'producer' || n.kind === 'consumer') && (
                    <button type="button" className="btn btn-ghost btn-sm" onClick={() => removeNode(n.id)}>
                      Remover
                    </button>
                  )}
                </li>
              ))}
            </ul>
          </section>
        )}

        {tab === 'logs' && (
          <section className="stack">
            <h3>Eventos do cluster</h3>
            <ul className="log-list">
              {logs.map((l) => (
                <li key={l.id} className={`log-${l.level}`}>
                  <time>{new Date(l.ts).toLocaleTimeString()}</time>
                  {l.message}
                </li>
              ))}
            </ul>
          </section>
        )}

        {tab === 'workers' && (
          <section className="stack">
            <h3>Consumer groups</h3>
            {consumers.map((c) => {
              const lags = c.assignedPartitions.map((p) => {
                const hwm = highWatermark(records, topicName, p)
                return `${p}: lag ${Math.max(0, hwm - (c.committed[p] ?? 0))}`
              })
              return (
                <article key={c.id} className="worker-card">
                  <header>
                    <strong>{c.name}</strong>
                    <span>{c.status}</span>
                  </header>
                  <p>
                    group <code>{c.groupId}</code>
                  </p>
                  <p>{lags.join(' · ') || 'sem partitions (ocioso)'}</p>
                  <label className="inline">
                    Commit
                    <select
                      value={c.commitMode}
                      onChange={(e) => setCommitMode(c.id, e.target.value as 'auto' | 'manual')}
                    >
                      <option value="auto">auto-commit</option>
                      <option value="manual">manual</option>
                    </select>
                  </label>
                  <label>
                    Latência do worker: {c.latencyMs}ms
                    <input
                      type="range"
                      min={150}
                      max={2500}
                      value={c.latencyMs}
                      onChange={(e) => setLatency(c.id, Number(e.target.value))}
                    />
                  </label>
                  {c.commitMode === 'manual' && c.processing && (
                    <div className="knode-actions">
                      <button type="button" className="btn btn-primary btn-sm" onClick={() => ack(c.id)}>
                        Commit offset
                      </button>
                      <button type="button" className="btn btn-danger btn-sm" onClick={() => nack(c.id)}>
                        Nack → DLT
                      </button>
                    </div>
                  )}
                </article>
              )
            })}
          </section>
        )}
      </div>

      <footer className="traffic">
        <div>
          <strong>Gerador de tráfego</strong>
          <span>{trafficRate} msg/s</span>
        </div>
        <input
          type="range"
          min={0.2}
          max={6}
          step={0.2}
          value={trafficRate}
          onChange={(e) => setTrafficRate(Number(e.target.value))}
        />
        <button type="button" className={`btn ${trafficOn ? 'btn-danger' : 'btn-primary'} btn-block`} onClick={toggleTraffic}>
          {trafficOn ? 'Parar automação' : 'Iniciar automação'}
        </button>
      </footer>
    </aside>
  )
}
