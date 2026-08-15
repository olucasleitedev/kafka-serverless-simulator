import { useState } from 'react'
import { useSimStore } from '../store/simStore'
import type { NodeKind } from '../types'

export function AddNodeModal() {
  const open = useSimStore((s) => s.addOpen)
  const setOpen = useSimStore((s) => s.setAddOpen)
  const addNode = useSimStore((s) => s.addNode)
  const nodes = useSimStore((s) => s.nodes)
  const [kind, setKind] = useState<NodeKind>('consumer')
  const [name, setName] = useState('Worker extra')
  const [groupId, setGroupId] = useState('job-workers')
  const topics = nodes.filter((n) => n.kind === 'topic')

  if (!open) return null

  return (
    <div className="modal-backdrop" onClick={() => setOpen(false)}>
      <div className="modal modal-sm" onClick={(e) => e.stopPropagation()}>
        <header>
          <h2>Novo nó</h2>
          <button type="button" className="icon-btn" onClick={() => setOpen(false)}>
            ×
          </button>
        </header>
        <div className="modal-body stack">
          <label>
            Tipo
            <select value={kind} onChange={(e) => setKind(e.target.value as NodeKind)}>
              <option value="producer">Producer</option>
              <option value="consumer">Consumer</option>
              <option value="partition">Partition</option>
            </select>
          </label>
          <label>
            Nome
            <input value={name} onChange={(e) => setName(e.target.value)} />
          </label>
          {kind === 'consumer' && (
            <label>
              Consumer group
              <input value={groupId} onChange={(e) => setGroupId(e.target.value)} />
            </label>
          )}
          <p className="hint">
            Tópico alvo: {topics[0]?.name ?? '—'}. Adicionar consumer no mesmo group dispara rebalance.
          </p>
          <button
            type="button"
            className="btn btn-primary btn-block"
            onClick={() => addNode(kind, name, { groupId, topicId: topics[0]?.id })}
          >
            Adicionar
          </button>
        </div>
      </div>
    </div>
  )
}
