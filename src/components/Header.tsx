import { SCENARIOS, useSimStore } from '../store/simStore'

export function Header() {
  const scenarioId = useSimStore((s) => s.scenarioId)
  const loadScenario = useSimStore((s) => s.loadScenario)
  const theme = useSimStore((s) => s.theme)
  const setTheme = useSimStore((s) => s.setTheme)
  const setGuideOpen = useSimStore((s) => s.setGuideOpen)
  const setAddOpen = useSimStore((s) => s.setAddOpen)
  const exportJson = useSimStore((s) => s.exportJson)
  const importJson = useSimStore((s) => s.importJson)

  const download = () => {
    const blob = new Blob([exportJson()], { type: 'application/json' })
    const url = URL.createObjectURL(blob)
    const a = document.createElement('a')
    a.href = url
    a.download = 'kafka-topology.json'
    a.click()
    URL.revokeObjectURL(url)
  }

  const upload = () => {
    const input = document.createElement('input')
    input.type = 'file'
    input.accept = 'application/json'
    input.onchange = async () => {
      const file = input.files?.[0]
      if (!file) return
      importJson(await file.text())
    }
    input.click()
  }

  return (
    <header className="topbar">
      <div className="brand">
        <span className="brand-mark" aria-hidden>
          ▤
        </span>
        <div>
          <strong>Kafka Serverless Simulator</strong>
          <small>VISUAL STREAMING DASHBOARD</small>
        </div>
      </div>

      <label className="scenario-field">
        <span>Cenário:</span>
        <select value={scenarioId} onChange={(e) => loadScenario(e.target.value as typeof scenarioId)}>
          {SCENARIOS.map((s) => (
            <option key={s.id} value={s.id}>
              {s.label}
            </option>
          ))}
        </select>
      </label>

      <div className="top-actions">
        <button type="button" className="btn btn-ghost" onClick={() => setAddOpen(true)}>
          + Novo Nó
        </button>
        <button type="button" className="btn btn-ghost" onClick={download}>
          Exportar
        </button>
        <button type="button" className="btn btn-ghost" onClick={upload}>
          Importar
        </button>
      </div>

      <ul className="legend">
        <li>
          <i className="dot producer" /> Producer
        </li>
        <li>
          <i className="dot topic" /> Topic
        </li>
        <li>
          <i className="dot partition" /> Partition
        </li>
        <li>
          <i className="dot dlt" /> DLT
        </li>
        <li>
          <i className="dot consumer" /> Consumer
        </li>
      </ul>

      <div className="top-end">
        <button
          type="button"
          className="icon-btn"
          onClick={() => setTheme(theme === 'dark' ? 'light' : 'dark')}
          title="Alternar tema"
        >
          {theme === 'dark' ? '☀' : '☾'}
        </button>
        <button type="button" className="btn btn-guide" onClick={() => setGuideOpen(true)}>
          Guia Kafka
        </button>
      </div>
    </header>
  )
}
