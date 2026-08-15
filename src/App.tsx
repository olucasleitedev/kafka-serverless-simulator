import { useEffect } from 'react'
import { AddNodeModal } from './components/AddNodeModal'
import { Canvas } from './components/Canvas'
import { ControlPanel } from './components/ControlPanel'
import { GuideModal } from './components/GuideModal'
import { Header } from './components/Header'
import { SCENARIOS, useSimStore } from './store/simStore'

export default function App() {
  const tick = useSimStore((s) => s.tick)
  const hint = useSimStore((s) => SCENARIOS.find((x) => x.id === s.scenarioId)?.hint)

  useEffect(() => {
    document.documentElement.dataset.theme = 'dark'
    let raf = 0
    const loop = (t: number) => {
      tick(t)
      raf = requestAnimationFrame(loop)
    }
    raf = requestAnimationFrame(loop)
    return () => cancelAnimationFrame(raf)
  }, [tick])

  return (
    <div className="app">
      <Header />
      <p className="banner">{hint}</p>
      <div className="workspace">
        <Canvas />
        <ControlPanel />
      </div>
      <GuideModal />
      <AddNodeModal />
    </div>
  )
}
