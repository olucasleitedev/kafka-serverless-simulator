import { useSimStore } from '../store/simStore'

export function GuideModal() {
  const open = useSimStore((s) => s.guideOpen)
  const setOpen = useSimStore((s) => s.setGuideOpen)
  if (!open) return null

  return (
    <div className="modal-backdrop" onClick={() => setOpen(false)}>
      <div className="modal" onClick={(e) => e.stopPropagation()}>
        <header>
          <h2>Guia Kafka → analogia AMQP</h2>
          <button type="button" className="icon-btn" onClick={() => setOpen(false)}>
            ×
          </button>
        </header>
        <div className="modal-body">
          <p>
            Este simulador roda 100% no browser. Não sobe broker. O objetivo é enxergar o modelo mental
            de Kafka — e de Kafka Serverless — sem lutar com IAM, VPC e cota da AWS.
          </p>
          <table>
            <thead>
              <tr>
                <th>RabbitMQ / AMQP</th>
                <th>Kafka</th>
              </tr>
            </thead>
            <tbody>
              <tr>
                <td>Exchange</td>
                <td>Topic (log particionado)</td>
              </tr>
              <tr>
                <td>Queue</td>
                <td>Partition + consumer group (visão do consumidor)</td>
              </tr>
              <tr>
                <td>Routing key (direct)</td>
                <td>Message key → hash Murmur2 → partition</td>
              </tr>
              <tr>
                <td>Fanout / Pub-Sub</td>
                <td>Vários consumer groups no mesmo tópico</td>
              </tr>
              <tr>
                <td>Topic exchange (* / #)</td>
                <td>Não existe no broker. Filtro no client, vários tópicos ou Kafka Streams</td>
              </tr>
              <tr>
                <td>Headers exchange</td>
                <td>Headers existem, mas o broker não roteia por eles</td>
              </tr>
              <tr>
                <td>Ack / Nack</td>
                <td>Commit de offset (auto ou manual)</td>
              </tr>
              <tr>
                <td>DLX / TTL</td>
                <td>Dead Letter Topic + retention.ms</td>
              </tr>
            </tbody>
          </table>
          <h3>O que o serverless muda</h3>
          <ul>
            <li>Você não provisiona brokers, disco nem replication factor (MSK Serverless gerencia replicas em AZs).</li>
            <li>Você ainda escolhe keys, número de partitions e consumer groups.</li>
            <li>Cota é por partition (ex.: 5 MB/s ingress). Hot key = uma partition quente, cluster “folgado”.</li>
            <li>Paralelismo de consumo ≤ número de partitions do tópico, no mesmo group.</li>
            <li>Mensagem consumida continua no log até a retention — replay é barato e esperado.</li>
          </ul>
          <h3>Regras de ouro</h3>
          <ol>
            <li>Mesma key, mesma partition, ordem local.</li>
            <li>Sem key, round-robin — sem ordem entre eventos do mesmo negócio.</li>
            <li>1 partition : 1 consumidor ativo por group. Extra worker fica ocioso.</li>
            <li>Nack sem commit: o offset não anda e a mensagem reaparece (at-least-once).</li>
          </ol>
        </div>
      </div>
    </div>
  )
}
