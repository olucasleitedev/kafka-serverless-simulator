# Kafka Serverless Simulator

> **Projeto exclusivamente para fins de estudo.**
> Laboratório pessoal para aprender Kafka e Kafka Serverless sem subir cluster.
> Não representa produto, marca ou empresa real.

Dashboard visual e interativo do fluxo de um tópico Kafka — keys, partitions, consumer groups, offsets, Dead Letter Topic e quotas serverless — 100% no browser.

**Live:** depois do deploy, [GitHub Pages](https://olucasleitedev.github.io/kafka-serverless-simulator/)

---

## Por que este lab existe

Kafka Serverless é difícil de testar local: IAM, VPC, bootstrap brokers, cota por partition, retention, rebalance. Durante os estudos, percebi que o modelo mental (key → partition, group → offsets, serverless → cota) clica muito mais rápido quando você **vê a mensagem andar**.

Inspiração: o [RabbitMQ Simulator](https://www.linkedin.com/posts/leandro-ads_rabbitmq-eventdrivenarchitecture-microservices-share-7494149291876474880-r3Gx) do Leandro Alves, que ensina AMQP em 5 minutos com um canvas. Este repo faz o equivalente para **Kafka / MSK Serverless**.

## O que você consegue simular

Estratégias de “roteamento” Kafka (o broker não é um exchange AMQP):

- **Particionamento por Key** — Murmur2, mesma key na mesma partition (analogia do Direct Exchange)
- **Consumer Groups** — cada group recebe uma cópia; offsets independentes (analogia do Fanout / Pub-Sub)
- **Rebalance & paralelismo** — 1 partition = no máximo 1 consumer do group; extras ficam ociosos
- **Dead Letter Topic & Retention** — nack ou TTL → DLT; consumir **não apaga** o log
- **Headers** — metadados existem, mas o filtro é no consumidor (não é Headers Exchange)
- **Kafka Serverless** — brokers escondidos, hot partition e cota por partition

Controle de consumo:

- Auto-commit vs commit manual de offset
- Latência dos workers
- Gerador de tráfego (msg/s)

## Analogia rápida AMQP → Kafka

| RabbitMQ | Este simulador |
|---|---|
| Exchange | Topic |
| Queue | Partition + consumer group |
| Routing key | Message key |
| Binding | Assignment de partitions |
| Ack / Nack | Commit de offset |
| DLX / TTL | Dead Letter Topic / retention |

## Quick start

```bash
npm install
npm run dev
```

Abre `http://localhost:5173`.

```bash
npm run build
npm run preview
```

Não precisa de Docker, broker, AWS nem LocalStack. O cluster é um modelo de ensino no React.

## Documentação

- [Conceitos: Kafka, offsets, serverless](docs/CONCEPTS.md)
- Guia interativo: botão **Guia Kafka** no dashboard

## Stack

- React + TypeScript + Vite
- Zustand (estado da simulação)
- Murmur2 (partitioner padrão do Kafka, simplificado)
- GitHub Pages

## Licença

MIT — uso educacional.
