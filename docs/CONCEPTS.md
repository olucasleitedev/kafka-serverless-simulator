# Conceitos — Kafka e Kafka Serverless

Modelo de ensino deste lab. Não substitui a documentação do Apache Kafka nem do [Amazon MSK Serverless](https://docs.aws.amazon.com/msk/latest/developerguide/serverless.html).

## 1. Topic é um log, não uma fila

No RabbitMQ, a mensagem some da queue depois do ack. No Kafka, o producer **append** no log da partition. Consumers só movem um cursor (offset). Por isso dá para:

- ter vários consumer groups no mesmo tópico (cada um com seu cursor)
- fazer replay (voltar o offset)
- retomar depois de um crash sem “perder a fila”

Retention (`retention.ms` / tamanho) é o que realmente apaga (ou o compactador, em tópicos compacted).

## 2. Key → partition

O DefaultPartitioner do Kafka faz `murmur2(key) % n`. Consequências:

- mesma key → mesma partition → ordem local
- keys desbalanceadas → **hot partition**
- sem key → round-robin (neste lab) → sem ordem entre eventos do mesmo agregado

Ordem global no tópico **não existe**. Só dentro da partition.

## 3. Consumer group é o “fanout seletivo”

- Dentro do group: as partitions são fatiadas. Paralelismo máximo = número de partitions.
- Fora do group: outro group lê o tópico inteiro de novo.

Isso substitui o Fanout Exchange: você não duplica a mensagem no broker para cada “fila”; você duplica a **leitura**.

Mais consumers que partitions, no mesmo group → workers ociosos. O cenário *Rebalance* deixa isso visível.

## 4. Offset commit ≠ AMQP ack, mas ensina a mesma disciplina

| Auto-commit | Manual |
|---|---|
| Offset anda sozinho depois do processamento simulado | Você aperta Commit ou Nack |
| Mais simples, risco de “commitar cedo” no mundo real | Nack **não** anda o offset → a mensagem volta (at-least-once) |

Kafka é at-least-once por padrão. Exactly-once exige idempotência + transactions — fora do escopo visual deste lab.

## 5. Headers não roteiam

Record headers são metadados úteis (trace id, event-type, tenant). O broker **não** escolhe partition por header. O cenário *Headers* mostra o consumidor pulando o registro (`skip`) e avançando offset. Compare com Headers Exchange (`x-match`) do AMQP, onde a mensagem nem entra na queue.

## 6. DLT e retention

Não há DLX nativo como no RabbitMQ. O padrão de mercado é:

- consumer recusa (neste lab: Nack)
- aplicação (ou Spring / Kafka Connect / Lambda) publica em `*.dlt`
- retention do tópico principal expira o registro

O log original continua até a retention, mesmo depois do “consume”.

## 7. O que o Serverless tira da sua frente

[MSK Serverless](https://docs.aws.amazon.com/msk/latest/developerguide/serverless.html) e equivalentes gerenciados:

- você não escolhe instance type, disco, replication factor
- AWS coloca replicas em AZs e escala capacidade
- cobrança por storage + throughput, não por broker-hora

O que **não** some:

- desenho de keys e partitions
- consumer groups e rebalance
- cota **por partition** (na AWS, da ordem de 5 MB/s in / 10 MB/s out — confira o quota da conta)
- autenticação (IAM no MSK Serverless; sem SASL/SCRAM)
- hot keys continuam um problema de aplicação

O cenário *Kafka Serverless* pinta o tópico dentro de um “cloud box” e alerta quando uma partition recebe um burst — o analogo visual da cota.

## 8. Mapa mental para o dia a dia

1. Qual o agregado? Essa é a key.
2. Quantas partitions? Esse é o teto de paralelismo do group.
3. Quem precisa da cópia inteira? Isso é outro group, não outra partition.
4. O que acontece no retry? Offset manual + DLT.
5. No serverless: a partition quente estoura cota mesmo com cluster “infinito”.
