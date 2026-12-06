# Passo 4 — Demo “fanout” (broadcast)

## O que foi feito

1. **Um tópico** `compra.fanout`
2. **Dois consumer groups** no mesmo tópico
   - `kafkalab-fanout-email` → `CompraFanoutEmailConsumer`
   - `kafkalab-fanout-sms` → `CompraFanoutSmsConsumer`
3. **Demo:** `POST /compras/demo/fanout` — um publish, **dois** logs (email + SMS)

## Kafka ≠ fanout exchange do AMQP

| | **Rabbit fanout** | **Este lab (Kafka)** |
| --- | --- | --- |
| Mecanismo | Exchange copia para **todas as filas** ligadas | **Cada consumer group** tem seu próprio offset no **mesmo** tópico |
| Publish | Uma mensagem na exchange | Uma mensagem no tópico |
| Independência | Filas isoladas | Groups isolados (um pode atrasar sem bloquear o outro) |
| Routing key | Ignorada | Irrelevante para o broadcast |

**Decisão:** broadcast = **1 tópico + N groups**. É o idiomático Kafka e espelha “1 publish → N processadores” sem duplicar publish no producer (**DRY** / **KISS**).

Publicar duas vezes (email topic + sms topic) foi descartado: parece fanout na API, mas é o producer fazendo o trabalho do broker.

## Alternativas descartadas

| Alternativa | Por que não |
| --- | --- |
| Dois tópicos + double send no producer | Duplica I/O e quebra o aprendizado de consumer group. |
| Partitions = “canais” email/sms | Partição não é broadcast; é paralelismo/ordenação. |
| MirrorMaker / Connect | Infra demais para o lab. |

## Smoke

```bash
curl -si -X POST http://localhost:8080/compras/demo/fanout
# logs: [FANOUT-EMAIL] e [FANOUT-SMS] para a mesma key
```
