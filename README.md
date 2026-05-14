# Sistema de Monitoramento de Voos (OpenSky + Kafka)


## Autores

- [@liviascopel](https://www.github.com/liviascopel)
- [@thaisssssssssss](https://www.github.com/thaisssssssssss)
- [@yurimutz](https://www.github.com/yurimutz)

## Descrição

Este projeto implementa um sistema de monitoramento orientado a eventos utilizando **Apache Kafka**, com dados da **OpenSky REST API**.

O sistema coleta informações de voos em tempo real, publica eventos no Kafka e processa esses eventos para detectar situações de interesse.

---

## Tecnologias utilizadas

- Java 17+
- Apache Kafka
- Maven
- OkHttp (requisições HTTP)
- Jackson Databind (parse JSON)

---

## Fonte de dados

- OpenSky API:  
  https://opensky-network.org/api/states/all

---

## Funcionalidades

 * Produção de eventos de voo para tópicos Kafka.
 * Processamento assíncrono de mensagens utilizando Apache Kafka.
 * Serialização e desserialização de objetos Flight para envio e consumo de mensagens.
 * Consumo de eventos de voo em tempo real através de consumidores Kafka.
 * Estrutura preparada para geração de alertas e processamento de eventos complexos.


---

### Situações de interesse

O sistema detecta:

1. **Velocidade acima de limite**
   - Ex: > 300 m/s

2. **Altitude baixa**
   - Ex: < 1000 metros

3. **Mudança brusca de altitude**
   - Variação significativa entre eventos

---

### Evento derivado (obrigatório)

- **Comportamento anômalo de voo**
  - Ex: queda contínua de altitude em múltiplos eventos

Esses eventos são publicados em um novo tópico Kafka.

---

## Simulação de tempo real

O sistema realiza requisições periódicas à API (polling), simulando fluxo contínuo de eventos.

- Intervalo configurável (ex: 5 segundos)
- Alternativamente, pode usar dados simulados

---

## Como executar

### 1. Subir o Kafka (exemplo com Docker)

```
docker-compose up -d
```
### 2. Criar o tópico
```
kafka-topics.sh --create --topic flight-raw-topic --bootstrap-server localhost:9092
kafka-topics.sh --create --topic flight-complex-topic --bootstrap-server localhost:9092
```
### 3. Rodar o produtor e o consumidor
```
mvn exec:java -Dexec.mainClass="ufes.soe.FlightProducer"
mvn exec:java -Dexec.mainClass="ufes.soe.FlightConsumerProducer"
mvn exec:java -Dexec.mainClass="ufes.soe.FlightConsumer"
```
