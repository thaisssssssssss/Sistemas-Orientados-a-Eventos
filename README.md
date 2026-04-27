# Sistema de Monitoramento de Voos (OpenSky + Kafka)


## Authors

- [@liviascopel](https://www.github.com/liviascopel)
- [@thaisssssssssss](https://www.github.com/thaisssssssssss)
- [@yuri](https://www.github.com/yuri) (modificar)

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

### Eventos primitivos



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
kafka-topics.sh --create --topic opensky-events --bootstrap-server localhost:9092
kafka-topics.sh --create --topic opensky-alerts --bootstrap-server localhost:9092
```
### 3. Rodar o produtor e o consumidor