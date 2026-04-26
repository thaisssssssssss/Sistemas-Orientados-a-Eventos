# Sistemas-Orientados-a-Eventos
Trabalho prático da disciplina de Sistemas Orientados a Eventos.

Para rodar: 
- docker compose up -d
- kafka-topics.sh --bootstrap-server localhost:9092 --create --topic flight-raw-topic --partitions 1 --replication-factor