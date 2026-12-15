.PHONY: up down logs init batch streaming ps clean urls jupyter

up:            ## démarre tout le pipeline (docker compose up -d)
	docker compose up -d

down:          ## arrête tout (volumes conservés)
	docker compose down

clean:         ## arrête tout ET supprime les volumes (données effacées)
	docker compose down -v

logs:          ## suit les logs du pipeline
	docker compose logs -f init spark-batch producer spark-streaming

init:          ## (re)lance uniquement l'ingestion init.sh
	docker compose up -d --no-deps init

batch:         ## rejoue le job Spark batch
	docker compose up spark-batch

streaming:     ## suit le streaming Kafka
	docker compose logs -f spark-streaming producer

ps:            ## état des conteneurs
	docker compose ps

urls:          ## affiche les URLs des interfaces
	@echo "Dashboard Streamlit : http://localhost:8501"
	@echo "HDFS NameNode UI    : http://localhost:9870"
	@echo "Spark Master UI    : http://localhost:8080"
	@echo "Jupyter             : http://localhost:8888  (token: bigdata)"
	@echo "mongo-express       : http://localhost:8081"
	@echo "Kafka               : localhost:9092 (topic: meteo-live)"
	@echo "MongoDB             : localhost:27017"
