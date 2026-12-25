.PHONY: help config up down restart status logs up-optional clean

help:
	@echo "Commandes SocialPulse (SOC-5) :"
	@echo "  make config       Valide la syntaxe docker-compose.yml"
	@echo "  make up           Démarre le socle principal (MinIO, Kafka, Spark, PostgreSQL, Streamlit)"
	@echo "  make up-optional  Démarre aussi Airflow (extension optionnelle)"
	@echo "  make down         Arrête les conteneurs (conserve les volumes)"
	@echo "  make status       Affiche l'état des services"
	@echo "  make logs         Suit les logs de tous les services"
	@echo "  make clean        Arrête et supprime les volumes (ATTENTION : perte de données locales)"

config:
	docker compose config

up:
	docker compose up -d --build

up-optional:
	docker compose --profile optional up -d --build

down:
	docker compose --profile optional down

restart:
	docker compose restart

status:
	docker compose ps

logs:
	docker compose logs -f --tail=100

clean:
	docker compose --profile optional down -v
