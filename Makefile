COMPOSE = docker compose
CHAOS = docker compose -f docker-compose.yml -f docker-compose.chaos.yml

.PHONY: up chaos-up down reset logs test chaos break psql

up:          ## start everything, well-behaved processor
	$(COMPOSE) up -d --build

chaos-up:    ## start everything with failure injection on
	$(CHAOS) up -d --build

down:
	$(COMPOSE) down

reset:       ## wipe the database volume and start fresh
	$(COMPOSE) down -v

logs:
	$(COMPOSE) logs -f api worker webhook-receiver

test:        ## run the test suite inside the api container
	$(COMPOSE) build api
	$(COMPOSE) run --rm api pytest

chaos:       ## run the chaos test against a running stack (make chaos N=10000)
	python3 scripts/chaos_test.py --payments $${N:-2000} --concurrency $${C:-50}

break:       ## corrupt one processor record to demo reconciliation
	$(COMPOSE) exec api python scripts/inject_break.py

psql:
	$(COMPOSE) exec db psql -U ledgerline ledgerline
