.PHONY: up down logs test reset drain loadtest chaos chaos-local

up:            ## start full stack with 5 worker containers
	docker compose up -d --build --scale worker=5

down:
	docker compose down

logs:
	docker compose logs -f --tail=100 worker

reset:         ## wipe all data (fresh benchmark / chaos run)
	docker compose down -v
	$(MAKE) up

test:          ## needs local redis (db 15) + postgres relayd_test, see README
	python -m pytest tests -q

drain:         ## end-to-end processing throughput benchmark
	python loadtest/drain_benchmark.py --jobs 20000

loadtest:      ## API submit throughput (Locust UI on :8089)
	locust -f loadtest/locustfile.py --host http://localhost:8000

chaos:         ## kill worker containers mid-job, verify zero loss
	python chaos/chaos_test.py --mode docker --jobs 5000 --kills 6

chaos-local:   ## same test without Docker (worker subprocesses)
	python chaos/chaos_test.py --mode local --jobs 3000 --kills 6
