.PHONY: verify
verify:            ## preflight + test gate (chạy trước khi báo done)
	@bash scripts/verify.sh

.PHONY: up down data data200 schema bench clean fb-schema fb-self-test
up:      ; docker compose up -d clickhouse
down:    ; docker compose down
data:    ; docker compose run --rm -T bench python /app/scripts/gen_parquet.py --rows 5000000 --parts 10 --out /data
data200: ; docker compose run --rm -T bench python /app/scripts/gen_parquet.py --rows 5000000 --parts 200 --out /data/many
schema:  ; docker compose exec -T clickhouse clickhouse-client --multiquery < bench/schema.sql
bench:   ; RUNS=3 ./bench/bench.sh
clean:   ; docker compose down -v && rm -rf data results/runs.csv

# Firebase/GA4 export -> ClickHouse. See docs/FIREBASE-TO-CLICKHOUSE.md
fb-schema:    ; docker compose exec -T clickhouse clickhouse-client --multiquery < sql/clickhouse/firebase_events.sql
fb-self-test: ; python3 scripts/firebase_sync.py --self-test --table fb.events
