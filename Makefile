.PHONY: up down logs producer consumer dbt-run dbt-test dbt-docs clean status

## ─── Start full stack ────────────────────────────────────────
up:
	docker-compose up -d --build
	@echo ""
	@echo "✅ Stock Market Lakehouse is running!"
	@echo ""
	@echo "   🌐 Kafka UI        → http://localhost:8080"
	@echo "   ⚡ Flink Dashboard → http://localhost:8081"
	@echo "   🗄️  MinIO Console   → http://localhost:9001  (minioadmin / minioadmin123)"
	@echo "   📊 Superset        → http://localhost:8088  (admin / admin)"
	@echo ""
	@echo "   Give it ~30s for all services to fully start."

## ─── Stop everything ─────────────────────────────────────────
down:
	docker-compose down -v

## ─── Service status ──────────────────────────────────────────
status:
	docker-compose ps

## ─── Logs ────────────────────────────────────────────────────
logs:
	docker-compose logs -f

producer:
	docker-compose logs -f producer

consumer:
	docker-compose logs -f flink-consumer

## ─── dbt ─────────────────────────────────────────────────────
dbt-run:
	cd dbt_project && dbt run --profiles-dir .

dbt-test:
	cd dbt_project && dbt test --profiles-dir .

dbt-docs:
	cd dbt_project && dbt docs generate && dbt docs serve --port 8090
	@echo "📖 dbt docs → http://localhost:8090"

## ─── Postgres quick queries ──────────────────────────────────
db-stats:
	docker exec -it postgres psql -U lakehouse -d stock_market -c \
	"SELECT ticker, COUNT(*) trades, ROUND(AVG(price)::numeric,2) avg_price \
	 FROM raw.stock_trades GROUP BY ticker ORDER BY trades DESC LIMIT 10;"

## ─── Clean ───────────────────────────────────────────────────
clean:
	docker-compose down -v --remove-orphans
	find . -name "__pycache__" -exec rm -rf {} + 2>/dev/null || true
	find . -name "*.pyc" -delete 2>/dev/null || true
	rm -rf dbt_project/target dbt_project/dbt_packages
