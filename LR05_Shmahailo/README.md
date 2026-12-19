# Лабораторна робота №5 — Моніторинг та алертинг енергетичних систем

**Шмагайло Назар Романович, ТР-62мп, варіант 1В.** Сонячні електростанції Київської області: виявлення аномалій та швидке реагування.

[Звіт PDF](report/LR05_Report_Shmahailo.pdf) · [Звіт Word](report/LR05_Report_Shmahailo.docx) · [Результати](results/experiment_summary.json) · [Скриншоти](screenshots/)

## Результат запуску 19.12.2026

PASS за чотирма правилами варіанта. За 49 знімками API наприкінці етапів зафіксовано 600,75 → 484,23 → 609,97 МВт. Усі 50 станцій відновили роботу. До кінця спостереження шість станцій ще мали позитивне відхилення понад 30% від середнього за доступну частину години. Для окремого правила Grafana є конфігурація, стан Firing документовано лише в Prometheus.

Повні знімки у GitHub стиснуті без втрат у results/experiment_snapshots.jsonl.gz. Експеримент створює нестиснений JSONL. Перед повторним запуском збережіть копію results, бо скрипт оновлює результати у цій папці.

## Архітектура

Симулятор 50 станцій (1–25 МВт, кадр кожні 10 секунд) → Kafka (6 партицій) → Python consumer → Cassandra. Kafka ACK, реальний lag за high watermark і committed offset, успішні CQL записи, p95 CQL latency та CQL/metadata probes збирає Prometheus; Grafana надає нативний live-dashboard та власний voltage alert.

Метрики фізичних показників симульовані. Метрики Kafka/Cassandra вимірюються на справжніх операціях. Producer не відправляє телеметрію offline/maintenance станцій; окремі події від центрального симулятора залишаються доступними. Відсутність телеметрії вимірюється на consumer за останнім успішно збереженим записом. Доставка в Cassandra ідемпотентна за первинним ключем (station,sample_ms); Kafka offset фіксується після запису. Це at-least-once з ідемпотентним upsert, не XA.

За замовчуванням симулятор розпочинає модельну добу о 12:00 (Київ) і просуває її у звичайному темпі. Це дає денні умови для тесту навіть уночі. Для реального модельного часу можна змінити SOLAR_CLOCK на local у compose та перезапустити producer. Фактичні часові мітки телеметрії, scrape та алертів не прискорюються. Генерація о 06:00–20:00; радіація залежить від часу й хмарності. Випадкова ймовірність відключення 5% на станцію і кадр у normal. Керований сценарій baseline/fault/recovery вимикає випадкові збої для відтворюваності.

## Етап 1 — запуск у Windows PowerShell

Розпакувати папку LR05_Shmahailo в C:\Projects\distributed-databases-labs. Не видаляти попередні контейнери та томи.

```powershell
cd C:\Projects\distributed-databases-labs
docker compose -f .\LR04_Shmahailo\docker-compose.yml stop
docker ps
cd .\LR05_Shmahailo
python -m unittest -v test_solar_model
docker compose config --quiet
docker compose up -d --wait --wait-timeout 240 zookeeper kafka
docker compose up -d --wait --wait-timeout 300 cassandra
docker compose exec -T kafka kafka-topics --bootstrap-server kafka:29092 --create --if-not-exists --topic solar-telemetry-shmahailo-lr05 --partitions 6 --replication-factor 1
docker compose exec -T cassandra cqlsh -f /lab/bootstrap.cql
docker compose build producer
docker compose up -d --no-build producer consumer prometheus grafana
docker compose ps
docker compose exec -T prometheus /bin/promtool check config /etc/prometheus/prometheus.yml
docker compose exec -T prometheus /bin/promtool check rules /etc/prometheus/alerts.yml
docker compose exec -T prometheus /bin/promtool test rules /etc/prometheus/alerts_test.yml
python check_stack_shmahailo.py
```

Контейнери мають сумарний ліміт 5568 MiB; у Docker Desktop було приблизно 6,7 GiB. Kafka і Cassandra не експонуються на хост. Усі HTTP-порти прив'язані до localhost. Grafana: http://localhost:3000/d/solar-lr05-shmahailo, початкові облікові дані admin/admin (змінити пароль при першому вході; тільки локальна демонстрація). Prometheus targets: http://localhost:9090/targets; alerts: http://localhost:9090/alerts; metrics: http://localhost:8000/metrics і http://localhost:8001/metrics. Якщо конфлікт порту, не зупиняти невідомі сервіси — спочатку перевірити docker ps.

## Етап 2 — контрольований експеримент

Виконувати **після** SUCCESS у check_stack і успішного тесту promtool. В окремому PowerShell:
```powershell
python -u run_experiment_shmahailo.py 2>&1 | Tee-Object results/experiment_console.txt
```

Приблизно 7 хвилин 40 с плюс запити. baseline 150 с, fault 220 с, recovery 90 с. Сценарій fault: 001–007 offline, 008 zero production, 009 різке падіння, 010 перегрів/низький ККД, 011 maintenance, 012 висока напруга 237 кВ. Під час fault через 70–100 с зробити скриншот Prometheus Alerts, карти станцій, через 190–220 с — Grafana Alert rules (власний алерт 225 кВ з for 2m може потребувати до 3 хв через інтервал 1m). Після recovery зробити скриншот відновлення. Якщо власний Grafana-алерт не перейшов у firing, перевірити його фактичний стан, не підміняти результат.

Після тесту скрипт автоматично повертає normal. Якщо PowerShell примусово завершений, повернути вручну:
```powershell
'{"scenario":"normal"}' | Set-Content control/scenario.json -Encoding ASCII
```

Повний годинний baseline (необов'язково, якщо дозволяє час): `python -u run_experiment_shmahailo.py --baseline 3700`. У швидкому тесті avg_over_time[1h] використовує **наявну** історію, мінімум 12 scrape samples, не повну годину; це має бути явно зазначено у звіті. Навіть після recovery історичний алерт може залишатися активним через попередні нульові значення. Усі правила використовують часові вікна реального Prometheus.

## PromQL

- Станції з відхиленням понад 20% від їх середнього за останню годину: `abs(solar_hourly_deviation_percent) > 20`.
- Падіння за 1 хв: `solar_power_drop_1m_percent > 20`; за 5 хв: `solar_power_drop_5m_percent > 20`.
- Відсутність телеметрії: `time() - solar_station_last_seen_timestamp_seconds > 60`.
- Відхилення від фізично очікуваної генерації: `solar_expected_deviation_percent`.
- Середня генерація: `avg(energy_power_mw)`.
- Максимум напруги за годину: `max_over_time(energy_voltage_kv[1h])`.
- Kafka успішні delivery ACK за 5m: `sum(increase(energy_messages_sent_total{status="success"}[5m]))`.
- Топ станцій: `topk(1,energy_power_mw)`.
- Відхилення частоти: `abs(energy_frequency_hz - 50) > 0.2`.

## Алерти варіанта

| Правило | Умова |
|---|---|
| SolarStationOffline | Відсутність збереженої телеметрії >60 с, крім запланованого maintenance; є 60 с на ініціалізацію consumer |
| SolarAbnormalGeneration | Абсолютне відхилення >30% від середнього за доступне вікно до 1h; online; мінімум 12 зразків; for 10s |
| SolarMassOutage | Понад 5 станцій offline |
| SolarZeroProduction | Потужність 0 за радіації >500 Вт/м² (включно з offline/maintenance; стан видно в dashboard) |

Додатково: доступність exporter, broker, CQL, Kafka lag, температура, напруга і частота. Grafana provisioned alert: максимум напруги >225 кВ, оцінка 1m, очікування 2m. Зовнішні сповіщення email/Slack необов'язкові й не налаштовані.

## Етап 3 — збереження фактичних доказів

```powershell
docker compose ps | Tee-Object results/compose_ps.txt
docker compose logs --no-color producer consumer | Set-Content results/services_console.txt -Encoding UTF8
docker compose exec -T kafka kafka-consumer-groups --bootstrap-server kafka:29092 --describe --group solar-consumer-group-shmahailo-lr05 | Tee-Object results/kafka_group.txt
docker compose exec -T cassandra cqlsh -e "SELECT count(*) FROM solar_lr05_shmahailo.telemetry_by_station; SELECT count(*) FROM solar_lr05_shmahailo.events_by_station;" | Tee-Object results/cassandra_counts.txt
docker compose exec -T cassandra cqlsh -e "SELECT station,sample_ms,power_mw,expected_mw,scenario FROM solar_lr05_shmahailo.telemetry_by_station WHERE station='SOLAR_KV_008' LIMIT 10;" | Tee-Object results/cassandra_sample.txt
docker compose exec -T cassandra cqlsh -e "SELECT * FROM solar_lr05_shmahailo.events_by_station WHERE station='SOLAR_KV_001' LIMIT 10;" | Tee-Object results/cassandra_events.txt
Compress-Archive -Path results\* -DestinationPath LR05_results.zip -Force
```

