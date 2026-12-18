# ЛР №3. Етап 2–3: базові схеми та benchmark

Варіант 1В — сонячні станції Київської області. Шмагайло Назар Романович, ТР-62мп.

## Модель даних

50 пристроїв, 30 діб UTC (19.11.2026–18.12.2026 включно), крок 2 хв:
50 × 30 × 720 = **1 080 000** унікальних показань. У кожну з трьох сирих
таблиць записуються одні й ті самі детерміновані дані. Окремо 36 000 погодинних
агрегатів. Разом 3 276 000 логічних рядків, не враховуючи репліки.
Модель синтетична: профіль 6–19 год, максимум біля 13:00, сезонність реальної
погоди не відтворюється. Показання одного умовного інвертора/сенсора, а не
потужність електростанції загалом. Поля охоплюють інтенсивність випромінювання,
хмарність, нахил панелі, температуру, ефективність, напругу, струм, потужність,
район та категорію погоди (clear при cloud_factor < 0.3).

## Схеми

| Таблиця | Partition key | Clustering key | Партицій | Рядків/партицію |
|---|---|---|---:|---:|
| telemetry_simple | device_id | measured_at DESC | 50 | 21 600 |
| telemetry_hourly | (device_id, bucket_hour) | measured_at DESC | 36 000 | 30 |
| telemetry_daily | (device_id, bucket_date) | measured_at DESC | 1 500 | 720 |
| hourly_aggregates | (device_id, bucket_date) | bucket_hour DESC | 1 500 | 24 |

План — логічні кількості рядків, не фізичні SSTable-метрики.
Усі таблиці використовують LZ4; RF 2+1 через NetworkTopologyStrategy.
Усі вузли знаходяться на одному ноутбуці, DC логічні. Для запису та читання
використовується LOCAL_QUORUM в datacenter1. Кожний UNLOGGED batch містить
до 30 вимірювань однієї партиції (для агрегатів — 24 рядки одного дня).
Запис ведеться з обмеженням конкурентних запитів. Немає пакетів через
кілька партицій. Генератор не тримає мільйон рядків у RAM: O(720 ×
concurrency + кількість записаних метрик) пам'яті; O(N) для генерації і запису
кожної схеми. Затримки запису вимірюються для запиту batch, не одного рядка.
Throughput — кількість підтверджених рядків / повний час завантаження,
включно з генерацією і підготовкою пакетів. Локальний DC підтверджує
LOCAL_QUORUM, а не ALL. Кожен виміряний запит повністю отримує рядки;
коректність результату перевіряється.

## Запуск (PowerShell)

Розпакувати пакет у корінь C:\Projects\distributed-databases-labs.
Зайти в LR03_Shmahailo. Переконатись, що 3 вузли UN.

```powershell
docker compose cp bootstrap.cql cassandra1:/tmp/bootstrap.cql
docker compose exec -T cassandra1 cqlsh -f /tmp/bootstrap.cql
docker compose exec -T cassandra1 nodetool status solar_lr03_shmahailo
docker build -f Dockerfile.python -t cassandra-python-shmahailo-lr03 .
docker run --rm -v "$($PWD.Path):/app" cassandra-python-shmahailo-lr03 python -m unittest -v test_lr03
```

Модульні тести перевіряють клієнтський код. Їхні виміри не є
результатами Cassandra. Далі окремий інтеграційний smoke-тест:

```powershell
docker run --rm --name smoke-shmahailo-lr03 --network lr03_shmahailo_default -v "$($PWD.Path):/app" cassandra-python-shmahailo-lr03 python -u benchmark_shmahailo.py --smoke
```

Smoke використовує **окремий keyspace** solar_lr03_shmahailo_smoke, два пристрої
за одну добу, 1 440 сирих рядків у кожну таблицю. Не включати smoke-метрики
до таблиць повного експерименту. Запускати повний етап лише після SUCCESS.

```powershell
New-Item -ItemType Directory -Force results
docker compose ps | Tee-Object -FilePath results/compose_status.txt
docker compose exec -T cassandra1 nodetool status solar_lr03_shmahailo | Tee-Object -FilePath results/cluster_status.txt
docker run --rm --name benchmark-shmahailo-lr03 --network lr03_shmahailo_default -v "$($PWD.Path):/app" cassandra-python-shmahailo-lr03 python -u benchmark_shmahailo.py --concurrency 12 --iterations 50 | Tee-Object -FilePath results/baseline_console.txt
```

Не запускайте одночасно інший бенчмарк. Тривалість залежить від
швидкодії ноутбука; можливий час у десятки хвилин. У разі помилки надішліть
повний traceback. Підтверджені таблиці мають checkpoint у write_summary.csv:
повторний запуск їх пропустить. Якщо таблиця заповнена лише частково,
програма не видаляє її та запропонує --allow-upsert. Це потрібно робити
свідомо: метрика повторного запису позначається як upsert, не fresh.
Не видаляйте volumes, не виконуйте down -v. Не запускайте full два рази
одночасно, не змішуйте results різних конфігурацій.

## Запити

Кожна серія має 2 warm-up + 50 виміряних ітерацій на схему.
Для черги обираються однакові пристрій і дата; порядок схем перемішується
детерміновано. Запит «остання година» повертає 30 рядків; «останні 100»
отримує 120 рядків із 4 годин і відбирає найновіші 100; 6 годин — 180 рядків.
Добова агрегація використовує 720 сирих або 24 погодинні рядки; середня
зважена за sample_count. Підрахунок та сортування включено до часу.
Для погодинного baseline запити до кількох партицій виконуються
послідовно. Оптимізований fan-out, MV та індекси — наступний етап.
Усі результати порівнюються з детермінованим генератором, не лише за
кількістю. Валідація зразків не є повним повторним скануванням мільйона
рядків. Запис усіх рядків підтверджено лише після успіху всіх batch-запитів.

## Фактичні дискові метрики (після повного SUCCESS)

```powershell
$ks = "solar_lr03_shmahailo"
$nodes = "cassandra1","cassandra2","cassandra3"
foreach ($node in $nodes) {
    docker compose exec -T $node nodetool flush $ks
}
foreach ($node in $nodes) {
    docker compose exec -T $node nodetool tablestats $ks | Set-Content "results/tablestats_$node.txt" -Encoding UTF8
    docker compose exec -T $node nodetool compactionstats | Set-Content "results/compactionstats_$node.txt" -Encoding UTF8
    foreach ($table in "telemetry_simple","telemetry_hourly","telemetry_daily","hourly_aggregates") {
        docker compose exec -T $node nodetool tablehistograms $ks $table | Set-Content "results/histogram_${node}_${table}.txt" -Encoding UTF8
    }
}
Compress-Archive -Path results\* -DestinationPath LR03_baseline_results.zip -Force
```

Ці файли потрібні для оцінки SSTable space used, compression ratio,
розміру партицій, кількості й поточного стану compaction. Вимірюємо
стан на момент збору, не примушуємо compaction — вона сама змінює метрики.
Дисковий простір за трьома вузлами — сума реплік, не логічний розмір.

## Файли результатів

- run_config.json — параметри, RF, UTC, кількість пристроїв.
- planned_partitions.csv — теоретична кількість і розмір за рядками.
- write_summary.csv, write_batches_*.csv — реальні часи підтверджень.
- read_trials.csv, read_summary.csv — реальні average/p50/p95/p99.
- baseline_console.txt, cluster_status.txt, tablestats_*, histogram_* —
  вивід локального кластера. Не підставляти вигадані вимірювання.
- У повному режимі відбувається 650 вимірюваних читань (13 серій × 50).

## Далі

Після отримання фактичного baseline: дві MV для варіанта 1 (високе
випромінювання та ясна погода), вторинний індекс, паралельний fan-out,
TTL і контроль, backup/restore, рівні узгодженості й підтвердження
реплікації в двох DC. Поточний пакет — етапи 1–3 і вимірювання диска,
а не завершений звіт усієї ЛР №3.
