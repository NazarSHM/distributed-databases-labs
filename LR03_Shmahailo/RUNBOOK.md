# Запуск лабораторної роботи № 3

Команди виконуються в PowerShell із каталогу `LR03_Shmahailo`. Перед запуском збережіть попередні результати окремо.

<a id="setup"></a>

## Підготовка кластера

Два логічні датацентри на одному ноутбуці: datacenter1 (2 вузли) і datacenter2 (1 вузол).
Загальний RF=3: 2+1 через NetworkTopologyStrategy. Кластер і дані ЛР №2 залишаються окремими.
Контейнери доступні лише в мережі Compose; клієнт Python працює в цій самій мережі.
Потрібно орієнтовно 6–8 ГіБ для Docker, рекомендовано закрити важкі програми.
Ліміт контейнера — 2 ГіБ; heap — 768 МіБ.
Два датацентри є логічними, а не фізично віддаленими.

### PowerShell
Перевірити Docker і обсяг його пам’яті:
```powershell
docker ps
[math]::Round([double](docker info --format '{{.MemTotal}}') / 1GB, 2)
```
Зупинити попередні кластери без видалення даних (за потреби):
```powershell
docker compose -f C:\Projects\distributed-databases-labs\LR01_Shmahailo\docker-compose.yml stop
docker compose -f C:\Projects\distributed-databases-labs\LR02_Shmahailo\docker-compose.yml stop
```
У директорії LR03_Shmahailo:
```powershell
docker compose config --quiet
docker compose up -d --wait --wait-timeout 300 cassandra1
docker compose up -d --wait --wait-timeout 300 cassandra2
docker compose up -d --wait --wait-timeout 300 cassandra3
docker compose ps
docker compose exec -T cassandra1 nodetool status
```
Вузли повинні послідовно стати healthy; nodetool status має показати три UN.
Якщо команда повернула помилку, зупиніться та збережіть вивід:
```powershell
docker compose logs --tail 80
```
Після підтвердження трьох UN:
```powershell
docker compose cp bootstrap.cql cassandra1:/tmp/bootstrap.cql
docker compose exec -T cassandra1 cqlsh -f /tmp/bootstrap.cql
docker compose exec -T cassandra1 nodetool status solar_lr03_shmahailo
```
Не використовувати down -v: він видалить volumes.

<a id="baseline"></a>

## Схеми даних і базові вимірювання

### Модель даних

50 пристроїв, 30 діб UTC (19.11.2026–18.12.2026 включно), крок 2 хв:
50 × 30 × 720 = **1 080 000** унікальних показань. У кожну з трьох сирих
таблиць записуються одні й ті самі детерміновані дані. Окремо 36 000 погодинних
агрегатів. Разом 3 276 000 логічних рядків, не враховуючи репліки.
Модель синтетична: профіль 6–19 год, максимум біля 13:00, сезонність реальної
погоди не відтворюється. Показання одного умовного інвертора/сенсора, а не
потужність електростанції загалом. Поля охоплюють інтенсивність випромінювання,
хмарність, нахил панелі, температуру, ефективність, напругу, струм, потужність,
район та категорію погоди (clear при cloud_factor < 0.3).

### Схеми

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

### Запуск (PowerShell)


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
швидкодії ноутбука; можливий час у десятки хвилин. Підтверджені таблиці мають checkpoint у write_summary.csv:
повторний запуск їх пропустить. Якщо таблиця заповнена лише частково,
програма не видаляє її та запропонує --allow-upsert. Це потрібно робити
свідомо: метрика повторного запису позначається як upsert, не fresh.
Не видаляйте volumes, не виконуйте down -v. Не запускайте full два рази
одночасно, не змішуйте results різних конфігурацій.

### Запити

Кожна серія має 2 warm-up + 50 виміряних ітерацій на схему.
Для черги обираються однакові пристрій і дата; порядок схем перемішується
детерміновано. Запит «остання година» повертає 30 рядків; «останні 100»
отримує 120 рядків із 4 годин і відбирає найновіші 100; 6 годин — 180 рядків.
Добова агрегація використовує 720 сирих або 24 погодинні рядки; середня
зважена за sample_count. Підрахунок та сортування включено до часу.
Для погодинного baseline запити до кількох партицій виконуються
послідовно.
Усі результати порівнюються з детермінованим генератором, не лише за
кількістю. Валідація зразків не є повним повторним скануванням мільйона
рядків. Запис усіх рядків підтверджено лише після успіху всіх batch-запитів.

### Фактичні дискові метрики (після повного SUCCESS)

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

### Файли результатів

- run_config.json — параметри, RF, UTC, кількість пристроїв.
- planned_partitions.csv — теоретична кількість і розмір за рядками.
- write_summary.csv, write_batches_*.csv — реальні часи підтверджень.
- read_trials.csv, read_summary.csv — реальні average/p50/p95/p99.
- baseline_console.txt, cluster_status.txt, tablestats_*, histogram_* —
  вивід локального кластера.
- У повному режимі відбувається 650 вимірюваних читань (13 серій × 50).

<a id="optimization"></a>

## Оптимізація, реплікація та відновлення

Не запускати заново benchmark_shmahailo.py, не видаляти volumes, не виконувати down -v.
Усі додаткові файли пишуться в results/; попередні CSV зберігаються.

### Етап 4. Дискові метрики та резервна копія до оптимізації

PowerShell у C:\Projects\distributed-databases-labs\LR03_Shmahailo:

```powershell
docker run --rm -v "$($PWD.Path):/app" cassandra-python-shmahailo-lr03 python -m unittest -v test_optimization
.\collect_stats.ps1 -Phase baseline
.\snapshot_baseline.ps1
```

Сценарії PowerShell зберігають чинну політику виконання. Знімок
(усі таблиці основного keyspace на кожному з трьох вузлів) залишиться
у Docker volumes. Це локальний фізичний snapshot, не окремий off-site backup.
Портативний логічний backup і фактичний restore тестової партиції нижче.

### Етап 5. Materialized Views і індекс

У Cassandra 4.1 MV є експериментальною можливістю; за замовчуванням
materialized_views_enabled=false. Скрипт редагує тільки цю властивість
конфігурації існуючих контейнерів і по черзі перезапускає вузли, зберігаючи
volumes. Параметр зберігається при restart, але при recreate може бути втрачений.
Не запускайте нічого паралельно з послідовним перезапуском.

```powershell
.\prepare_mv.ps1
```

**Перевірити всі три UN**, лише потім:

```powershell
.\build_optimization.ps1
```

Скрипт створює кожне подання окремо, перевіряє viewbuildstatus, потім
створює legacy 2i secondary index на weather_state та перевіряє локальний
system."IndexInfo" на всіх вузлах. Команди CQL наведено у файлі optimization.cql.

MV #1: ключ партиції (device_id, bucket_hour), додатковий clustering key
irradiance_w_m2, measured_at. Поріг 600 Вт/м² застосовується в SELECT,
а не у CREATE VIEW: Cassandra не допускає такого фільтра за неключовим
полем у визначенні view. MV #2 аналогічно cloud_factor < 0,3.
В обох MV зберігаються рядки зі значеннями IS NOT NULL,
а пороги задаються при читанні. Уточнення: IS NOT NULL означає не NULL,
значення 0 допустиме. Views дублюють дані, збільшують запис і диск.
Індекс weather_state = clear є семантично еквівалентним cloud_factor < .3
для цього набору. ALLOW FILTERING дозволено лише як контрольний бенчмарк
в обмеженій партиції в 30 показань, не глобальний scan.

```powershell
docker run --rm --name optimize-shmahailo-lr03 --network lr03_shmahailo_default -v "$($PWD.Path):/app" cassandra-python-shmahailo-lr03 python -u optimize_shmahailo.py --iterations 50 --concurrency 8 | Tee-Object -FilePath results/optimization_console.txt
```

Порівнюються одного пристрою і години однакові результати; 50 ітерацій
кожного методу, 2 warm-ups, чергування випадковим фіксованим порядком.
Fan-out: serial vs parallel (до 8 одночасних запитів), ті самі 4/6/24
партиції. Усі рядки порівнюються з моделлю. Якщо view або index не встигли
побудуватись, помилка не перетворюється на вимірювання з неповними даними.
Не припускаємо, що оптимізація обов'язково швидша при 30 рядках.

Після SUCCESS:

```powershell
.\collect_stats.ps1 -Phase optimized
```

### Етап 6. Операційний підваріант

```powershell
docker run --rm --name operations-shmahailo-lr03 --network lr03_shmahailo_default -v "$($PWD.Path):/app" cassandra-python-shmahailo-lr03 python -u operations_shmahailo.py --iterations 50 | Tee-Object -FilePath results/operations_console.txt
```

Окремий keyspace solar_lr03_ops_shmahailo не змінює дані baseline.
- 6 write CL і 5 read CL, по 50 вимірів (550), контроль результату; EACH_QUORUM
  тестується на запис, не читання. Читання тестує окрему ALL-записану мітку.
  ONE/LOCAL_ONE очікують менше підтверджень; QUORUM, LOCAL_QUORUM — 2,
  ALL/EACH_QUORUM — 3 у нашій топології 2+1.
- Портативна логічна резервна копія 720 фактичних показань однієї
  повної добової партиції у JSONL, SHA256, відновлення в нову порожню
  партицію окремої таблиці; перевірено ідентичність повного вмісту.
  Це не повне відновлення фізичного snapshot всього keyspace.
- Окреме підключення до datacenter2 із LOCAL_ONE, перевірка записаної
  маркерної мітки, 720 відновлених і 720 оригінальних рядків, SHA256.
  Датацентри логічні на одному ноутбуці, WAN не вимірюється.
- TTL 10 секунд: контроль початкового TTL та відсутності рядка після expiry.

Додатковий необов'язковий тест доступності (тільки після normal SUCCESS):
зупинити cassandra3, зачекати 20–30 секунд, виконати операційний скрипт
з --stage outage та **відразу запустити cassandra3 знову**. Лише ізольований
probe; ALL має повернути Unavailable/WriteTimeout, LOCAL_QUORUM успішний.
Не зупиняти інші вузли. Якщо помилка, все одно відновити cassandra3.
Після цього записати nodetool status.

### Етап 7. Пороги та збереження доказів

```powershell
docker run --rm -v "$($PWD.Path):/app" cassandra-python-shmahailo-lr03 python -u check_quality.py | Tee-Object -FilePath results/quality_console.txt
Compress-Archive -Path results\* -DestinationPath LR03_results.zip -Force
```

Скрипт `check_quality.py` формує `disk_summary.csv` і `quality_alerts.csv`. Цільові значення для P95, розміру партиції після ущільнення й економії дискового простору становлять відповідно менше ніж 20 мс, менше ніж 100 МБ і понад 40 %. Статус ALERT означає, що показник вийшов за визначені межі.
