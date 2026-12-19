# Запуск лабораторної роботи № 4

Команди виконуються в PowerShell із каталогу `LR04_Shmahailo`. Перед запуском збережіть попередні результати окремо.

<a id="setup"></a>

## Підготовка середовища

Використовуються вже перевірені в ЛР №1–3 образи Kafka/ZooKeeper 7.9.11 і Cassandra 4.1.12.
Одноброкерний Kafka і одновузлова Cassandra дозволяють перевірити транзакції та відновлення додатків, але не фізичне відключення брокера без простою.
Попередні контейнери зупиняються без видалення збережених даних.
Сервіси не публікують порти в хост; клієнти згодом працюватимуть в мережі Compose.
Розрахункові ліміти трьох контейнерів — приблизно 4.25 ГіБ. З доступними Docker 6.7 ГіБ можна запускати їх після зупинки ЛР №3.

### 1. У PowerShell зупинити попередні лабораторні (не видаляти)
```powershell
cd C:\Projects\distributed-databases-labs
docker compose -f .\LR01_Shmahailo\docker-compose.yml stop
docker compose -f .\LR02_Shmahailo\docker-compose.yml stop
docker compose -f .\LR03_Shmahailo\docker-compose.yml stop
docker ps
```

### 2. Запуск Kafka та Cassandra
Має бути директорія C:\Projects\distributed-databases-labs\LR04_Shmahailo, у ній docker-compose.yml та bootstrap.cql.
```powershell
cd C:\Projects\distributed-databases-labs\LR04_Shmahailo
docker compose config --quiet
docker compose up -d --wait --wait-timeout 240 zookeeper kafka
docker compose up -d --wait --wait-timeout 300 cassandra
docker compose ps
docker compose exec -T kafka kafka-topics --version
docker compose exec -T cassandra nodetool status
docker compose exec -T cassandra cqlsh -e "SELECT cluster_name, release_version, data_center FROM system.local;"
```

### 3. Створити шість топіків
```powershell
$topics = [ordered]@{
    "solar-input-shmahailo-lr04" = 6
    "solar-devices-shmahailo-lr04" = 6
    "solar-sessions-shmahailo-lr04" = 6
    "solar-anomalies-shmahailo-lr04" = 6
    "solar-invalid-shmahailo-lr04" = 6
    "solar-benchmark-shmahailo-lr04" = 6
}
foreach ($t in $topics.GetEnumerator()) {
    docker compose exec -T kafka kafka-topics --bootstrap-server kafka:29092 --create --if-not-exists --topic $t.Key --partitions $t.Value --replication-factor 1
    if ($LASTEXITCODE -ne 0) { throw "Cannot create topic $($t.Key)" }
}
docker compose exec -T kafka kafka-configs --bootstrap-server kafka:29092 --entity-type topics --entity-name solar-devices-shmahailo-lr04 --alter --add-config cleanup.policy=compact
docker compose exec -T kafka kafka-topics --bootstrap-server kafka:29092 --list
docker compose exec -T kafka kafka-topics --bootstrap-server kafka:29092 --describe --topic solar-input-shmahailo-lr04
```

### 4. Створити схеми Cassandra
```powershell
docker compose cp bootstrap.cql cassandra:/tmp/bootstrap.cql
docker compose exec -T cassandra cqlsh -f /tmp/bootstrap.cql
docker compose exec -T cassandra cqlsh -e "USE solar_lr04_shmahailo; DESCRIBE TABLES;"
```

Має бути п'ять таблиць: session_summaries, daily_stats, transaction_log, transaction_events, anomalies.

Команда `docker compose down -v` видаляє томи з даними.

<a id="streams"></a>

## Обробка подій у Kafka Streams

### Архітектура
- Python Producer: 500 сонячних панелей, 30 с між показаннями одного пристрою.
- Kafka Streams 3.7.1 (бібліотека з наданого викладачем дистрибутива); Kafka broker Confluent 7.9.11.
- GlobalKTable довідника панелей, KStream телеметрії, join, фільтрація, три правила аномалій.
- RocksDB Session Store + changelog, gap 5 хв, grace 1 хв; фінальні вікна через suppression.
- exactly_once_v2 (Kafka→Kafka), споживач read_committed, commit лише після перевірки.
- Синтетичний historical replay за event-time. Два набори по 6 показань на кожну панель; між останньою подією першої сесії та першою другої — 450 с.
- 6 000 показань, очікувано 1 000 сесій, 27 контрольних аномалій, 1 некоректний запис. 12 контрольних маркерів просувають event-time на кожній з 6 партицій і не потрапляють в агрегати.
- Енергія E=sum(P_i × 30)/3600 Вт·год (показання представляють 30-секундний інтервал); duration_seconds = час останньої події мінус час першої (150 с для 6 показань).
- Швидкість нормального потоку 500/30 = 16,67 msg/s. Прискорений replay за замовчуванням — не твердження про реальну частоту сенсора; параметр --rate 17 обмежує швидкість відправлення, але не відтворює паузи в wall-clock.

Стан сесій зберігається у RocksDB. Коефіцієнт реплікації дорівнює 1. Буфер фінальних результатів не обмежено за розміром, тому для тривалого потоку потрібно налаштувати ліміт пам’яті.

### 1. Перед запуском
У папці LR04_Shmahailo:
```powershell
cd C:\Projects\distributed-databases-labs\LR04_Shmahailo
docker compose ps
$topics = [ordered]@{
  "solar-input-shmahailo-lr04" = 6
  "solar-devices-shmahailo-lr04" = 6
  "solar-sessions-shmahailo-lr04" = 6
  "solar-anomalies-shmahailo-lr04" = 6
  "solar-invalid-shmahailo-lr04" = 6
  "solar-benchmark-shmahailo-lr04" = 6
}
foreach ($t in $topics.GetEnumerator()) {
  docker compose exec -T kafka kafka-topics --bootstrap-server kafka:29092 --create --if-not-exists --topic $t.Key --partitions $t.Value --replication-factor 1
  if ($LASTEXITCODE -ne 0) { throw "Cannot create topic $($t.Key)" }
}
docker compose exec -T kafka kafka-configs --bootstrap-server kafka:29092 --entity-type topics --entity-name solar-devices-shmahailo-lr04 --alter --add-config cleanup.policy=compact
docker compose exec -T kafka kafka-topics --bootstrap-server kafka:29092 --list
docker compose cp bootstrap.cql cassandra:/tmp/bootstrap.cql
docker compose exec -T cassandra cqlsh -f /tmp/bootstrap.cql
docker compose exec -T cassandra cqlsh -e "USE solar_lr04_shmahailo; DESCRIBE TABLES;"
```

### 2. Образи і тести
```powershell
New-Item -ItemType Directory -Force results
docker build --progress=plain -t solar-streams-shmahailo-lr04 -f Dockerfile.streams . 2>&1 | Tee-Object results/build_streams.txt
docker build -t solar-python-shmahailo-lr04 -f Dockerfile.python .
docker run --rm -v "$($PWD.Path):/app" solar-python-shmahailo-lr04 python -m unittest -v test_solar_data
```
Maven автоматично запускає тест топології під час build. Потрібен інтернет для завантаження базових Docker-образів і залежностей.

### 3. Згенерувати дані, потім запустити Streams
```powershell
docker run --rm --name producer-shmahailo-lr04 --network lr04_shmahailo_default -v "$($PWD.Path):/app" solar-python-shmahailo-lr04 python produce_shmahailo.py 2>&1 | Tee-Object results/producer_console.txt
docker volume create lr04_shmahailo_streams_state
docker run -d --name streams-shmahailo-lr04 --network lr04_shmahailo_default --memory 1400m -v lr04_shmahailo_streams_state:/state solar-streams-shmahailo-lr04
docker logs --tail 70 streams-shmahailo-lr04
```
Не запускати producer повторно: stream_expected.json захищає від випадкового повторного надсилання. Реєстр завантажується до старту Streams, щоб GlobalKTable був готовий до join.

### 4. Перевірити всі вихідні повідомлення
```powershell
docker run --rm --name consumer-shmahailo-lr04 --network lr04_shmahailo_default -v "$($PWD.Path):/app" solar-python-shmahailo-lr04 python verify_streams_shmahailo.py 2>&1 | Tee-Object results/verification_console.txt
docker logs streams-shmahailo-lr04 2>&1 | Set-Content results/streams_console.txt -Encoding UTF8
docker ps
```
Очікувано: sessions=1000, telemetry_aggregated=6000, anomalies=27, invalid=1, duplicates=0.

<a id="transactions"></a>

## Запис у Cassandra та перевірка 2PC

Потрібен успішний попередній етап: results/stream_expected.json,
Kafka Streams у стані RUNNING, 1000 перевірених фінальних сесій,
27 аномалій, 1 некоректний запис. Не запускайте генератор повторно.
Образ solar-python-shmahailo-lr04 вже містить потрібні залежності,
тому перебудовувати його не потрібно.

### 1. Модульні тести
```powershell
cd C:\Projects\distributed-databases-labs\LR04_Shmahailo
docker run --rm -v "$($PWD.Path):/app" solar-python-shmahailo-lr04 python -m unittest -v test_two_phase_shmahailo
```

### 2. Запис із Kafka до Cassandra
```powershell
docker run --rm --name sink-shmahailo-lr04 --network lr04_shmahailo_default -v "$($PWD.Path):/app" solar-python-shmahailo-lr04 python -u sink_shmahailo.py 2>&1 | Tee-Object results/sink_console.txt
```

Ця команда може тривати кілька хвилин. У ній виконуються всі LWT та logged batches
для 1000 транзакцій, а потім незалежна перевірка записів, енергії, кількості подій,
і 4000 фаз журналу. Підтвердження offset відбувається після ACK Cassandra.
Процес використовує нову групу споживачів, тому може безпечно повторити читання
після помилки (у разі конфлікту payload потрібно зупинитися і розібратися).
Очікуються 1000 COMMITTED, 1000 session_summaries, 1000 daily_stats contributions,
500 денних підсумків, 27 anomalies, 6000 агрегованих подій.

```powershell
docker compose exec -T cassandra cqlsh -e "SELECT run_id, transaction_id, status, participant_one_ready, participant_two_ready FROM solar_lr04_shmahailo.transaction_log LIMIT 5;"
docker compose exec -T cassandra cqlsh -e "SELECT device_id, session_start, event_count, total_energy_wh FROM solar_lr04_shmahailo.session_summaries LIMIT 5;"
```

### 3. Ідемпотентний replay
```powershell
docker run --rm --name replay-shmahailo-lr04 --network lr04_shmahailo_default -v "$($PWD.Path):/app" solar-python-shmahailo-lr04 python -u sink_shmahailo.py --replay 2>&1 | Tee-Object results/replay_console.txt
```
Очікуються 0 нових транзакцій, 1000 повторно використаних, незмінна кількість та енергія.
Новий consumer group повторно читає реальні Kafka-повідомлення.

### 4. Аварійні експерименти 2PC
```powershell
docker run --rm --name fault-probe-shmahailo-lr04 --network lr04_shmahailo_default -v "$($PWD.Path):/app" solar-python-shmahailo-lr04 python -u fault_probe_shmahailo.py 2>&1 | Tee-Object results/fault_console.txt
```
Окремі run_id не змінюють основний набір. Тести:
- відмова голосу другого учасника -> ABORT, 0 + 0 рядків;
- примусове аварійне завершення дочірнього Python-процесу після PREPARED;
- після durable COMMIT_DECIDED (до logged batch);
- після logged batch, до COMMITTED.
У трьох останніх тестах реально завершується процес із кодом 73, інший процес
читає збережений стан Cassandra і повторює протокол до COMMITTED.
Повторна спроба не дублює дані. Очікується 4/4 PASS.

### 5. Kafka consume-transform-produce benchmark
```powershell
docker run --rm --name delivery-benchmark-shmahailo-lr04 --network lr04_shmahailo_default -v "$($PWD.Path):/app" solar-python-shmahailo-lr04 python -u benchmark_delivery_shmahailo.py 2>&1 | Tee-Object results/delivery_console.txt
```
Скрипт створює дві унікальні тестові теми (1 партиція кожна), завантажує 2000 однакових
вхідних записів і обробляє їх у шести незалежних випадках: три семантики без збою
та три із примусовим завершенням дочірнього процесу під час першого пакета (до 100).
У кожному clean експерименті очікуються 2000 унікальних записів без втрат/дублікатів.
at-most-once fault: commit offset до запису -> втрата першого пакета.
at-least-once fault: запис до commit offset -> дублювання першого пакета.
exactly-once fault: вихідні повідомлення + offsets в одній Kafka-транзакції; після
перезапуску той самий transactional.id скасовує попередню незавершену транзакцію.
read_committed має показати 0 втрат і 0 дублікатів, read_uncommitted — більше записів.
Показник worker_processing_per_s — швидкість consume-transform-produce під час активної
роботи; wall_elapsed_s містить запуск/відновлення/переприєднання consumer group.
Це ізольований однаковий конвеєр для порівняння гарантій, не швидкість складної
session-window топології та не енд-ту-енд транзакції між Kafka і Cassandra.
Фактичні значення будуть записані до delivery_benchmark.csv/json.

### 6. Перезапуск Streams після завершеної обробки
Цей тест перевіряє повторний запуск з наявним state volume і committed offsets;
він не імітує збій посеред обробки конкретного відкритого вікна.
```powershell
Copy-Item results/stream_verification.json results/stream_verification_initial.json -Force
docker kill streams-shmahailo-lr04
docker start streams-shmahailo-lr04
docker run --rm --name verify-restart-shmahailo-lr04 --network lr04_shmahailo_default -v "$($PWD.Path):/app" solar-python-shmahailo-lr04 python verify_streams_shmahailo.py 2>&1 | Tee-Object results/restart_console.txt
Copy-Item results/stream_verification.json results/stream_verification_restart.json -Force
docker logs streams-shmahailo-lr04 2>&1 | Set-Content results/streams_console.txt -Encoding UTF8
docker ps
```

### Обмеження та методика
2PC реалізовано на рівні прикладного координатора з двома логічними учасниками
(session_summaries, daily_stats) у Cassandra. Це не XA між незалежними СУБД.
PREPARE перевіряє дані та готовність учасників і зберігає їхні голоси.
До рішення COMMIT бізнес-таблиці не змінюються; ABORT до рішення не вимагає видалень.
Після durable COMMIT рішення не скасовується: повторна спроба завершує запис.
Умовні операції LWT (IF NOT EXISTS, IF status=...) перевіряють поточний стан перед його зміною.
Logged batch записує обидві таблиці одним пакетом, але Cassandra не забезпечує
загальну cross-partition ізоляцію; читачі мають перевіряти COMMITTED.
Щоб не дублювати денну статистику, daily_stats зберігає внесок кожної сесії за
детермінованим session_id, а денна сума обчислюється при читанні, без counters.
Сесії, які перетинають UTC-північ, відхиляються (для їх поділу потрібна телеметрія
по окремих показаннях). Лабораторні сесії розміщені в межах одного дня.
RF=1, тести не відтворюють втрату диска/брокера, багатовузлові відмови чи production HA.
Для Cassandra відновлення спирається на журнал координатора та повторення ідемпотентних операцій.

<a id="dashboard"></a>

## Faust Table і панель моніторингу

Стан завершених сесій із Cassandra перевіряє окремий застосунок Faust.

### 1. Перевірити Faust Table

Dockerfile.faust фіксує faust-streaming 0.15.4 та aiokafka 0.15.0;
перевірка імпорту Kafka-драйвера та pip check виконуються під час збирання образу.
З кореня LR04_Shmahailo:
```powershell
docker build -t solar-faust-shmahailo-lr04 -f Dockerfile.faust .
docker run --rm --name faust-shmahailo-lr04 --network lr04_shmahailo_default -v "$($PWD.Path):/app" solar-faust-shmahailo-lr04 python -u run_faust_projection.py 2>&1 | Tee-Object results/faust_console.txt
```

Команда створює унікальний Kafka topic, передає 1000 перевірених завершених сесій
і повторює 10 з тих самих записів; Faust worker має накопичити стан по 500 панелях.
Table використовує memory:// з Kafka changelog, RF=1, без standby.
Значення ключа панелі — словник внесків за session_id; повтор не збільшує енергію.
Перевіряються усі 500 підсумків Cassandra незалежно, очікуються 1000 унікальних
сесій та 6000 подій. Записуються faust_panel_state.csv, faust_state_verification.json
та faust_worker_console.txt. Якщо worker не стартує, перегляньте журнал:
```powershell
Get-Content results/faust_worker_console.txt -Tail 80
```

За результатами запуску Faust відкинув 10 повторів і підтвердив 500 добових підсумків. Відновлення Faust після втрати стану в пам’яті не перевіряли.

### 2. Згенерувати dashboard
Потрібні фактичні CSV/JSON попередніх експериментів. Faust файл, якщо є, додається автоматично.
```powershell
docker run --rm -v "$($PWD.Path):/app" solar-python-shmahailo-lr04 python build_dashboard_shmahailo.py
Start-Process .\results\dashboard_shmahailo.html
```


Сторінка відображає збережені результати експерименту. Для фільтрування потрібен JavaScript.
