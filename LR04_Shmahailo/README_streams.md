# ЛР №4 — потокова обробка, етап 2
Шмагайло Назар Романович, ТР-62мп, варіант 1В.

## Архітектура
- Python Producer: 500 сонячних панелей, 30 с між показаннями одного пристрою.
- Kafka Streams 3.7.1 (бібліотека з наданого викладачем дистрибутива); Kafka broker Confluent 7.9.11.
- GlobalKTable довідника панелей, KStream телеметрії, join, фільтрація, три правила аномалій.
- RocksDB Session Store + changelog, gap 5 хв, grace 1 хв; фінальні вікна через suppression.
- exactly_once_v2 (Kafka→Kafka), споживач read_committed, commit лише після перевірки.
- Синтетичний historical replay за event-time. Два набори по 6 показань на кожну панель; між останньою подією першої сесії та першою другої — 450 с.
- 6 000 показань, очікувано 1 000 сесій, 27 контрольних аномалій, 1 некоректний запис. 12 контрольних маркерів просувають event-time на кожній з 6 партицій і не потрапляють в агрегати. Перевірка не підміняє тест аварії.
- Енергія E=sum(P_i × 30)/3600 Вт·год (показання представляють 30-секундний інтервал); duration_seconds = час останньої події мінус час першої (150 с для 6 показань).
- Швидкість нормального потоку 500/30 = 16,67 msg/s. Прискорений replay за замовчуванням — не твердження про реальну частоту сенсора; параметр --rate 17 обмежує швидкість відправлення, але не відтворює паузи в wall-clock.

Kafka Streams використовує нативний session state store, а не неофіційну реалізацію Kafka Streams на Python. Пункт методички про Faust Table стосується Python; нативний state store реалізує основне завдання Kafka Streams. Окремий Faust-компонент, 2PC, Cassandra sink, експеримент зі збоями й dashboard — наступні етапи. RF=1 тільки для локального навчального стенда. Unbounded suppression buffer придатний для обмеженої вибірки лабораторної; у production потрібен ліміт ресурсів.

## 1. Перед запуском
У папці LR04_Shmahailo після розпакування архіву:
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

## 2. Образи і тести
```powershell
New-Item -ItemType Directory -Force results
docker build --progress=plain -t solar-streams-shmahailo-lr04 -f Dockerfile.streams . 2>&1 | Tee-Object results/build_streams.txt
docker build -t solar-python-shmahailo-lr04 -f Dockerfile.python .
docker run --rm -v "$($PWD.Path):/app" solar-python-shmahailo-lr04 python -m unittest -v test_solar_data
```
Maven автоматично запускає тест топології під час build. Потрібен інтернет для завантаження базових Docker-образів і залежностей. Якщо build завершився помилкою, не переходити далі; надіслати вивід.

## 3. Згенерувати дані, потім запустити Streams
```powershell
docker run --rm --name producer-shmahailo-lr04 --network lr04_shmahailo_default -v "$($PWD.Path):/app" solar-python-shmahailo-lr04 python produce_shmahailo.py 2>&1 | Tee-Object results/producer_console.txt
docker volume create lr04_shmahailo_streams_state
docker run -d --name streams-shmahailo-lr04 --network lr04_shmahailo_default --memory 1400m -v lr04_shmahailo_streams_state:/state solar-streams-shmahailo-lr04
docker logs --tail 70 streams-shmahailo-lr04
```
Не запускати producer повторно: stream_expected.json захищає від випадкового повторного надсилання. Реєстр завантажується до старту Streams, щоб GlobalKTable був готовий до join. Якщо producer частково виконався, повідомити про помилку перед повтором.

## 4. Перевірити всі вихідні повідомлення
```powershell
docker run --rm --name consumer-shmahailo-lr04 --network lr04_shmahailo_default -v "$($PWD.Path):/app" solar-python-shmahailo-lr04 python verify_streams_shmahailo.py 2>&1 | Tee-Object results/verification_console.txt
docker logs streams-shmahailo-lr04 2>&1 | Set-Content results/streams_console.txt -Encoding UTF8
docker ps
```
Очікувано: sessions=1000, telemetry_aggregated=6000, anomalies=27, invalid=1, duplicates=0. Якщо вивід інший — надіслати фактичний результат. Не видаляти volumes, не перезапускати producer.

## 5. Наступний етап
Надіслати вивід PowerShell і архів:
```powershell
Compress-Archive -Path results\* -DestinationPath LR04_streams_results.zip -Force
```
До наступних тестів зберегти Streams контейнер і його state volume.

## Попередня локальна QA
Python: 6 unit tests; Java: компіляція на бібліотеках Kafka 3.7.1 з наданого архіву, TopologyTestDriver (join, агрегація, 2 сесії, anomaly, invalid, EOS configuration). Повний offline replay 6000 записів у TestDriver: 1000/1000 сесій збіглися з незалежною Python-еталонною моделлю, 27/27 аномалій. Це не вимірювання на Windows/Docker, не live EOS-тест. Реальний запуск Maven/контейнерів, транзакційне відновлення та швидкість будуть перевірені окремо.
