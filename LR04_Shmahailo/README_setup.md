# Лабораторна робота №4 — підготовка середовища
Шмагайло Назар Романович, ТР-62мп. Варіант 1В: сонячні електростанції Київської області.
Kafka Streams, Session Windows (gap 5 хв), 2PC, Cassandra.

Цей пакет містить тільки підготовку середовища. Java/Python код, тести, результати та dashboard будуть додані на наступному етапі. 
Використовуються вже перевірені в ЛР №1–3 образи Kafka/ZooKeeper 7.9.11 і Cassandra 4.1.12.
Одноброкерний Kafka і одновузлова Cassandra дозволяють перевірити транзакції та відновлення додатків, але не фізичне відключення брокера без простою.
Попередні контейнери зупиняються без видалення збережених даних.
Сервіси не публікують порти в хост; клієнти згодом працюватимуть в мережі Compose.
Розрахункові ліміти трьох контейнерів — приблизно 4.25 ГіБ. З доступними Docker 6.7 ГіБ можна запускати їх після зупинки ЛР №3.

## 1. У PowerShell зупинити попередні лабораторні (не видаляти)
```powershell
cd C:\Projects\distributed-databases-labs
docker compose -f .\LR01_Shmahailo\docker-compose.yml stop
docker compose -f .\LR02_Shmahailo\docker-compose.yml stop
docker compose -f .\LR03_Shmahailo\docker-compose.yml stop
docker ps
```

## 2. Розпакувати пакет у корінь репозиторію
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

## 3. Створити шість топіків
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

## 4. Створити схеми Cassandra
```powershell
docker compose cp bootstrap.cql cassandra:/tmp/bootstrap.cql
docker compose exec -T cassandra cqlsh -f /tmp/bootstrap.cql
docker compose exec -T cassandra cqlsh -e "USE solar_lr04_shmahailo; DESCRIBE TABLES;"
```

Має бути п'ять таблиць: session_summaries, daily_stats, transaction_log, transaction_events, anomalies.
Збережіть фактичний консольний вивід; надішліть його перед переходом до етапу програмування.
У разі помилки надішліть її текст. Не використовуйте docker compose down -v: він видалить volumes.
