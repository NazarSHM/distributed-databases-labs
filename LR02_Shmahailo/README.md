# Лабораторна робота №2 — Основи Cassandra

**Шмагайло Назар Романович, ТР-62мп. Варіант 1В (третій підваріант).**

Моніторинг 50 умовних СЕС Київської області. 5 груп станцій по 10
(Boryspil, Brovary, Bucha, Fastiv, Obukhiv). Синтетична доба 2026-12-18
(UTC), крок 10 хвилин, 144 показання на станцію, всього 7200.
Розподіл станцій за районами та величини не є реальними вимірами.
Денний профіль радіації та генерації спрощено.

## Схема

Keyspace solar_shmahailo, NetworkTopologyStrategy, datacenter1: 1.
Одна репліка — тільки для локального навчального вузла.

| Таблиця | Partition key | Clustering key | Кількість записів досліду |
|---|---|---|---:|
| readings_by_station | station_id | measured_at DESC | 7200 |
| weather_by_station | (station_id, reading_day) | measured_at DESC | 7200 |
| daily_generation | station_id | reading_day DESC | 50 |
| regional_summary | region | reading_day DESC | 5 |
| readings_by_region_date | (region, reading_day) | station_id ASC, measured_at DESC | 7200 |

П'ята таблиця — денормалізована копія першої для порівняння однакових
даних із різними partition keys. Очікується 21655 записів експерименту
в усіх таблицях (із дублікатом телеметрії у п'ятій); це не 21655
унікальних сенсорних показань. Окремо manual_demo.cql містить три
демонстраційні рядки першої таблиці для іншої дати та ключа, які не
входять до підрахунку експерименту.

## Відтворення в Windows PowerShell

Потрібний запущений Docker Desktop і створений docker-compose.yml
(див. нижче). Виконувати з папки LR02_Shmahailo.

```powershell
docker compose up -d --wait --wait-timeout 240
docker compose ps
docker compose exec -T cassandra nodetool status
docker compose exec -T cassandra cqlsh -e "SELECT cluster_name, release_version, data_center FROM system.local;"

New-Item -ItemType Directory -Force results
docker compose cp schema.cql cassandra:/tmp/schema.cql
docker compose exec -T cassandra cqlsh -f /tmp/schema.cql
docker compose exec -T cassandra cqlsh -e "DESCRIBE KEYSPACES;"
docker compose exec -T cassandra cqlsh -e "USE solar_shmahailo; DESCRIBE TABLES;"
docker compose cp manual_demo.cql cassandra:/tmp/manual_demo.cql
docker compose exec -T cassandra cqlsh -f /tmp/manual_demo.cql | Tee-Object -FilePath results/cqlsh_demo.txt

docker build -f Dockerfile.python -t cassandra-python-shmahailo .
docker run --rm -v "$($PWD.Path):/app" cassandra-python-shmahailo python -m unittest -v
docker run --rm --name cassandra-python-shmahailo --network lr02_shmahailo_default -v "$($PWD.Path):/app" cassandra-python-shmahailo python cassandra_shmahailo.py --host cassandra | Tee-Object -FilePath results/python_run.txt
```

Docker Python 3.11 обрано для сумісності драйвера cassandra-driver 3.29.2
та щоб не змінювати Windows Application Control. Не треба встановлювати
драйвер у Windows чи вимикати захист.

## Методика вимірювань

- Підготовлені CQL INSERT із обмеженою паралельністю 32 запити.
  Вимірюється час від подання пачки параметрів драйверу до отримання
  підтвердження всіх рядків. Не включає генерацію даних, підготовку
  CQL-операторів і верифікацію.
- Малий UNLOGGED BATCH у CQL-демонстрації містить два рядки однієї
  партиції; масове вставлення виконується через паралельні prepared
  statements, а не великі multi-partition batch.
- Python перевіряє всі п'ять таблиць, включаючи відповідність полів
  показань, відсутність пропущених/зайвих рядків у вибірці дня та
  правильність добових і районних агрегатів.
- Одна станція за добу: обидві схеми повертають ті ж 144 записи з
  відповідним ключем та часовим діапазоном.
- Цілий район за добу: послідовні запити до 10 станцій у першій
  схемі та 1 запит у другій, ті самі 1440 записів.
- 3 прогріви кожного варіанта й 20 повторів; порядок варіантів
  чергується. Медіана і P95 — час на клієнті до матеріалізації
  всіх рядків. Це локальний тест, не вимір часу дискового читання
  ізольовано і не доказ масштабування на кількох брокерах/вузлах.
- Розмір партиції порівнюється за кількістю рядків, не байтами
  SSTable. Очікувані повні партиції для чистої навчальної БД —
  144 записи за station_id та 1440 за region/date. У таблиці
  readings_by_station партиція накопичувалась би з кожною новою
  добою; для довготривалого зберігання варто додати часовий bucket.
- Третій підваріант: погодинні середні та максимальні показники
  потужності SOLAR_KV_001, всі 24 години з фактичних прочитаних
  рядків; визначення годин максимального та мінімального середнього
  (всі години при однаковому значенні).
- Енергія: сума потужностей із кроком 10 хвилин, тобто
  E = sum(P_kw * 10 / 60) у кВт·год (прямокутна апроксимація).
  Середня потужність у районі — середня на один сенсорний запис,
  не сумарна миттєва потужність району.
- Повторення з тією самою датою/seed оновлює ті самі primary keys
  (Cassandra upsert). Для чесного зіставлення вимірів у звіті
  не змішуйте перший запис із повторним оновленням. Ручні
  демонстраційні записи з окремим ключем не змінюють порівняння.

## Результати

Після успішного виконання:

- insertion_summary.csv — підтверджені вставки, час, швидкість.
- partition_rows.csv — фактична кількість рядків у 55 партиціях
  двох альтернативних схем.
- query_trials.csv, query_summary.csv — всі повтори, медіана, P95.
- hourly_power.csv — 24 погодинні точки динаміки.
- daily_station.csv, daily_region.csv — агрегована енергогенерація.
- run_summary.json — кількості, параметри та підсумок перевірки.
- cqlsh_demo.txt, python_run.txt — фактичний консольний вивід.
- powershell_full.txt — повний журнал запуску 18.12.2026 (12 тестів, усі успішні).

## Docker Compose

Конфігурація з Cassandra 4.1.12, один вузол, loopback-порт, окремий
volume. Файл docker-compose.yml уже створено на попередньому етапі,
тому в цьому пакеті його копія має той самий вміст.

## Фактичні результати 18.12.2026

- Підтверджено всі 21 655 рядків п'яти таблиць.
- Вибірка станції: 144 рядки, медіана 2,057 мс (station_id) та 2,079 мс (region/date).
- Вибірка району: 1440 рядків, медіана 21,169 мс (10 запитів) та 7,640 мс (1 запит); прискорення у 2,77 раза.
- Розподіл: 50 партицій по 144 рядки та 5 партицій по 1440 рядків.
- SOLAR_KV_001: пік середньої погодинної потужності 12,794 кВт об 11:00 UTC, за добу 79,331 кВт·год.
- Сумарна змодельована енергія 5026,303 кВт·год.

Вимірювання містяться в results/. Текстові журнали перекодовано з UTF-16
у UTF-8 для читабельного перегляду на GitHub, зміст виводу збережено.

## Звіт

- [LR02_Report_Shmahailo.pdf](report/LR02_Report_Shmahailo.pdf)
- [LR02_Report_Shmahailo.docx](report/LR02_Report_Shmahailo.docx)

Звіт містить текстові фрагменти фактичного сеансу PowerShell;
скриншоти не додано. Повний журнал: [powershell_full.txt](results/powershell_full.txt).
