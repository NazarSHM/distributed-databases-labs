# ЛР №3 — оптимізація та операційний підваріант В

Шмагайло Назар Романович, ТР-62мп. Виконувати після повного baseline SUCCESS.
Не запускати заново benchmark_shmahailo.py, не видаляти volumes, не виконувати down -v.
Усі додаткові файли пишуться в results/; попередні CSV зберігаються.

## Етап 4. Дискові метрики та резервна копія до оптимізації

PowerShell у C:\Projects\distributed-databases-labs\LR03_Shmahailo:

```powershell
docker run --rm -v "$($PWD.Path):/app" cassandra-python-shmahailo-lr03 python -m unittest -v test_optimization
.\collect_stats.ps1 -Phase baseline
.\snapshot_baseline.ps1
```

Команди .ps1 не змінюють політику виконання. Якщо Windows не дозволяє
запустити файл, надішли точну помилку; не вимикай захист. Snapshot
(усі таблиці основного keyspace на кожному з трьох вузлів) залишиться
у Docker volumes. Це локальний фізичний snapshot, не окремий off-site backup.
Портативний логічний backup і фактичний restore тестової партиції нижче.

## Етап 5. Materialized Views і індекс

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
system."IndexInfo" всіх вузлів. Якщо є помилка/зависання, не видаляти об'єкти
або volumes; надіслати вивід. SQL знаходиться в optimization.cql.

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

## Етап 6. Операційний підваріант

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
Після цього записати nodetool status. Цей тест можна відкласти.

## Етап 7. Пороги та збереження доказів

```powershell
docker run --rm -v "$($PWD.Path):/app" cassandra-python-shmahailo-lr03 python -u check_quality.py | Tee-Object -FilePath results/quality_console.txt
Compress-Archive -Path results\* -DestinationPath LR03_results.zip -Force
```

check_quality.py створює disk_summary.csv і quality_alerts.csv тільки з
наявних показників: p95 <20 ms, максимальна компактована партиція <100 MB,
економія стиснення >40%. ALERT не є помилкою програми: це чесне повідомлення,
що ціль не досягнуто. Дискові метрики estimated, фактичний стан на момент
збору. Це offline перевірка порогів, а не production система постійного
моніторингу. Надіслати LR03_results.zip; не надсилати фізичні SSTable-файли.
