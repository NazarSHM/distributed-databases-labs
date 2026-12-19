# Лабораторна робота №1. Apache Kafka

**Шмагайло Назар Романович, ТР-62мп.**  
Дисципліна: «Проєктування систем з розподіленими базами даних».  
[Звіт PDF](report/LR01_Report_Shmahailo.pdf) · [Звіт Word](report/LR01_Report_Shmahailo.docx) · [Вимірювання](results/benchmark_results.csv) · [Гібридний тест](results/hybrid_summary.csv)

Варіант 1C: сонячні електростанції Київської області, гібридне навантаження.

## Результати

- 50 модельних пристроїв; 1000 телеметричних повідомлень у перевірці Python — отримано всі.
- 32 основні експерименти: batch.size/linger.ms, стискання, пропускна здатність і масштабування за партиціями.
- За навантаження 1000 записів/с найменша середня ACK-затримка — 1,019 мс.
- Zstd: економія 78,10% розміру лога відносно режиму none.
- Гібридний тест: 3000/3000 real-time, 7000/7000 batch; без втрат і дублікатів.
- 1000/1000 вікон пріоритетної обробки перевірено.

[Результати вимірювань](results/) і [журнали запуску та скриншот створення топіків](evidence/) за 18.12.2026.

## Запуск (Windows PowerShell, Docker Desktop)

Перейдіть у директорію `LR01_Shmahailo`. Контейнерний Python дозволяє
працювати без зміни політик Windows Application Control.

```powershell
docker compose up -d --wait
docker compose ps
docker build -f Dockerfile.python -t solar-python-shmahailo .
```

Створіть топіки:

```powershell
$topics = [ordered]@{
    "solar-main-shmahailo"        = 6
    "solar-batch-test-shmahailo"  = 3
    "solar-comp-none-shmahailo"   = 3
    "solar-comp-snappy-shmahailo" = 3
    "solar-comp-lz4-shmahailo"    = 3
    "solar-comp-zstd-shmahailo"   = 3
    "solar-comp-gzip-shmahailo"   = 3
    "solar-part-3-shmahailo"      = 3
    "solar-part-6-shmahailo"      = 6
    "solar-part-12-shmahailo"     = 12
    "solar-realtime-shmahailo"    = 3
    "solar-batch-shmahailo"       = 6
}
foreach ($t in $topics.GetEnumerator()) {
    docker compose exec -T kafka kafka-topics --bootstrap-server kafka:29092 --create --if-not-exists --topic $t.Key --partitions $t.Value --replication-factor 1
    if ($LASTEXITCODE -ne 0) { throw "Topic creation failed: $($t.Key)" }
}
docker compose exec -T kafka kafka-topics --bootstrap-server kafka:29092 --list
```

Консольний приклад:

```powershell
@'
SOLAR_KV_001|{"device_id":"SOLAR_KV_001","power_output":12.5,"irradiance":850.5,"cloud_factor":0.15}
SOLAR_KV_002|{"device_id":"SOLAR_KV_002","power_output":8.7,"irradiance":620.3,"cloud_factor":0.42}
SOLAR_KV_003|{"device_id":"SOLAR_KV_003","power_output":19.2,"irradiance":1050.8,"cloud_factor":0.05}
'@ | docker compose exec -T kafka kafka-console-producer --bootstrap-server kafka:29092 --topic solar-main-shmahailo --property "parse.key=true" --property "key.separator=|" --producer-property "client.id=producer-shmahailo"

docker compose exec -T kafka kafka-console-consumer --bootstrap-server kafka:29092 --topic solar-main-shmahailo --from-beginning --group solar-console-group-shmahailo --consumer-property "client.id=consumer-shmahailo" --property "print.key=true" --max-messages 3 --timeout-ms 20000
```

Цей приклад призначений для чистого топіка або нової групи споживачів.

Модульні тести, генерація та передача:

```powershell
docker run --rm -v "$($PWD.Path):/app" solar-python-shmahailo python -m unittest -v
docker run --rm -v "$($PWD.Path):/app" solar-python-shmahailo python solar_data.py
docker run --rm --name producer-shmahailo --network lr01_shmahailo_default -v "$($PWD.Path):/app" solar-python-shmahailo python producer_shmahailo.py --bootstrap kafka:29092
docker run --rm --name consumer-shmahailo --network lr01_shmahailo_default -v "$($PWD.Path):/app" solar-python-shmahailo python consumer_shmahailo.py --bootstrap kafka:29092
```

### Бенчмарки

Перед повторенням експериментів зробіть копію попереднього каталогу
`results/` поза проєктом, оскільки наступний запуск замінює файли вимірювань.

```powershell
New-Item -ItemType Directory -Force results
$compTopics = "solar-comp-none-shmahailo,solar-comp-snappy-shmahailo,solar-comp-lz4-shmahailo,solar-comp-zstd-shmahailo,solar-comp-gzip-shmahailo"
docker compose exec -T kafka kafka-log-dirs --bootstrap-server kafka:29092 --describe --topic-list $compTopics | Set-Content -Path results/logdirs_before.txt -Encoding UTF8
docker run --rm --name benchmark-shmahailo --network lr01_shmahailo_default -v "$($PWD.Path):/app" solar-python-shmahailo python benchmark_shmahailo.py
docker compose exec -T kafka kafka-log-dirs --bootstrap-server kafka:29092 --describe --topic-list $compTopics | Set-Content -Path results/logdirs_after.txt -Encoding UTF8
docker run --rm -v "$($PWD.Path):/app" solar-python-shmahailo python analyze_shmahailo.py
```

Важливо: знімок `logdirs_after.txt` робиться **після** успішного виконання всіх 32 тестів.

### Гібридний тест

```powershell
docker run --rm --name hybrid-shmahailo --network lr01_shmahailo_default -v "$($PWD.Path):/app" solar-python-shmahailo python hybrid_shmahailo.py
```

## Структура

- `solar_data.py` — генератор повних та компактних JSON (256 байт).
- `producer_shmahailo.py`, `consumer_shmahailo.py` — базова передача.
- `benchmark_shmahailo.py`, `analyze_shmahailo.py` — експерименти й аналіз.
- `hybrid_shmahailo.py` — черга пріоритету, два потоки та чотири споживачі.
- `test_*.py` — модульні тести.
- [Методика експериментів](METHODS.md) — формат повідомлень і розрахунок показників.
- `results/` — журнали вимірювань, CSV та JSON.

Висновки стосуються синтетичної телеметрії й одного локального брокера.
Метрики CPU/RSS вимірюються для клієнтського процесу. Пріоритет реалізовано
на рівні Python-застосунку. Максимум прикладних записів in flight не є
виміром Kafka offset lag. Детальні обмеження наведені у звіті.
