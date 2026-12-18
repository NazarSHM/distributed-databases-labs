# Експерименти Kafka, ЛР №1, варіант 1C

## Методика
- 9 комбінацій batch.size (16, 64, 256 KiB) і linger.ms (0, 10, 50 мс);
  10000 записів, ціль 1000 записів/с.
- 5 алгоритмів стискання, 5000 однакових записів/експеримент,
  64 KiB, 50 мс, 3 партиції, ціль 1000 записів/с.
- 3 вибрані batch/linger конфігурації, по 3 повтори без обмеження швидкості.
- 3, 6, 12 партицій, по 3 повтори без обмеження швидкості, спільні
  параметри 64 KiB, 10 мс і відсутність стискання.
- Ідемпотентний продюсер, acks=all, ключ device_id, Java-сумісний
  Murmur2-партиціонер, однакові синтетичні дані seed=21.
- Throughput — підтверджені записи / час від першої відправки до flush.
  Latency — час від передачі повідомлення клієнту до broker ACK
  (не end-to-end до consumer). CPU — процес клієнта, а не весь брокер.
  Peak RSS — кумулятивний максимум пам'яті Python-процесу; не окремий
  максимум для кожної конфігурації.
- Storage savings = 100 * (1 - delta_log_size_codec / delta_log_size_none).
  Kafka log включає ключі, службові заголовки і record batches; це економія
  фактичного розміру лога відносно режиму none, а не чистого JSON.
  Доповнення компактного JSON пробілами враховується в інтерпретації.
  Не запускайте інші продюсери для comp-топіків між двома знімками лога.
- Масштабування: медіана трьох вимірювань / медіана для 3 партицій.
  Для одного брокера приріст не гарантується.

У PowerShell із директорії LR01_Shmahailo:
```powershell
New-Item -ItemType Directory -Force results
$compTopics = "solar-comp-none-shmahailo,solar-comp-snappy-shmahailo,solar-comp-lz4-shmahailo,solar-comp-zstd-shmahailo,solar-comp-gzip-shmahailo"
docker compose exec -T kafka kafka-log-dirs --bootstrap-server kafka:29092 --describe --topic-list $compTopics | Set-Content -Path results/logdirs_before.txt -Encoding UTF8
docker run --rm --name benchmark-shmahailo --network lr01_shmahailo_default -v "$($PWD.Path):/app" solar-python-shmahailo python benchmark_shmahailo.py
docker compose exec -T kafka kafka-log-dirs --bootstrap-server kafka:29092 --describe --topic-list $compTopics | Set-Content -Path results/logdirs_after.txt -Encoding UTF8
docker run --rm -v "$($PWD.Path):/app" solar-python-shmahailo python analyze_shmahailo.py
```
CSV-файли в results/ використовуються для побудови таблиць і графіків.
У разі повторного запуску необхідно зробити новий знімок лога перед
експериментами, щоб не врахувати попередні записи.
