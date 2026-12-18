# Гібридне навантаження — ЛР №1, варіант 1C

10000 синтетичних JSON-записів, 1000 записів/с; у кожній групі з 10
записів три з найбільшим cloud_factor отримують пріоритет real-time.
Інші сім передаються до batch-топіка. Це модель пріоритету для
моніторингу хмарності, а не фізично обґрунтована аварійна класифікація.

Два асинхронні продюсери:
- solar-realtime-shmahailo, 3 партиції, batch.size=64 KiB, linger=0, none;
- solar-batch-shmahailo, 6 партицій, batch.size=64 KiB, linger=50, zstd.

Вибір конфігурацій ґрунтується на результатах попередніх експериментів
(64 KiB/0 мс — мала затримка; zstd/64 KiB/50 мс — економія лога).
Гібридна черга пріоритетів реалізована в застосунку, а не у брокері:
в межах кожного 10-записного вікна dispatch real-time відбувається
першим. Обидві категорії пересилаються незалежними Kafka producers.

Окремі consumer groups із двома consumers у кожній одночасно читають
відповідний топік. Ідентифікатор запуску й record-id у заголовках
забезпечують ізоляцію від попередніх запусків і перевірку унікальності.
E2E вимірюється від постановки у чергу до отримання в consumer
(монотонний годинник одного процесу); ACK — час підтвердження producer.
Max application inflight — максимальна різниця між переданими клієнту
і прочитаними записами. Це прикладний backlog, не Kafka consumer-group
offset lag. Результати кількох consumers демонструють розподіл партицій.
У ресурсній статистиці CPU/RSS вимірюються для клієнтського процесу
(всі producer та consumer threads разом), не для всього брокера.

Запуск у PowerShell:
```powershell
docker run --rm -v "$($PWD.Path):/app" solar-python-shmahailo python -m unittest -v test_hybrid_shmahailo
docker run --rm --name hybrid-shmahailo --network lr01_shmahailo_default -v "$($PWD.Path):/app" solar-python-shmahailo python hybrid_shmahailo.py
```

Результати: results/hybrid_summary.csv, results/hybrid_workers.csv,
results/hybrid_run.json.
