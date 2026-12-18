# ЛР №4 — етап 3: Cassandra, 2PC та гарантії доставки

Студент: Шмагайло Назар Романович, ТР-62мп. Варіант 1В.

Потрібен успішний попередній етап: results/stream_expected.json,
Kafka Streams у стані RUNNING, 1000 перевірених фінальних сесій,
27 аномалій, 1 некоректний запис. Не запускайте генератор повторно.
Образ solar-python-shmahailo-lr04 вже містить потрібні залежності,
тому перебудовувати його не потрібно.

## 1. Модульні тести
```powershell
cd C:\Projects\distributed-databases-labs\LR04_Shmahailo
docker run --rm -v "$($PWD.Path):/app" solar-python-shmahailo-lr04 python -m unittest -v test_two_phase_shmahailo
```

## 2. Справжній Kafka -> Cassandra sink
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

## 3. Ідемпотентний replay
```powershell
docker run --rm --name replay-shmahailo-lr04 --network lr04_shmahailo_default -v "$($PWD.Path):/app" solar-python-shmahailo-lr04 python -u sink_shmahailo.py --replay 2>&1 | Tee-Object results/replay_console.txt
```
Очікуються 0 нових транзакцій, 1000 повторно використаних, незмінна кількість та енергія.
Новий consumer group повторно читає реальні Kafka-повідомлення.

## 4. Аварійні експерименти 2PC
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

## 5. Kafka consume-transform-produce benchmark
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

## 6. Перезапуск Streams після завершеної обробки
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

## 7. Передати результати
```powershell
Compress-Archive -Path results\* -DestinationPath LR04_transactions_results.zip -Force
```
Надішліть ZIP та повний вивід, особливо якщо виникла помилка.
Docker volumes не видаляйте.

## Обмеження та методика
2PC реалізовано на рівні прикладного координатора з двома логічними учасниками
(session_summaries, daily_stats) у Cassandra. Це не XA між незалежними СУБД.
PREPARE перевіряє дані та готовність учасників і зберігає їхні голоси.
До рішення COMMIT бізнес-таблиці не змінюються; ABORT до рішення не вимагає видалень.
Після durable COMMIT рішення не скасовується: повторна спроба завершує запис.
LWT (IF NOT EXISTS / IF status=...) зберігають моновекторний стан координатора.
Logged batch записує обидві таблиці одним пакетом, але Cassandra не забезпечує
загальну cross-partition ізоляцію; читачі мають перевіряти COMMITTED.
Щоб не дублювати денну статистику, daily_stats зберігає внесок кожної сесії за
детермінованим session_id, а денна сума обчислюється при читанні, без counters.
Сесії, які перетинають UTC-північ, відхиляються (для їх поділу потрібна телеметрія
по окремих показаннях). Лабораторні сесії розміщені в межах одного дня.
RF=1, тести не відтворюють втрату диска/брокера, багато-вузлові відмови чи production HA.
Не обіцяємо універсальний exactly-once для зовнішньої БД: є Kafka EOS, ручне
підтвердження offsets, ідемпотентна матеріалізація, журнал та redo при відновленні.

Локальний QA: 8/8 тестів 2PC (in-memory adapter) + 6/6 тестів генератора.
Cassandra та Kafka інтеграційні тести запускаються на реальному Docker стенді.
