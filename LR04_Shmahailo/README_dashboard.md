# ЛР №4 — етап 4: Faust Table та dashboard

Шмагайло Назар Романович, ТР-62мп, варіант 1В.

Kafka Streams (Java) — основний stateful processor з Session Store / RocksDB і
exactly_once_v2. Згаданий окремо в методичці Faust Table (Python) реалізовано як
допоміжну матеріалізацію стану по панелях між двома завершеними сесіями.
Після верифікації sink джерелом є реальні експортовані записи Cassandra,
отримані з Kafka read_committed. Це окремий replay, не заміна Session Windows.

## 1. Перевірити Faust Table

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
та faust_worker_console.txt. Якщо worker не стартує, надішліть журнал:
```powershell
Get-Content results/faust_worker_console.txt -Tail 80
```
Faust є допоміжною проєкцією, не заявляємо EOS для Faust або тесту відновлення Faust
після втрати пам'яті. Основний шлях Kafka Streams/Cassandra уже перевірений.
Код Faust перевірено синтаксично, але запуск потребує наявного Kafka та Docker.

## 2. Згенерувати dashboard
Потрібні фактичні CSV/JSON попередніх експериментів. Faust файл, якщо є, додається автоматично.
```powershell
docker run --rm -v "$($PWD.Path):/app" solar-python-shmahailo-lr04 python build_dashboard_shmahailo.py
Start-Process .\results\dashboard_shmahailo.html
```

HTML є самодостатнім, працює без інтернету і не потребує сервера. Усі показники, графіки та рядки таблиць формуються Python під час генерації; навіть без JavaScript вони залишаються видимими. JavaScript потрібний тільки для фільтрів.
Містить показники, енергію по сесіях і панелях, типи аномалій, порівняння
семантик доставки, результати 2PC та фільтри панелей/аномалій. Це візуалізація
зафіксованих даних, а не live dashboard. Перевірка кількості рядків HTML та синтаксису JavaScript пройшла на фактично отриманих результатах.
Остаточний HTML генерується лише з фактичних results користувача.

## 3. Архів та підтвердження
```powershell
Compress-Archive -Path results\* -DestinationPath LR04_results.zip -Force
```
Надіслати LR04_results.zip, фактичний консольний вивід Faust і за можливості
скриншот відкритого dashboard.
