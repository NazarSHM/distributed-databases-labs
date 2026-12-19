# Лабораторна робота №4 — потокова обробка і транзакційна семантика

**Шмагайло Назар Романович, ТР-62мп.** Варіант 1В: сонячні електростанції Київської області, Session Windows (gap 5 хв) + 2PC.

## Звіт та результати

- [Звіт PDF](report/LR04_Report_Shmahailo.pdf) · [Звіт Word](report/LR04_Report_Shmahailo.docx)
- [Самодостатній dashboard (HTML)](results/dashboard_shmahailo.html) — завантажити та відкрити у браузері.
- [Три фактичні скриншоти](screenshots/)
- [Файли експериментів](results/) — CSV, JSON, журнали та верифікація.

[Перевірка сесій](results/stream_verification.json) · [Гарантії доставки](results/delivery_benchmark.csv) · [Перевірка Faust](results/faust_state_verification.json)


| Показник | Фактичний результат |
|---|---:|
| Панелі / валідні показання | 500 / 6 000 |
| Завершені сесії / аномалії | 1 000 / 27 |
| Енергія | 16 771,758 Вт·год |
| COMMITTED / записи фаз | 1 000 / 4 000 |
| Відновлення 2PC | 4/4 PASS |
| Replay: нові / повторно використані транзакції | 0 / 1 000 |
| Delivery benchmark | 6/6 PASS |
| Faust: отримано / унікальні сесії / повтори | 1 010 / 1 000 / 10 |
| Faust: звірка денних підсумків Cassandra | 500/500 PASS |

## Відтворення

1. [Базове середовище, топіки й Cassandra](RUNBOOK.md#setup).
2. [Kafka Streams, генерація та перевірка](RUNBOOK.md#streams).
3. [2PC, Cassandra sink, replay та delivery benchmark](RUNBOOK.md#transactions).
4. [Faust Table та dashboard](RUNBOOK.md#dashboard).

Для нового запуску підготуйте окремі топіки, томи й порожній каталог `results/`. Наявність `stream_expected.json` захищає від повторного надсилання даних. Перезапуск Streams із відкритим вікном не перевіряли.

Обробка Kafka → Kafka використовує `exactly_once_v2`. Для запису в Cassandra застосовано журнал 2PC, ідемпотентні ключі та підтвердження позиції після запису. Два логічні учасники працюють на одному вузлі Cassandra. Експерименти охоплюють збої процесів. Втрату диска й відмову вузлів не перевіряли.
