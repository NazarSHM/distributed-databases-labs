# Проєктування систем з розподіленими базами даних

**Шмагайло Назар Романович · ТР-62мп · КПІ ім. Ігоря Сікорського · 2026–2027**

П’ять лабораторних робіт на синтетичних даних сонячних електростанцій Київської області. У кожній папці є код, інструкції для Windows PowerShell, конфігурація Docker Compose та результати вимірювань.

| № | Код та інструкції | Результати | Звіт |
|---|---|---|---|
| 1 | [Продуктивність Kafka та гібридне навантаження](LR01_Shmahailo/) | [Вимірювання](LR01_Shmahailo/results/) | [PDF](LR01_Shmahailo/report/LR01_Report_Shmahailo.pdf) · [Word](LR01_Shmahailo/report/LR01_Report_Shmahailo.docx) |
| 2 | [Моделювання даних у Cassandra](LR02_Shmahailo/) | [Вимірювання](LR02_Shmahailo/results/) | [PDF](LR02_Shmahailo/report/LR02_Report_Shmahailo.pdf) · [Word](LR02_Shmahailo/report/LR02_Report_Shmahailo.docx) |
| 3 | [Оптимізація Cassandra у двох логічних датацентрах](LR03_Shmahailo/) | [Вимірювання](LR03_Shmahailo/results/) | [PDF](LR03_Shmahailo/report/LR03_Report_Shmahailo.pdf) · [Word](LR03_Shmahailo/report/LR03_Report_Shmahailo.docx) |
| 4 | [Kafka Streams, сесійні вікна та транзакції](LR04_Shmahailo/) | [Вимірювання](LR04_Shmahailo/results/) | [PDF](LR04_Shmahailo/report/LR04_Report_Shmahailo.pdf) · [Word](LR04_Shmahailo/report/LR04_Report_Shmahailo.docx) |
| 5 | [Моніторинг станцій у Prometheus і Grafana](LR05_Shmahailo/) | [Вимірювання](LR05_Shmahailo/results/) | [PDF](LR05_Shmahailo/report/LR05_Report_Shmahailo.pdf) · [Word](LR05_Shmahailo/report/LR05_Report_Shmahailo.docx) |

## Відтворення експериментів

1. Відкрийте каталог потрібної роботи та перегляньте її README. Для [ЛР № 3](LR03_Shmahailo/RUNBOOK.md) і [ЛР № 4](LR04_Shmahailo/RUNBOOK.md) передбачено послідовний запуск у кілька етапів.
2. Збережіть копію каталогу `results/` поза робочою папкою. Для нового експерименту використовуйте порожній каталог результатів і окремі тестові дані.
3. Перевірте конфігурацію командою `docker compose config --quiet`. Після роботи зупиніть сервіси командою `docker compose stop`. Контейнери, запущені через `docker run`, зупиняються окремо.

Вимірювання отримано на локальному стенді. Швидкодія залежить від доступної пам’яті, процесора та навантаження. У ЛР № 3 обидва логічні датацентри розміщені на одному комп’ютері.
