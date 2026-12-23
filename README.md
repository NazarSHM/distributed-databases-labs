# Distributed Databases & Solar Telemetry

Hands-on coursework exploring streaming data, distributed storage and observability over simulated solar power plant telemetry.

**Stack:** Python · Apache Kafka · Apache Cassandra · Docker Compose · Prometheus · Grafana

## Featured work

- [Telemetry monitoring and alerting](LR05_Shmahailo/): 50 simulated stations, a controlled outage and recovery, and four Prometheus rules verified. [Experiment results](LR05_Shmahailo/results/experiment_summary.json) · [Screenshots](LR05_Shmahailo/screenshots/)
- [Cassandra optimization](LR03_Shmahailo/): benchmarked schemas using 1.08 million unique synthetic readings. Mean daily aggregation latency fell from 45.545 ms to 8.733 ms with daily partitions in the recorded local experiment. [Measurements](LR03_Shmahailo/results/)
- [Kafka Streams](LR04_Shmahailo/): session windows and transactions.

```mermaid
flowchart LR
    A["Solar station simulator"] --> B["Apache Kafka"]
    B --> C["Python consumer"]
    C --> D["Apache Cassandra"]
    A --> E["Prometheus"]
    C --> E
    E --> F["Grafana"]
```

The telemetry is synthetic. The experiments use a local Docker environment; the latency figures are not production benchmarks. Lab 5 uses at-least-once delivery with idempotent Cassandra writes.

## Coursework (Ukrainian)

**Шмагайло Назар Романович · ТР-62мп · КПІ ім. Ігоря Сікорського · 2026–2027**

П’ять лабораторних робіт на синтетичних даних сонячних електростанцій Київської області. У кожній папці є код, інструкції для Windows PowerShell, конфігурація Docker Compose та результати вимірювань.

| № | Код та інструкції | Результати | Звіт |
|---|---|---|---|
| 1 | [Продуктивність Kafka та гібридне навантаження](LR01_Shmahailo/) | [Вимірювання](LR01_Shmahailo/results/) | [PDF](LR01_Shmahailo/report/LR01_Report_Shmahailo.pdf) · [Word](LR01_Shmahailo/report/LR01_Report_Shmahailo.docx) |
| 2 | [Моделювання даних у Cassandra](LR02_Shmahailo/) | [Вимірювання](LR02_Shmahailo/results/) | [PDF](LR02_Shmahailo/report/LR02_Report_Shmahailo.pdf) · [Word](LR02_Shmahailo/report/LR02_Report_Shmahailo.docx) |
| 3 | [Оптимізація Cassandra у двох логічних датацентрах](LR03_Shmahailo/) | [Вимірювання](LR03_Shmahailo/results/) | [PDF](LR03_Shmahailo/report/LR03_Report_Shmahailo.pdf) · [Word](LR03_Shmahailo/report/LR03_Report_Shmahailo.docx) |
| 4 | [Kafka Streams, сесійні вікна та транзакції](LR04_Shmahailo/) | [Вимірювання](LR04_Shmahailo/results/) | [PDF](LR04_Shmahailo/report/LR04_Report_Shmahailo.pdf) · [Word](LR04_Shmahailo/report/LR04_Report_Shmahailo.docx) |
| 5 | [Моніторинг станцій у Prometheus і Grafana](LR05_Shmahailo/) | [Вимірювання](LR05_Shmahailo/results/) | [PDF](LR05_Shmahailo/report/LR05_Report_Shmahailo.pdf) · [Word](LR05_Shmahailo/report/LR05_Report_Shmahailo.docx) |


