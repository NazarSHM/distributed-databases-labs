# Лабораторна робота №3 — підготовка кластера
Варіант 1, підваріант В. Apache Cassandra 4.1.12.
Студент: Шмагайло Назар Романович, ТР-62мп.

Два логічні датацентри на одному ноутбуці: datacenter1 (2 вузли) і datacenter2 (1 вузол).
Загальний RF=3: 2+1 через NetworkTopologyStrategy. Кластер і дані ЛР №2 залишаються окремими.
Контейнери доступні лише в мережі Compose; клієнт Python запускатиметься в цій самій мережі.
Потрібно орієнтовно 6–8 ГіБ для Docker, рекомендовано закрити важкі програми.
Ліміт контейнера — 2 ГіБ; heap — 768 МіБ.
Два датацентри є логічними, а не фізично віддаленими.

## PowerShell
Перевірити Docker і обсяг його пам’яті:
```powershell
docker ps
[math]::Round([double](docker info --format '{{.MemTotal}}') / 1GB, 2)
```
Зупинити попередні кластери без видалення даних (за потреби):
```powershell
docker compose -f C:\Projects\distributed-databases-labs\LR01_Shmahailo\docker-compose.yml stop
docker compose -f C:\Projects\distributed-databases-labs\LR02_Shmahailo\docker-compose.yml stop
```
У директорії LR03_Shmahailo після розпакування:
```powershell
docker compose config --quiet
docker compose up -d --wait --wait-timeout 300 cassandra1
docker compose up -d --wait --wait-timeout 300 cassandra2
docker compose up -d --wait --wait-timeout 300 cassandra3
docker compose ps
docker compose exec -T cassandra1 nodetool status
```
Вузли повинні послідовно стати healthy; nodetool status має показати три UN.
Якщо команда повернула помилку, зупиніться та збережіть вивід:
```powershell
docker compose logs --tail 80
```
Після підтвердження трьох UN:
```powershell
docker compose cp bootstrap.cql cassandra1:/tmp/bootstrap.cql
docker compose exec -T cassandra1 cqlsh -f /tmp/bootstrap.cql
docker compose exec -T cassandra1 nodetool status solar_lr03_shmahailo
```
Не використовувати down -v: він видалить volumes.
