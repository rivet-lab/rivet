# Інструкція: вивантаження баз із PostgreSQL `rivet-state`

Мета: отримати від вас файли з усіма базами сервісу `rivet-state` (власна БД Rivet; бази виду `rivet_state_<dsn>`), щоб ми могли вивчити структуру та метаінформацію.

## Що потрібно
- Доступ до сервера, де запущено проєкт (SSH або термінал).
- `docker` та `docker compose`.
- Файл `docker-compose-dev-custom.yml` (далі в командах `-f docker-compose-dev-custom.yml`; якщо ви запускаєте проєкт з кількох compose-файлів, додайте їх усі через `-f`).

Логін і пароль вводити не треба: команди беруть їх із змінних `POSTGRES_USER` / `POSTGRES_PASSWORD` усередині контейнера.

## Крок 1. Перейдіть у папку проєкту
```bash
cd /шлях/до/проєкту      # папка, де лежить docker-compose-dev-custom.yml
```

## Крок 2. Перевірте, що сервіс запущений
```bash
docker compose -f docker-compose-dev-custom.yml ps rivet-state
```
Якщо не запущений:
```bash
docker compose -f docker-compose-dev-custom.yml up -d rivet-state
```
Дані зберігаються у volume `rivet-state-db`, тому після запуску всі бази будуть на місці.

## Крок 3. Створіть папку для результатів
```bash
mkdir -p export
```

## Крок 4. Список усіх баз
```bash
docker compose -f docker-compose-dev-custom.yml exec -T rivet-state \
  sh -c 'psql -U "$POSTGRES_USER" -d "$POSTGRES_DB" -c "\l"' > export/databases_list.txt
```

## Крок 5. Структура всіх баз (без даних)
```bash
docker compose -f docker-compose-dev-custom.yml exec -T rivet-state \
  sh -c 'pg_dumpall -U "$POSTGRES_USER" --schema-only' > export/schema_all.sql
```

## Крок 6. Повний дамп (структура + дані)
Усі бази одним файлом:
```bash
docker compose -f docker-compose-dev-custom.yml exec -T rivet-state \
  sh -c 'pg_dumpall -U "$POSTGRES_USER"' > export/full_dump.sql
```

Або кожна база окремо (стиснений формат):
```bash
for db in $(docker compose -f docker-compose-dev-custom.yml exec -T rivet-state \
  sh -c 'psql -U "$POSTGRES_USER" -d "$POSTGRES_DB" -Atc "SELECT datname FROM pg_database WHERE NOT datistemplate"'); do
  docker compose -f docker-compose-dev-custom.yml exec -T rivet-state \
    sh -c "pg_dump -U \"\$POSTGRES_USER\" -Fc \"$db\"" > "export/$db.dump"
done
```

## Крок 7. Перевірте результат
```bash
ls -lh export
```
Файли не повинні бути порожніми. У `databases_list.txt` має бути декілька баз (`rivet_state`, `rivet_state_...`).

## Крок 8. Запакуйте та надішліть
```bash
tar czf rivet_state_export.tar.gz export
```
Надішліть нам файл `rivet_state_export.tar.gz`.

## Запасний варіант (якщо дампи не виходять)
Фізична копія volume. Потребує короткої зупинки сервісу:
```bash
docker compose -f docker-compose-dev-custom.yml stop rivet-state
docker run --rm -v <проєкт>_rivet-state-db:/data -v "$PWD":/backup alpine \
  tar czf /backup/rivet_state_pgdata.tar.gz -C /data .
docker compose -f docker-compose-dev-custom.yml start rivet-state
```
Точну назву volume дивіться в `docker volume ls` (зазвичай `<назва_папки_проєкту>_rivet-state-db`). Підіть цей варіант лише якщо кроки 4–6 не спрацювали: образ Postgres 16, потрібна та сама мажорна версія.

## Важливо
- **Не надсилайте нам паролі та файл `.env` у відкритому вигляді.**
- Якщо в даних є персональні чи конфіденційні дані, спочатку надішліть лише структуру (кроки 4–5).
- У разі помилок надішліть текст помилки та результат `docker compose -f docker-compose-dev-custom.yml ps`.
