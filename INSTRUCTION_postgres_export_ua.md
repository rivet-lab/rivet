# Інструкція: вивантаження метаданих з PostgreSQL (docker compose)

Мета: отримати від вас файли з усіма базами PostgreSQL, щоб ми могли вивчити структуру та метаінформацію.

## Що потрібно
- Доступ до сервера, де запущено проєкт (SSH або термінал).
- Встановлені `docker` та `docker compose`.
- Назва сервісу з Postgres у `docker-compose.yml` (далі — `postgres`; якщо у вас інакше, наприклад `db`, — підставте свою) та користувач БД (далі — `postgres`).

## Крок 1. Перейдіть у папку проєкту
```bash
cd /шлях/до/проєкту      # папка, де лежить docker-compose.yml
```

## Крок 2. Перевірте, що контейнер запущений
```bash
docker compose ps
```
Якщо Postgres не запущений:
```bash
docker compose up -d postgres
```

## Крок 3. Створіть папку для результатів
```bash
mkdir -p export && cd export
```
(Далі команди виконуються з папки `export`, а compose-файл вказуємо через `-f ../docker-compose.yml`. Якщо компоуз-файл має іншу назву — підставте її.)

## Крок 4. Список усіх баз
```bash
docker compose -f ../docker-compose.yml exec -T postgres psql -U postgres -c '\l' > databases_list.txt
```

## Крок 5. Структура всіх баз (без даних)
```bash
docker compose -f ../docker-compose.yml exec -T postgres pg_dumpall -U postgres --schema-only > schema_all.sql
```

## Крок 6. Повний дамп (структура + дані)
Робіть цей крок, лише якщо ми окремо попросили дані, а не тільки структуру.
```bash
docker compose -f ../docker-compose.yml exec -T postgres pg_dumpall -U postgres > full_dump.sql
```

Окремо по кожній базі (у стисненому форматі):
```bash
for db in $(docker compose -f ../docker-compose.yml exec -T postgres psql -U postgres -Atc "SELECT datname FROM pg_database WHERE NOT datistemplate"); do
  docker compose -f ../docker-compose.yml exec -T postgres pg_dump -U postgres -Fc "$db" > "$db.dump"
done
```

## Крок 7. Перевірте результат
```bash
ls -lh
```
Файли не повинні бути порожніми (розмір більше 0).

## Крок 8. Запакуйте та надішліть
```bash
cd .. && tar czf postgres_export.tar.gz export
```
Надішліть нам файл `postgres_export.tar.gz`.

## Важливо
- Якщо в проєкті не `postgres`, а інший користувач — замініть `-U postgres` на свого (дивіться `POSTGRES_USER` у `docker-compose.yml` або `.env`).
- Якщо вимагає пароль, він є в `POSTGRES_PASSWORD` у `docker-compose.yml` або `.env`.
- **Не надсилайте нам паролі та файл `.env` у відкритому вигляді.**
- Якщо у даних є персональні або конфіденційні дані, надішліть спочатку лише структуру (кроки 4–5).
- У разі помилок надішліть нам текст помилки та результат команд `docker compose ps` і `docker compose config`.
