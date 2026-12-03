-- Замер затрат rivet vs текущий пайплайн (BigQuery + GCS + AWS) для пилота cls / letyshops_eapi / statistic.
-- НЕ ЗАПУСКАЛОСЬ: у сессии нет доступа к BigQuery. Подставьте значения в блоке «Параметры».
-- Запускать в BigQuery Console или `bq query --use_legacy_sql=false < файл` по одному запросу.
-- Время в state DB rivet и в JOBS — UTC.

-- ============================== Параметры ==============================
-- Регион в `region-XX` не параметризуется, замените вручную во всех запросах (по умолчанию region-us).
DECLARE start_ts     TIMESTAMP DEFAULT TIMESTAMP('2026-10-24 13:11:00+00'); -- пилот на 0.32.2
DECLARE end_ts       TIMESTAMP DEFAULT TIMESTAMP('2026-11-23 00:00:00+00');
DECLARE usd_per_tib  FLOAT64   DEFAULT 6.25;   -- on-demand, проверьте цену для вашего региона
DECLARE rivet_project STRING   DEFAULT 'lety-core-data-raw-d001';
DECLARE rivet_ds_cls  STRING   DEFAULT 'rivet_test_aa_imports';
-- Ниже заполнить по факту: датасеты rivet для eapi и statistic, датасет текущего (прод) пайплайна cls.
DECLARE rivet_ds_eapi STRING   DEFAULT '<датасет letyshops_eapi в BigQuery>';
DECLARE rivet_ds_stat STRING   DEFAULT '<датасет statistic в BigQuery>';
DECLARE prod_ds_cls   STRING   DEFAULT '<прод-датасет cls>';

-- Если биллинг по слотам (Editions / резервации), а не по байтам — вместо total_bytes_billed
-- суммируйте total_slot_ms и считайте по цене слот-часа.

-- ===================== 1. Rivet: стоимость по датасетам и операциям =====================
-- load = бесплатные LOAD/CREATE; merge = платный MERGE и проба диапазона партиций (rivet compact).
-- statement_type != 'SCRIPT': у родительского скрипта total_bytes_billed уже включает детей,
-- без фильтра всё посчитается дважды.
SELECT
  (SELECT ANY_VALUE(dataset_id) FROM UNNEST(referenced_tables))                AS dataset,
  (SELECT value FROM UNNEST(labels) WHERE key = 'rivet_op')                   AS op,
  COUNT(*)                                                                    AS jobs,
  ROUND(SUM(total_bytes_billed) / POW(2, 30), 1)                              AS gib_billed,
  ROUND(SUM(total_bytes_billed) / POW(2, 40) * usd_per_tib, 2)                AS usd_period
FROM `region-us`.INFORMATION_SCHEMA.JOBS
WHERE creation_time >= start_ts AND creation_time < end_ts
  AND statement_type != 'SCRIPT'
  AND EXISTS (SELECT 1 FROM UNNEST(labels) WHERE key = 'managed_by' AND value = 'rivet')
GROUP BY dataset, op
ORDER BY usd_period DESC;

-- ===================== 2. Rivet: по дням (для пересчёта на 8 циклов в будни) =====================
SELECT
  DATE(creation_time)                                                         AS day,
  (SELECT ANY_VALUE(dataset_id) FROM UNNEST(referenced_tables))               AS dataset,
  COUNT(DISTINCT (SELECT value FROM UNNEST(labels) WHERE key = 'rivet_run'))  AS runs,
  ROUND(SUM(total_bytes_billed) / POW(2, 30), 1)                              AS gib_billed,
  ROUND(SUM(total_bytes_billed) / POW(2, 40) * usd_per_tib, 3)                AS usd
FROM `region-us`.INFORMATION_SCHEMA.JOBS
WHERE creation_time >= start_ts AND creation_time < end_ts
  AND statement_type != 'SCRIPT'
  AND EXISTS (SELECT 1 FROM UNNEST(labels) WHERE key = 'managed_by' AND value = 'rivet')
GROUP BY day, dataset
ORDER BY day, dataset;
-- Месяц ×8: возьмите медиану usd за будний день × 22 + медиану за выходной × 8.

-- ===================== 3. Rivet: стоимость одного цикла =====================
SELECT
  (SELECT value FROM UNNEST(labels) WHERE key = 'rivet_run')                  AS run_id,
  MIN(creation_time)                                                          AS first_job,
  COUNT(*)                                                                    AS jobs,
  ROUND(SUM(total_bytes_billed) / POW(2, 30), 2)                              AS gib_billed,
  ROUND(SUM(total_bytes_billed) / POW(2, 40) * usd_per_tib, 4)                AS usd
FROM `region-us`.INFORMATION_SCHEMA.JOBS
WHERE creation_time >= start_ts AND creation_time < end_ts
  AND statement_type != 'SCRIPT'
  AND EXISTS (SELECT 1 FROM UNNEST(labels) WHERE key = 'managed_by' AND value = 'rivet')
  AND EXISTS (SELECT 1 FROM UNNEST(referenced_tables) t WHERE t.dataset_id = rivet_ds_cls)
GROUP BY run_id
ORDER BY first_job;

-- ===================== 4. Rivet: самые дорогие таблицы =====================
SELECT
  (SELECT value FROM UNNEST(labels) WHERE key = 'rivet_table')                AS tbl,
  COUNT(*)                                                                    AS jobs,
  ROUND(SUM(total_bytes_billed) / POW(2, 30), 1)                              AS gib_billed,
  ROUND(SUM(total_bytes_billed) / POW(2, 40) * usd_per_tib, 2)                AS usd_period
FROM `region-us`.INFORMATION_SCHEMA.JOBS
WHERE creation_time >= start_ts AND creation_time < end_ts
  AND statement_type != 'SCRIPT'
  AND EXISTS (SELECT 1 FROM UNNEST(labels) WHERE key = 'managed_by' AND value = 'rivet')
GROUP BY tbl
ORDER BY usd_period DESC
LIMIT 30;

-- ===================== 5. Текущий (прод) пайплайн cls за тот же период =====================
-- Прод-задания не имеют метки rivet. Добавьте фильтр по сервисному аккаунту или метке Airflow, если есть:
--   AND user_email = '<сервисный аккаунт пайплайна>'
SELECT
  (SELECT ANY_VALUE(table_id) FROM UNNEST(referenced_tables) t WHERE t.dataset_id = prod_ds_cls) AS tbl,
  COUNT(*)                                                                    AS jobs,
  ROUND(SUM(total_bytes_billed) / POW(2, 30), 1)                              AS gib_billed,
  ROUND(SUM(total_bytes_billed) / POW(2, 40) * usd_per_tib, 2)                AS usd_period
FROM `region-us`.INFORMATION_SCHEMA.JOBS
WHERE creation_time >= start_ts AND creation_time < end_ts
  AND statement_type != 'SCRIPT'
  AND NOT EXISTS (SELECT 1 FROM UNNEST(labels) WHERE key = 'managed_by' AND value = 'rivet')
  AND EXISTS (SELECT 1 FROM UNNEST(referenced_tables) t WHERE t.dataset_id = prod_ds_cls)
GROUP BY tbl
ORDER BY usd_period DESC;

-- ===================== 6. Сравнение на общих таблицах (как в документе: 70 таблиц) =====================
WITH rivet AS (
  SELECT (SELECT value FROM UNNEST(labels) WHERE key = 'rivet_table') AS tbl,
         SUM(total_bytes_billed) AS bytes
  FROM `region-us`.INFORMATION_SCHEMA.JOBS
  WHERE creation_time >= start_ts AND creation_time < end_ts AND statement_type != 'SCRIPT'
    AND EXISTS (SELECT 1 FROM UNNEST(labels) WHERE key = 'managed_by' AND value = 'rivet')
  GROUP BY tbl),
prod AS (
  SELECT (SELECT ANY_VALUE(table_id) FROM UNNEST(referenced_tables) t WHERE t.dataset_id = prod_ds_cls) AS tbl,
         SUM(total_bytes_billed) AS bytes
  FROM `region-us`.INFORMATION_SCHEMA.JOBS
  WHERE creation_time >= start_ts AND creation_time < end_ts AND statement_type != 'SCRIPT'
    AND NOT EXISTS (SELECT 1 FROM UNNEST(labels) WHERE key = 'managed_by' AND value = 'rivet')
  GROUP BY tbl)
SELECT
  COUNT(*)                                                       AS common_tables,
  ROUND(SUM(rivet.bytes) / POW(2, 40) * usd_per_tib, 2)          AS rivet_usd_period,
  ROUND(SUM(prod.bytes)  / POW(2, 40) * usd_per_tib, 2)          AS prod_usd_period
FROM rivet JOIN prod USING (tbl)
WHERE rivet.tbl IS NOT NULL;
-- Остальные таблицы rivet (не обновляемые продом) добавьте отдельной строкой: rivet minus common.

-- ===================== 7. Хранение BigQuery по датасетам =====================
SELECT
  table_schema                                                                AS dataset,
  COUNT(*)                                                                    AS tables,
  ROUND(SUM(active_logical_bytes) / POW(2, 30), 1)                            AS active_gib,
  ROUND(SUM(long_term_logical_bytes) / POW(2, 30), 1)                         AS long_term_gib,
  ROUND(SUM(active_logical_bytes) / POW(2, 30) * 0.02
      + SUM(long_term_logical_bytes) / POW(2, 30) * 0.01, 2)                  AS usd_month_logical   -- проверьте цены
FROM `region-us`.INFORMATION_SCHEMA.TABLE_STORAGE
WHERE table_schema IN (rivet_ds_cls, rivet_ds_eapi, rivet_ds_stat, prod_ds_cls)
GROUP BY dataset
ORDER BY usd_month_logical DESC;

-- ===================== 8. Счёт GCP по сервисам (нужен экспорт биллинга в BigQuery) =====================
-- Подставьте таблицу экспорта: `project.dataset.gcp_billing_export_v1_XXXXXX`.
-- SELECT
--   service.description AS service,
--   sku.description     AS sku,
--   ROUND(SUM(cost) + SUM(IFNULL((SELECT SUM(c.amount) FROM UNNEST(credits) c), 0)), 2) AS usd
-- FROM `<billing_export_table>`
-- WHERE usage_start_time >= start_ts AND usage_start_time < end_ts
--   AND project.id = rivet_project
-- GROUP BY service, sku
-- ORDER BY usd DESC;

-- ===================== 9. Вне BigQuery: GCS и AWS =====================
-- GCS: размер и число объектов по префиксам rivet (по базам)
--   gsutil du -s -h gs://rivet-test-aa-imports/
--   gsutil du -s -h gs://rivet-test-aa-imports/letyshops_eapi/
--   gsutil du -s -h gs://rivet-test-aa-imports/statistic/
-- AWS: передача данных за октябрь и ноябрь (подставьте теги или аккаунт реплики)
--   aws ce get-cost-and-usage --time-period Start=2026-10-01,End=2026-12-01 --granularity MONTHLY \
--     --metrics UnblendedCost UsageQuantity \
--     --filter '{"Dimensions":{"Key":"USAGE_TYPE_GROUP","Values":["EC2: Data Transfer - Internet (Out)","EC2: Data Transfer - Inter AZ"]}}' \
--     --group-by Type=DIMENSION,Key=USAGE_TYPE

-- ===================== 10. State DB rivet (Postgres): объём записи по дням =====================
-- Запускать в psql на rivet-state, по каждой базе: rivet_state_aa_imports, rivet_state_letyshops_eapi, rivet_state_statistic.
-- SELECT date_trunc('day', run_at::timestamptz) AS day,
--        count(*)                               AS cycles,
--        round(sum(bytes_written) / 1e6)        AS mb_written,
--        sum(total_rows)                        AS rows
-- FROM export_metrics
-- WHERE export_name = 'cdc' AND status = 'success' AND run_at >= '2026-10-24'
-- GROUP BY 1 ORDER BY 1;

-- ===================== 11. Кто платит за Analysis в dev, кроме rivet-меток =====================
-- В выгрузке биллинга за 30 дней dev Analysis = 281 $, из них с меткой rivet только 69 $.
-- Запускать в dev-проекте (JOBS по умолчанию работает на уровне проекта).
SELECT
  user_email,
  (SELECT value FROM UNNEST(labels) WHERE key = 'managed_by')                  AS managed_by,
  (SELECT ANY_VALUE(dataset_id) FROM UNNEST(referenced_tables))                AS dataset,
  COUNT(*)                                                                     AS jobs,
  ROUND(SUM(total_bytes_billed) / POW(2, 40), 2)                               AS tib_billed,
  ROUND(SUM(total_bytes_billed) / POW(2, 40) * usd_per_tib, 2)                 AS usd
FROM `region-us`.INFORMATION_SCHEMA.JOBS
WHERE creation_time >= TIMESTAMP_SUB(CURRENT_TIMESTAMP(), INTERVAL 30 DAY)
  AND statement_type != 'SCRIPT'
GROUP BY user_email, managed_by, dataset
ORDER BY usd DESC
LIMIT 30;
