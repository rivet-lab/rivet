DROP VIEW IF EXISTS orders_sparse_for_export CASCADE;
DROP TABLE IF EXISTS content_items, page_views, events, orders, users,
                     orders_sparse, orders_coalesce CASCADE;

CREATE TABLE users (
    id SERIAL PRIMARY KEY,
    name VARCHAR(100) NOT NULL,
    email VARCHAR(200) NOT NULL,
    age INT,
    balance NUMERIC(12,2),
    is_active BOOLEAN DEFAULT true,
    bio TEXT,
    created_at TIMESTAMP NOT NULL DEFAULT now(),
    updated_at TIMESTAMP NOT NULL DEFAULT now()
);

CREATE TABLE orders (
    id SERIAL PRIMARY KEY,
    user_id INT NOT NULL REFERENCES users(id),
    product VARCHAR(200) NOT NULL,
    quantity INT NOT NULL,
    price NUMERIC(10,2) NOT NULL,
    status VARCHAR(20) NOT NULL DEFAULT 'pending',
    notes TEXT,
    ordered_at TIMESTAMP NOT NULL DEFAULT now(),
    updated_at TIMESTAMP NOT NULL DEFAULT now()
);

CREATE TABLE events (
    id BIGSERIAL PRIMARY KEY,
    user_id INT NOT NULL REFERENCES users(id),
    event_type VARCHAR(50) NOT NULL,
    payload JSONB,
    ip_address VARCHAR(45),
    created_at TIMESTAMP NOT NULL DEFAULT now()
);

CREATE INDEX idx_orders_updated_at ON orders(updated_at);
CREATE INDEX idx_events_created_at ON events(created_at);
CREATE INDEX idx_events_user_id ON events(user_id);

CREATE TABLE page_views (
    id BIGSERIAL PRIMARY KEY,
    session_id VARCHAR(36) NOT NULL,
    user_id INT,
    url TEXT NOT NULL,
    referrer TEXT,
    user_agent TEXT,
    ip_address VARCHAR(45),
    country_code CHAR(2),
    region VARCHAR(100),
    city VARCHAR(100),
    device_type VARCHAR(20),
    browser VARCHAR(50),
    os VARCHAR(50),
    screen_width INT,
    screen_height INT,
    viewport_width INT,
    viewport_height INT,
    page_load_ms INT,
    dom_ready_ms INT,
    time_on_page_ms INT,
    scroll_depth_pct SMALLINT,
    click_count SMALLINT,
    is_bounce BOOLEAN NOT NULL DEFAULT false,
    utm_source VARCHAR(100),
    utm_medium VARCHAR(100),
    utm_campaign VARCHAR(200),
    utm_term VARCHAR(200),
    utm_content VARCHAR(200),
    custom_props JSONB,
    created_at TIMESTAMP NOT NULL DEFAULT now()
);

CREATE TABLE content_items (
    id BIGSERIAL PRIMARY KEY,
    title TEXT NOT NULL,
    body TEXT NOT NULL,
    raw_html TEXT NOT NULL,
    metadata JSONB,
    tags TEXT,
    author_name VARCHAR(100) NOT NULL,
    author_email VARCHAR(200) NOT NULL,
    source_url TEXT,
    category VARCHAR(50),
    status VARCHAR(20) NOT NULL DEFAULT 'draft',
    priority INT NOT NULL DEFAULT 0,
    view_count INT NOT NULL DEFAULT 0,
    comment_count INT NOT NULL DEFAULT 0,
    word_count INT NOT NULL DEFAULT 0,
    language CHAR(2) NOT NULL DEFAULT 'en',
    published_at TIMESTAMP,
    updated_at TIMESTAMP NOT NULL DEFAULT now(),
    created_at TIMESTAMP NOT NULL DEFAULT now(),
    extra_data JSONB
);

CREATE TABLE orders_sparse (
    id BIGINT PRIMARY KEY,
    payload TEXT NOT NULL
);

CREATE OR REPLACE VIEW orders_sparse_for_export AS
SELECT
    id,
    payload,
    ROW_NUMBER() OVER (ORDER BY id) AS chunk_rownum
FROM orders_sparse;

CREATE TABLE orders_coalesce (
    id BIGSERIAL PRIMARY KEY,
    product VARCHAR(200) NOT NULL,
    quantity INT NOT NULL,
    price NUMERIC(10,2) NOT NULL,
    updated_at TIMESTAMP,
    created_at TIMESTAMP NOT NULL DEFAULT now()
);

CREATE INDEX idx_orders_coalesce_updated_at ON orders_coalesce(updated_at);
CREATE INDEX idx_orders_coalesce_created_at ON orders_coalesce(created_at);

INSERT INTO users (name, email, age, balance, is_active, bio, created_at, updated_at)
SELECT 'User '||i, 'user'||i||'@example.com', 18+(i%48), round(((i*7919)%20000000)::numeric/100,2),
       (i%10<>0), CASE WHEN i%10>=3 THEN 'seed bio '||i ELSE NULL END,
       timestamp '2023-01-01'+((i%730)*interval '1 hour'),
       timestamp '2023-01-01'+((i%910)*interval '1 hour')
FROM generate_series(1, 150000) AS i;

INSERT INTO orders (user_id, product, quantity, price, status, notes, ordered_at, updated_at)
SELECT 1+((i-1)/10),
       (ARRAY['MacBook Pro 16"','Dell XPS 15','ThinkPad X1 Carbon','Surface Laptop','Ergonomic Chair',
              'Standing Desk','Monitor Arm','USB-C Hub','Mechanical Keyboard','Magic Mouse'])[(i%10)+1],
       1+(i%10), round((5+(i%4995))::numeric,2),
       (ARRAY['pending','shipped','delivered','cancelled'])[(i%4)+1],
       CASE WHEN i%3=0 THEN 'note '||i ELSE NULL END,
       timestamp '2023-01-01'+((i%730)*interval '1 minute'),
       timestamp '2023-01-01'+((i%760)*interval '1 minute')
FROM generate_series(1, 150000) AS i;

INSERT INTO events (user_id, event_type, payload, ip_address, created_at)
SELECT 1+((i-1)/25),
       (ARRAY['login','logout','page_view','purchase','signup','settings_change',
              'password_reset','search','export','api_call'])[(i%10)+1],
       jsonb_build_object('seed',true,'i',i),
       '10.'||(i%255)::text||'.'||((i*7)%255)::text||'.1',
       timestamp '2023-01-01'+((i%730)*interval '1 minute')
FROM generate_series(1, 150000) AS i;

INSERT INTO page_views (
    session_id, user_id, url, referrer, user_agent, ip_address,
    country_code, region, city, device_type, browser, os,
    screen_width, screen_height, viewport_width, viewport_height,
    page_load_ms, dom_ready_ms, time_on_page_ms, scroll_depth_pct, click_count,
    is_bounce, utm_source, utm_medium, utm_campaign, utm_term, utm_content,
    custom_props, created_at)
SELECT lpad(to_hex(i),32,'0'),
       CASE WHEN i%10>=3 THEN 1+(i%2000) ELSE NULL END,
       '/page/'||(i%26),
       CASE WHEN i%10>=4 THEN 'https://google.com' ELSE NULL END,
       'Mozilla/5.0 seed',
       '192.168.'||(i%255)::text||'.'||((i*3)%254+1)::text,
       (ARRAY['US','GB','DE','FR','CA'])[(i%5)+1],
       'Region '||(i%10), 'City '||(i%20),
       (ARRAY['desktop','mobile','tablet'])[(i%3)+1],
       (ARRAY['chrome','firefox','safari'])[(i%3)+1],
       (ARRAY['macOS','Windows','Linux'])[(i%3)+1],
       1280+(i%2560), 720+(i%1440), 800+(i%1200), 600+(i%900),
       100+(i%5000), 50+(i%2500), 500+(i%60000), (i%101)::smallint, (i%51)::smallint,
       (i%3=0),
       CASE WHEN i%4=0 THEN 'google' ELSE NULL END,
       CASE WHEN i%4=0 THEN 'cpc' ELSE NULL END,
       CASE WHEN i%8=0 THEN 'spring_sale' ELSE NULL END,
       NULL, NULL,
       CASE WHEN i%5=0 THEN jsonb_build_object('seed',true) ELSE NULL END,
       timestamp '2023-01-01'+((i%730)*interval '1 minute')
FROM generate_series(1, 150000) AS i;

INSERT INTO content_items (
    title, body, raw_html, metadata, tags, author_name, author_email,
    source_url, category, status, priority, view_count, comment_count,
    word_count, language, published_at, updated_at, created_at, extra_data)
SELECT 'Seed title '||i, repeat('lorem ipsum ',20), '<p>'||repeat('lorem ipsum ',20)||'</p>',
       jsonb_build_object('seed',true,'i',i), 'rust,postgres,data',
       'Author '||(i%1000), 'author'||(i%1000)||'@example.com',
       'https://blog.example.com/posts/'||i,
       (ARRAY['engineering','product','tutorial'])[(i%3)+1],
       (ARRAY['draft','review','published'])[(i%3)+1],
       (i%5), (i%100000), (i%500), 200, 'en',
       CASE WHEN i%3<>0 THEN timestamp '2024-01-01'+((i%365)*interval '1 day') ELSE NULL END,
       timestamp '2024-01-01'+((i%400)*interval '1 day'),
       timestamp '2023-01-01'+((i%730)*interval '1 day'),
       jsonb_build_object('revisions',1)
FROM generate_series(1, 150000) AS i;

INSERT INTO orders_sparse (id, payload)
SELECT 1 + i*2000000, 's'||i FROM generate_series(0, 2) AS i;

INSERT INTO orders_coalesce (product, quantity, price, updated_at, created_at)
SELECT (ARRAY['MacBook Pro 16"','Dell XPS 15','ThinkPad X1 Carbon','Surface Laptop','Ergonomic Chair'])[(i%5)+1],
       1+(i%10), round((5+(i%4995))::numeric,2),
       CASE WHEN i%20<7 THEN NULL ELSE timestamp '2025-01-01'+((i%365)*interval '1 day') END,
       timestamp '2024-01-01'+((i%365)*interval '1 day')
FROM generate_series(1, 150000) AS i;

ANALYZE users; ANALYZE orders; ANALYZE events; ANALYZE page_views;
ANALYZE content_items; ANALYZE orders_sparse; ANALYZE orders_coalesce;

DROP SCHEMA IF EXISTS ext CASCADE;
CREATE SCHEMA ext;

CREATE TABLE ext.bigint_pk_dual_ts (
    id BIGINT PRIMARY KEY,
    payload TEXT NOT NULL,
    created_at TIMESTAMP NOT NULL DEFAULT now(),
    updated_at TIMESTAMP
);
INSERT INTO ext.bigint_pk_dual_ts (id, payload, created_at, updated_at)
SELECT g, 'row' || g, timestamp '2026-01-01', timestamp '2026-01-01' - g * interval '1 minute'
FROM generate_series(1, 150000) g;

CREATE TABLE ext.int_pk_dual_ts (
    id INT PRIMARY KEY,
    payload TEXT NOT NULL,
    created_at TIMESTAMP NOT NULL DEFAULT now(),
    updated_at TIMESTAMP
);
INSERT INTO ext.int_pk_dual_ts (id, payload, created_at, updated_at)
SELECT g, 'row' || g, timestamp '2026-01-01', timestamp '2026-01-01' - g * interval '1 minute'
FROM generate_series(1, 150000) g;

CREATE TABLE ext.sparse_key (
    id BIGINT PRIMARY KEY,
    payload INT NOT NULL
);
INSERT INTO ext.sparse_key (id, payload)
SELECT 1 + g::bigint * 1000000, g FROM generate_series(0, 149999) g;

CREATE TABLE ext.decimal_key (
    dkey DECIMAL(15,0) PRIMARY KEY,
    payload TEXT NOT NULL
);
INSERT INTO ext.decimal_key (dkey, payload)
SELECT g, 'row' || g FROM generate_series(1, 150000) g;

CREATE TABLE ext.no_pk_no_ts (
    label TEXT NOT NULL,
    amount INT NOT NULL
);
INSERT INTO ext.no_pk_no_ts (label, amount)
SELECT 'label' || g, g % 100 FROM generate_series(1, 150000) g;

CREATE TABLE ext.ref_id_history (
    ref_id BIGINT NOT NULL,
    version INT NOT NULL,
    field TEXT,
    field_cur TEXT,
    sign SMALLINT NOT NULL DEFAULT 1,
    status TEXT,
    cart DECIMAL(11,4),
    earning DECIMAL(11,4),
    subtotal DECIMAL(11,4),
    total DECIMAL(11,4),
    amount_cur TEXT,
    user_cur CHAR(3),
    purchase_type TEXT,
    created_at TIMESTAMP NOT NULL DEFAULT now(),
    updated_at TIMESTAMP
);
CREATE INDEX ix_ref_id_history_ref_id ON ext.ref_id_history (ref_id);
INSERT INTO ext.ref_id_history (ref_id, version, field, field_cur, sign, status, cart, earning, subtotal, total, amount_cur, user_cur, purchase_type, created_at, updated_at)
SELECT (g % 400) + 1, (g / 400) + 1, 'f' || g, 'EUR', CASE WHEN g % 2 = 0 THEN 1 ELSE -1 END,
       (ARRAY['pending','done','void'])[1 + g % 3],
       (g % 900000 + 1) / 100.0, (g % 500000 + 1) / 100.0, (g % 300000 + 1) / 100.0, (g % 1200000 + 1) / 100.0,
       'USD', (ARRAY['EUR','USD','PLN'])[1 + g % 3], (ARRAY['a','b'])[1 + g % 2],
       timestamp '2026-01-01' - g * interval '1 minute', timestamp '2026-01-01' - g * interval '1 second'
FROM generate_series(1, 150000) g;

CREATE TABLE ext.order_keyed (
    order_id BIGINT NOT NULL,
    md5 CHAR(32) NOT NULL,
    currency CHAR(3) NOT NULL,
    status TEXT NOT NULL,
    subid TEXT,
    advcampaign_id INT
);
CREATE UNIQUE INDEX ux_order_keyed_order_id ON ext.order_keyed (order_id);
INSERT INTO ext.order_keyed (order_id, md5, currency, status, subid, advcampaign_id)
SELECT g, md5(g::text), (ARRAY['EUR','USD','PLN'])[1 + g % 3],
       (ARRAY['approved','declined'])[1 + g % 2], 'sub' || (g % 50), (g % 900) + 100
FROM generate_series(1, 150000) g;

CREATE TABLE ext.heap_no_key (
    payload TEXT NOT NULL,
    n INT NOT NULL
);
INSERT INTO ext.heap_no_key (payload, n)
SELECT repeat('x', 20 + g % 50), g FROM generate_series(1, 150000) g;

CREATE TABLE ext.unindexed_id (
    id BIGINT NOT NULL,
    label TEXT NOT NULL,
    amount INT NOT NULL
);
INSERT INTO ext.unindexed_id (id, label, amount)
SELECT g, 'row' || g, g % 100 FROM generate_series(1, 150000) g;

ANALYZE ext.bigint_pk_dual_ts;
ANALYZE ext.int_pk_dual_ts;
ANALYZE ext.sparse_key;
ANALYZE ext.decimal_key;
ANALYZE ext.no_pk_no_ts;
ANALYZE ext.ref_id_history;
ANALYZE ext.order_keyed;
ANALYZE ext.unindexed_id;
ANALYZE ext.heap_no_key;

CREATE TABLE array_matrix (
    id        BIGSERIAL PRIMARY KEY,
    bools     BOOLEAN[],
    i16s      SMALLINT[],
    i32s      INTEGER[],
    i64s      BIGINT[],
    f32s      REAL[],
    f64s      DOUBLE PRECISION[],
    texts     TEXT[],
    updated_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

INSERT INTO array_matrix (bools, i16s, i32s, i64s, f32s, f64s, texts, updated_at) VALUES
    ('{true,false,true}', '{1,2,3}', '{10,20,30}', '{100,200,300}',
     '{1.5,2.5,3.5}', '{1.25,2.25,3.25}', '{"a","bb","ccc"}', '2026-01-01 00:00:00+00'),
    ('{true,NULL}', '{1,NULL}', '{10,NULL}', '{100,NULL}',
     '{1.5,NULL}', '{1.25,NULL}', '{"a",NULL}', '2026-01-01 00:00:00+00'),
    ('{}', '{}', '{}', '{}', '{}', '{}', '{}', '2026-01-01 00:00:00+00'),
    (NULL, NULL, NULL, NULL, NULL, NULL, NULL, '2026-01-01 00:00:00+00');

ANALYZE array_matrix;

CREATE TABLE row_hash_probe (
    id INT PRIMARY KEY,
    a  TEXT,
    b  TEXT
);

INSERT INTO row_hash_probe (id, a, b) VALUES
    (1, 'a' || chr(31), 'b'),
    (2, 'a',            chr(31) || 'b'),
    (3, NULL,           'x'),
    (4, '',             'x');

ANALYZE row_hash_probe;

COMMENT ON TABLE users IS 'rivet_seeded';
