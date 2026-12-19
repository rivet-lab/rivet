SET FOREIGN_KEY_CHECKS = 0;
SET time_zone = '+00:00';
DROP VIEW IF EXISTS orders_sparse_for_export;
DROP TABLE IF EXISTS content_items, page_views, events, orders, users, orders_sparse, orders_coalesce,
    ext_bigint_pk_dual_ts, ext_int_pk_dual_ts, ext_bigint_unsigned_pk, ext_sparse_key, ext_decimal_key,
    ext_no_pk_no_ts, ext_ref_id_history, ext_order_keyed, ext_heap_no_key, ext_unindexed_id,
    row_hash_probe, seed_d, seed_k, seed_n;

CREATE TABLE users (
    id INT AUTO_INCREMENT PRIMARY KEY,
    name VARCHAR(100) NOT NULL,
    email VARCHAR(200) NOT NULL,
    age INT,
    balance DECIMAL(12,2),
    is_active BOOLEAN DEFAULT true,
    bio TEXT,
    created_at DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP,
    updated_at DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP
);

CREATE TABLE orders (
    id INT AUTO_INCREMENT PRIMARY KEY,
    user_id INT NOT NULL,
    product VARCHAR(200) NOT NULL,
    quantity INT NOT NULL,
    price DECIMAL(10,2) NOT NULL,
    status VARCHAR(20) NOT NULL DEFAULT 'pending',
    notes TEXT,
    ordered_at DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP,
    updated_at DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP,
    FOREIGN KEY (user_id) REFERENCES users(id)
);

CREATE TABLE events (
    id BIGINT AUTO_INCREMENT PRIMARY KEY,
    user_id INT NOT NULL,
    event_type VARCHAR(50) NOT NULL,
    payload JSON,
    ip_address VARCHAR(45),
    created_at DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP,
    FOREIGN KEY (user_id) REFERENCES users(id)
);

CREATE INDEX idx_orders_updated_at ON orders(updated_at);
CREATE INDEX idx_events_created_at ON events(created_at);
CREATE INDEX idx_events_user_id ON events(user_id);

CREATE TABLE page_views (
    id BIGINT AUTO_INCREMENT PRIMARY KEY,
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
    custom_props JSON,
    created_at DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP
);

CREATE TABLE content_items (
    id BIGINT AUTO_INCREMENT PRIMARY KEY,
    title TEXT NOT NULL,
    body LONGTEXT NOT NULL,
    raw_html LONGTEXT NOT NULL,
    metadata JSON,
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
    published_at DATETIME,
    updated_at DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP,
    created_at DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP,
    extra_data JSON
);

CREATE TABLE orders_sparse (
    id BIGINT PRIMARY KEY,
    payload TEXT NOT NULL
);

CREATE OR REPLACE VIEW orders_sparse_for_export AS
SELECT s.id AS id, s.payload AS payload,
       (SELECT COUNT(*) FROM orders_sparse r WHERE r.id <= s.id) AS chunk_rownum
FROM orders_sparse s;

CREATE TABLE orders_coalesce (
    id BIGINT AUTO_INCREMENT PRIMARY KEY,
    product VARCHAR(200) NOT NULL,
    quantity INT NOT NULL,
    price DECIMAL(10,2) NOT NULL,
    updated_at DATETIME NULL,
    created_at DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP
);

CREATE INDEX idx_orders_coalesce_updated_at ON orders_coalesce(updated_at);
CREATE INDEX idx_orders_coalesce_created_at ON orders_coalesce(created_at);

CREATE TABLE seed_d (d INT NOT NULL);
INSERT INTO seed_d VALUES (0),(1),(2),(3),(4),(5),(6),(7),(8),(9);
CREATE TABLE seed_k (d INT NOT NULL);
INSERT INTO seed_k VALUES (0),(1),(2),(3),(4),(5),(6),(7),(8),(9),(10),(11),(12),(13),(14);
CREATE TABLE seed_n (n INT NOT NULL PRIMARY KEY);
INSERT INTO seed_n (n)
SELECT 1 + a.d + 10 * b.d + 100 * c.d + 1000 * e.d + 10000 * f.d
FROM seed_d a, seed_d b, seed_d c, seed_d e, seed_k f;

INSERT INTO users (id, name, email, age, balance, is_active, bio, created_at, updated_at)
SELECT n, CONCAT('User ', n), CONCAT('user', n, '@example.com'), 18 + (n MOD 48),
       ROUND(((n * 7919) MOD 20000000) / 100, 2), (n MOD 10 <> 0), IF(n MOD 3 = 0, CONCAT('seed bio ', n), NULL),
       DATE_ADD('2023-01-01 00:00:00', INTERVAL (n MOD 730) HOUR), DATE_ADD('2023-01-01 00:00:00', INTERVAL (n MOD 910) HOUR)
FROM seed_n;

INSERT INTO orders (id, user_id, product, quantity, price, status, notes, ordered_at, updated_at)
SELECT n, LEAST(1 + ((n - 1) DIV 10), 2000),
       ELT((n MOD 10) + 1, 'MacBook Pro', 'Dell XPS', 'ThinkPad', 'Surface', 'Ergonomic Chair', 'Standing Desk', 'Monitor Arm', 'USB-C Hub', 'Mechanical Keyboard', 'Magic Mouse'),
       1 + (n MOD 10), ROUND(5 + (n MOD 4995), 2),
       ELT((n MOD 4) + 1, 'pending', 'shipped', 'delivered', 'cancelled'),
       IF(n MOD 3 = 0, CONCAT('note ', n), NULL),
       DATE_ADD('2023-01-01 00:00:00', INTERVAL (n MOD 730) MINUTE), DATE_ADD('2023-01-01 00:00:00', INTERVAL (n MOD 760) MINUTE)
FROM seed_n;

INSERT INTO events (id, user_id, event_type, payload, ip_address, created_at)
SELECT n, LEAST(1 + ((n - 1) DIV 25), 2000),
       ELT((n MOD 10) + 1, 'login', 'logout', 'page_view', 'purchase', 'signup', 'settings_change', 'password_reset', 'search', 'export', 'api_call'),
       JSON_OBJECT('seed', TRUE, 'i', n), CONCAT('10.', n MOD 255, '.', (n * 7) MOD 255, '.1'),
       DATE_ADD('2023-01-01 00:00:00', INTERVAL (n MOD 730) MINUTE)
FROM seed_n;

INSERT INTO page_views (id, session_id, user_id, url, referrer, user_agent, ip_address, country_code, region, city, device_type, browser, os, screen_width, screen_height, viewport_width, viewport_height, page_load_ms, dom_ready_ms, time_on_page_ms, scroll_depth_pct, click_count, is_bounce, utm_source, utm_medium, utm_campaign, utm_term, utm_content, custom_props, created_at)
SELECT n, LPAD(HEX(n), 32, '0'), IF(n MOD 3 = 0, 1 + (n MOD 2000), NULL), CONCAT('/page/', n MOD 26),
       IF(n MOD 4 = 0, 'https://google.com', NULL), 'Mozilla/5.0 seed', CONCAT('192.168.', n MOD 255, '.', (n * 3) MOD 254 + 1),
       ELT((n MOD 5) + 1, 'US', 'GB', 'DE', 'FR', 'CA'), CONCAT('Region ', n MOD 10), CONCAT('City ', n MOD 20),
       ELT((n MOD 3) + 1, 'desktop', 'mobile', 'tablet'), ELT((n MOD 3) + 1, 'chrome', 'firefox', 'safari'), ELT((n MOD 3) + 1, 'macOS', 'Windows', 'Linux'),
       1280 + (n MOD 2560), 720 + (n MOD 1440), 800 + (n MOD 1200), 600 + (n MOD 900),
       100 + (n MOD 5000), 50 + (n MOD 2500), 500 + (n MOD 60000), n MOD 101, n MOD 51, (n MOD 3 = 0),
       IF(n MOD 4 = 0, 'google', NULL), IF(n MOD 4 = 0, 'cpc', NULL), IF(n MOD 8 = 0, 'spring_sale', NULL), NULL, NULL,
       IF(n MOD 5 = 0, JSON_OBJECT('seed', TRUE), NULL), DATE_ADD('2023-01-01 00:00:00', INTERVAL (n MOD 730) MINUTE)
FROM seed_n;

INSERT INTO content_items (id, title, body, raw_html, metadata, tags, author_name, author_email, source_url, category, status, priority, view_count, comment_count, word_count, language, published_at, updated_at, created_at, extra_data)
SELECT n, CONCAT('Seed title ', n), REPEAT('lorem ipsum ', 20), CONCAT('<p>', REPEAT('lorem ipsum ', 20), '</p>'),
       JSON_OBJECT('seed', TRUE, 'i', n), 'rust,postgres,data', CONCAT('Author ', n MOD 1000), CONCAT('author', n MOD 1000, '@example.com'),
       CONCAT('https://blog.example.com/posts/', n), ELT((n MOD 3) + 1, 'engineering', 'product', 'tutorial'), ELT((n MOD 3) + 1, 'draft', 'review', 'published'),
       n MOD 5, n MOD 100000, n MOD 500, 200, 'en',
       IF(n MOD 3 <> 0, DATE_ADD('2024-01-01 00:00:00', INTERVAL (n MOD 365) DAY), NULL),
       DATE_ADD('2024-01-01 00:00:00', INTERVAL (n MOD 400) DAY), DATE_ADD('2023-01-01 00:00:00', INTERVAL (n MOD 730) DAY), JSON_OBJECT('revisions', 1)
FROM seed_n;

INSERT INTO orders_sparse (id, payload) VALUES (1, 's0'), (2000001, 's1'), (4000001, 's2');

INSERT INTO orders_coalesce (id, product, quantity, price, updated_at, created_at)
SELECT n, ELT((n MOD 5) + 1, 'MacBook Pro', 'Dell XPS', 'ThinkPad', 'Surface', 'Ergonomic Chair'), 1 + (n MOD 10), ROUND(5 + (n MOD 4995), 2),
       IF(n MOD 20 < 7, NULL, DATE_ADD('2025-01-01 00:00:00', INTERVAL (n MOD 365) DAY)),
       DATE_ADD('2024-01-01 00:00:00', INTERVAL (n MOD 365) DAY)
FROM seed_n;

ANALYZE TABLE users, orders, events, page_views, content_items, orders_sparse, orders_coalesce;

CREATE TABLE ext_bigint_pk_dual_ts (
    id BIGINT PRIMARY KEY,
    payload TEXT NOT NULL,
    created_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,
    updated_at TIMESTAMP NULL
);
INSERT INTO ext_bigint_pk_dual_ts (id, payload, created_at, updated_at)
SELECT n, CONCAT('row', n), '2026-01-01 00:00:00', DATE_SUB('2026-01-01 00:00:00', INTERVAL n MINUTE) FROM seed_n;

CREATE TABLE ext_int_pk_dual_ts (
    id INT PRIMARY KEY,
    payload TEXT NOT NULL,
    created_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,
    updated_at TIMESTAMP NULL
);
INSERT INTO ext_int_pk_dual_ts (id, payload, created_at, updated_at)
SELECT n, CONCAT('row', n), '2026-01-01 00:00:00', DATE_SUB('2026-01-01 00:00:00', INTERVAL n MINUTE) FROM seed_n;

CREATE TABLE ext_bigint_unsigned_pk (
    id BIGINT UNSIGNED PRIMARY KEY,
    payload INT NOT NULL
);
INSERT INTO ext_bigint_unsigned_pk (id, payload) SELECT n, n FROM seed_n;
INSERT INTO ext_bigint_unsigned_pk (id, payload) VALUES
    (18446744073709551613, 100), (18446744073709551614, 101), (18446744073709551615, 102);

CREATE TABLE ext_sparse_key (id BIGINT PRIMARY KEY, payload INT NOT NULL);
INSERT INTO ext_sparse_key (id, payload) SELECT 1 + (n - 1) * 1000000, n - 1 FROM seed_n;

CREATE TABLE ext_decimal_key (dkey DECIMAL(15,0) PRIMARY KEY, payload TEXT NOT NULL);
INSERT INTO ext_decimal_key (dkey, payload) SELECT n, CONCAT('row', n) FROM seed_n;

CREATE TABLE ext_no_pk_no_ts (label TEXT NOT NULL, amount INT NOT NULL);
INSERT INTO ext_no_pk_no_ts (label, amount) SELECT CONCAT('label', n), n MOD 100 FROM seed_n;

CREATE TABLE ext_ref_id_history (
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
    created_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,
    updated_at TIMESTAMP NULL,
    KEY ix_ref_id (ref_id)
);
INSERT INTO ext_ref_id_history (ref_id, version, field, field_cur, sign, status, cart, earning, subtotal, total, amount_cur, user_cur, purchase_type, created_at, updated_at)
SELECT (n MOD 400) + 1, (n DIV 400) + 1, CONCAT('f', n), 'EUR', IF(n MOD 2 = 0, 1, -1),
       ELT(1 + n MOD 3, 'pending', 'done', 'void'),
       (n MOD 900000 + 1) / 100.0, (n MOD 500000 + 1) / 100.0, (n MOD 300000 + 1) / 100.0, (n MOD 1200000 + 1) / 100.0,
       'USD', ELT(1 + n MOD 3, 'EUR', 'USD', 'PLN'), ELT(1 + n MOD 2, 'a', 'b'),
       DATE_SUB('2026-01-01 00:00:00', INTERVAL n MINUTE), DATE_SUB('2026-01-01 00:00:00', INTERVAL n SECOND)
FROM seed_n;

CREATE TABLE ext_order_keyed (
    order_id BIGINT NOT NULL,
    md5 CHAR(32) NOT NULL,
    currency CHAR(3) NOT NULL,
    status TEXT NOT NULL,
    subid TEXT,
    advcampaign_id INT,
    UNIQUE KEY ux_order_id (order_id)
);
INSERT INTO ext_order_keyed (order_id, md5, currency, status, subid, advcampaign_id)
SELECT n, MD5(n), ELT(1 + n MOD 3, 'EUR', 'USD', 'PLN'), ELT(1 + n MOD 2, 'approved', 'declined'), CONCAT('sub', n MOD 50), (n MOD 900) + 100
FROM seed_n;

CREATE TABLE ext_heap_no_key (payload TEXT NOT NULL, n INT NOT NULL);
INSERT INTO ext_heap_no_key (payload, n) SELECT REPEAT('x', 20 + n MOD 50), n FROM seed_n;

CREATE TABLE ext_unindexed_id (id BIGINT NOT NULL, label TEXT NOT NULL, amount INT NOT NULL);
INSERT INTO ext_unindexed_id (id, label, amount) SELECT n, CONCAT('row', n), n MOD 100 FROM seed_n;

CREATE TABLE row_hash_probe (
    id INT PRIMARY KEY,
    a  TEXT,
    b  TEXT
);
INSERT INTO row_hash_probe (id, a, b) VALUES
    (1, CONCAT('a', CHAR(31)), 'b'),
    (2, 'a', CONCAT(CHAR(31), 'b')),
    (3, NULL, 'x'),
    (4, '', 'x');

ANALYZE TABLE ext_bigint_pk_dual_ts, ext_int_pk_dual_ts, ext_bigint_unsigned_pk, ext_sparse_key, ext_decimal_key,
    ext_no_pk_no_ts, ext_ref_id_history, ext_order_keyed, ext_heap_no_key, ext_unindexed_id, row_hash_probe;

DROP TABLE seed_d, seed_k, seed_n;
SET FOREIGN_KEY_CHECKS = 1;

ALTER TABLE users COMMENT = 'rivet_seeded';
