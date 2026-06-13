CREATE TABLE brands (
    id   serial PRIMARY KEY,
    name text NOT NULL
);

CREATE TABLE categories (
    id        serial PRIMARY KEY,
    name      text NOT NULL,
    parent_id integer REFERENCES categories (id) ON DELETE CASCADE
);

CREATE TABLE products (
    id          serial PRIMARY KEY,
    brand_id    integer NOT NULL REFERENCES brands (id) ON DELETE CASCADE,
    category_id integer REFERENCES categories (id) ON DELETE SET NULL,
    name        text NOT NULL,
    description text NOT NULL DEFAULT '',
    price       numeric(10, 2) NOT NULL,
    sale_price  numeric(10, 2)
);

CREATE TABLE reviews (
    id         serial PRIMARY KEY,
    product_id integer NOT NULL REFERENCES products (id) ON DELETE CASCADE,
    rating     integer NOT NULL CHECK (rating BETWEEN 1 AND 5),
    body       text NOT NULL DEFAULT ''
);

-- Debezium reads changes for these tables through this publication.
CREATE PUBLICATION cdc_publication FOR TABLE brands, categories, products, reviews;

-- Seed data
INSERT INTO brands (name) VALUES
    ('Acme'),          -- 1
    ('Globex'),        -- 2
    ('Initech');       -- 3

INSERT INTO categories (name, parent_id) VALUES
    ('Electronics', NULL),  -- 1
    ('Audio', 1),           -- 2
    ('Computers', 1),       -- 3
    ('Home', NULL);         -- 4

INSERT INTO products (brand_id, category_id, name, description, price, sale_price) VALUES
    (1, 2, 'Acme Headphones X1', 'Over-ear wireless headphones with noise cancellation.', 199.99, 149.99),
    (1, 2, 'Acme Earbuds Mini', 'Compact true-wireless earbuds.', 79.99, NULL),
    (1, 3, 'Acme Laptop Pro 14', '14-inch developer laptop, 32GB RAM.', 1899.00, NULL),
    (2, 3, 'Globex Mechanical Keyboard', 'Hot-swappable mechanical keyboard, RGB.', 129.50, 99.00),
    (2, 1, 'Globex Smart Display', '10-inch smart home display.', 249.00, NULL),
    (3, 4, 'Initech Desk Lamp', 'LED desk lamp with USB-C charging.', 39.99, 29.99),
    (3, 4, 'Initech Espresso Maker', 'Compact 15-bar espresso machine.', 159.00, NULL),
    (3, 3, 'Initech Stapler (Red)', 'A surprisingly important red stapler.', 12.99, NULL);

INSERT INTO reviews (product_id, rating, body) VALUES
    (1, 5, 'Best headphones I have owned.'),
    (1, 4, 'Great sound, slightly tight fit.'),
    (2, 3, 'Decent for the price.'),
    (3, 5, 'Compiles fast, stays cool.'),
    (4, 4, 'Lovely switches.'),
    (6, 5, 'Perfect light for late nights.'),
    (8, 5, 'I believe you have my stapler.');
