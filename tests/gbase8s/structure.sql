CREATE TABLE customers (id INTEGER PRIMARY KEY) LOCK MODE ROW;
CREATE TABLE orders (id INTEGER PRIMARY KEY, customer_id INTEGER NOT NULL, amount DECIMAL(18,2),
                     CHECK (amount >= 0) CONSTRAINT ck_amount,
                     FOREIGN KEY (customer_id) REFERENCES customers(id) CONSTRAINT fk_customer) LOCK MODE ROW;
CREATE INDEX order_amount ON orders (amount);
CREATE VIEW recent_orders AS SELECT id FROM orders;
CREATE TABLE rm3_sink_job (id INTEGER PRIMARY KEY) LOCK MODE ROW;
CREATE TABLE rm_sink_job (id INTEGER PRIMARY KEY) LOCK MODE ROW;
