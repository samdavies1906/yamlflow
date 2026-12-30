CREATE TABLE customers (
    customer_id  INT PRIMARY KEY,
    name         VARCHAR(255) NOT NULL,
    email        VARCHAR(255),
    country      CHAR(2) NOT NULL,
    currency     CHAR(3) NOT NULL,
    created_at   DATETIME NOT NULL
);
INSERT INTO customers VALUES
    (1, 'Ada Lovelace', 'ada@example.com', 'GB', 'GBP', '2024-01-05 09:00:00'),
    (2, 'Grace Hopper', 'grace@example.com', 'US', 'USD', '2024-02-11 10:30:00');
