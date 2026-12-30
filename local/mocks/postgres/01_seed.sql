CREATE SCHEMA IF NOT EXISTS reporting;

CREATE TABLE public.customers (
    customer_id  INT PRIMARY KEY,
    name         TEXT NOT NULL,
    email        TEXT,
    country      TEXT NOT NULL,
    currency     CHAR(3) NOT NULL,
    created_at   TIMESTAMP NOT NULL DEFAULT now()
);

INSERT INTO public.customers (customer_id, name, email, country, currency, created_at) VALUES
    (1, 'Ada Lovelace',     'ada@example.com',     'GB', 'GBP', '2024-01-05 09:00'),
    (2, 'Grace Hopper',     'grace@example.com',   'US', 'USD', '2024-02-11 10:30'),
    (3, 'Alan Turing',      'alan@example.com',    'GB', 'GBP', '2024-03-15 14:00'),
    (4, 'Hedy Lamarr',      'hedy@example.com',    'AT', 'EUR', '2024-04-01 08:15'),
    (5, 'Katherine Johnson','katherine@example.com','US', 'USD', '2024-05-20 16:45'),
    (6, 'Margaret Hamilton', NULL,                 'DE', 'EUR', '2024-06-30 11:00');
