# yonder_kafka_4


curl -X POST \
  -H "Content-Type: application/json" \
  --data @connector-truncate.json \
  http://localhost:8083/connectors



  curl http://localhost:8083/connectors/pg-connector/status


curl -X DELETE http://localhost:8083/connectors/pg-connector


BEGIN;

INSERT INTO users (name, email, created_at)
SELECT
    'user_' || gs AS name,
    'user_' || gs || '@example.com' AS email,
    NOW() - (random() * interval '365 days') AS created_at
FROM generate_series(1, 1000000) AS gs;


INSERT INTO orders (user_id, product_name, quantity, order_date)
SELECT
    (random() * 999999 + 1)::int AS user_id,
    'product_' || (random() * 100)::int AS product_name,
    (random() * 10 + 1)::int AS quantity,
    NOW() - (random() * interval '180 days') AS order_date
FROM generate_series(1, 1000000);

COMMIT;
