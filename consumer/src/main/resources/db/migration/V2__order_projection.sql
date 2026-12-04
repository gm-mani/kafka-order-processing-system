CREATE TABLE order_projection
(
    order_id     VARCHAR(255) PRIMARY KEY,
    status       VARCHAR(32) NOT NULL,
    last_version BIGINT      NOT NULL,
    updated_at   TIMESTAMP   NOT NULL DEFAULT CURRENT_TIMESTAMP
);