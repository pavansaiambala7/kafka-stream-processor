-- One database per Spring Boot service: each service owns its data and only
-- shares information through Kafka events (database-per-service pattern).
-- Tables are created by each service's Flyway migrations on startup.
CREATE DATABASE orders_db;
CREATE DATABASE inventory_db;
CREATE DATABASE payments_db;
