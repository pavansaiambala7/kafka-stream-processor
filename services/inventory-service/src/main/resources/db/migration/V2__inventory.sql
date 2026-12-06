CREATE TABLE stock (
    item      VARCHAR(128) PRIMARY KEY,
    available INTEGER NOT NULL CHECK (available >= 0)
);

CREATE TABLE reservations (
    order_id   VARCHAR(64) PRIMARY KEY,
    item       VARCHAR(128) NOT NULL REFERENCES stock (item),
    quantity   INTEGER      NOT NULL,
    status     VARCHAR(16)  NOT NULL,
    updated_at TIMESTAMPTZ  NOT NULL
);

-- The same menu the Go simulator orders from (models.go SampleItems).
INSERT INTO stock (item, available) VALUES
    ('Biryani', 150), ('Butter Chicken', 150), ('Masala Dosa', 150), ('Paneer Tikka', 150),
    ('Chole Bhature', 150), ('Veg Thali', 150), ('Chicken Momos', 150), ('Fish Curry', 150),
    ('Dal Makhani', 150), ('Gulab Jamun', 150);
