-- Task 24 review: common 0005 declared messages.salience as REAL, which is
-- FLOAT4 in PostgreSQL while sqlx decodes it as f64 (FLOAT8). Convert in place
-- for already-migrated databases; fresh databases apply 0005 then this.
ALTER TABLE messages ALTER COLUMN salience TYPE DOUBLE PRECISION;
