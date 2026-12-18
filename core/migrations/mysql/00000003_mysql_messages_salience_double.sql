-- Task 24 review: make messages.salience explicitly DOUBLE (float8) regardless
-- of MySQL REAL_AS_FLOAT sql mode; common 0005 declared it REAL.
ALTER TABLE messages MODIFY COLUMN salience DOUBLE NULL;
