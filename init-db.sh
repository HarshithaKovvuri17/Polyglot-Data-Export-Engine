#!/bin/bash
set -e

psql -v ON_ERROR_STOP=1 --username "$POSTGRES_USER" --dbname "$POSTGRES_DB" <<-EOSQL
    CREATE TABLE IF NOT EXISTS records (
        id BIGSERIAL PRIMARY KEY,
        created_at TIMESTAMP WITH TIME ZONE NOT NULL DEFAULT NOW(),
        name VARCHAR(255) NOT NULL,
        value DECIMAL(18, 4) NOT NULL,
        metadata JSONB NOT NULL
    );

    -- Check if table has exactly 10M rows
    DO \$\$
    DECLARE
        row_count BIGINT;
    BEGIN
        SELECT COUNT(*) INTO row_count FROM records;
        IF row_count != 10000000 THEN
            RAISE NOTICE 'Seeding 10,000,000 rows...';
            TRUNCATE records;
            INSERT INTO records (name, value, metadata)
            SELECT 
                'Record ' || i,
                (random() * 1000)::decimal(18, 4),
                jsonb_build_object(
                    'index', i,
                    'details', jsonb_build_object('type', 'A', 'priority', (i % 5)),
                    'tags', jsonb_build_array('tagA', 'tagB')
                )
            FROM generate_series(1, 10000000) AS i;
            RAISE NOTICE 'Seeding complete.';
        ELSE
            RAISE NOTICE 'Table already has 10,000,000 rows. Skipping seed.';
        END IF;
    END \$\$;

    CREATE INDEX IF NOT EXISTS idx_records_created_at ON records(created_at);
EOSQL
