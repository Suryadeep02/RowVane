\set ON_ERROR_STOP on
\if :{?attach_existing}
\else
    \set attach_existing off
\endif
\if :{?outbox_schema}
\else
    \set outbox_schema rowvane_orders
\endif

BEGIN ISOLATION LEVEL READ COMMITTED;
SET LOCAL search_path = pg_catalog, pg_temp;
SET LOCAL rowvane.outbox_schema = :'outbox_schema';
DO $$
BEGIN
    IF current_setting('rowvane.outbox_schema') COLLATE "C" !~ '^[a-z_][a-z0-9_]{0,62}$' THEN
        RAISE EXCEPTION 'outbox_schema must be a lowercase PostgreSQL identifier of at most 63 bytes';
    END IF;
END;
$$;

\if :{?capture_mapping}
    \set mapped_capture on
    \if :attach_existing
        SET LOCAL rowvane.capture_mapping = :'capture_mapping';
        SET LOCAL row_security = off;
    \else
        DO $$ BEGIN RAISE EXCEPTION 'capture_mapping requires attach_existing=on'; END $$;
    \endif
\else
\set mapped_capture off
DO $$
BEGIN
    IF current_setting('rowvane.outbox_schema') <> 'rowvane_orders' THEN
        RAISE EXCEPTION 'a custom outbox_schema requires capture_mapping';
    END IF;
END;
$$;
\if :attach_existing
-- PostgreSQL recursively locks a view's base relations even with ONLY.
DO $$
BEGIN
    IF NOT EXISTS (
        SELECT FROM pg_class WHERE oid = to_regclass('public.orders') AND relkind IN ('r', 'p')
    ) THEN
        RAISE EXCEPTION 'RowVane attachment requires an ordinary permanent public.orders table';
    END IF;
END;
$$;
LOCK TABLE ONLY public.orders IN ACCESS EXCLUSIVE MODE;
SET LOCAL row_security = off;

DO $$
DECLARE
    orders_table regclass := 'public.orders'::regclass;
BEGIN
    IF NOT EXISTS (
        SELECT FROM pg_class WHERE oid = orders_table
        AND relkind = 'r' AND relpersistence = 'p' AND NOT relispartition
    ) THEN
        RAISE EXCEPTION 'RowVane attachment requires an ordinary permanent public.orders table';
    END IF;
    IF EXISTS (
        SELECT FROM pg_inherits WHERE inhparent = orders_table OR inhrelid = orders_table
    ) THEN
        RAISE EXCEPTION 'RowVane attachment does not support table inheritance';
    END IF;
    IF EXISTS (
        SELECT FROM pg_class WHERE oid = orders_table AND (relrowsecurity OR relforcerowsecurity)
    ) THEN
        RAISE EXCEPTION 'RowVane attachment does not support row-level security';
    END IF;
    IF EXISTS (
        SELECT FROM pg_trigger WHERE tgrelid = orders_table AND NOT tgisinternal
    ) THEN
        RAISE EXCEPTION 'RowVane attachment does not support pre-existing user triggers';
    END IF;
    IF NOT (
        SELECT count(*) = 3 AND count(*) FILTER (
            WHERE atttypid = 'bigint'::regtype AND attgenerated = ''
              AND ((attname IN ('id', 'customer_id') AND attnotnull)
                   OR (attname = 'amount_minor' AND NOT attnotnull))
        ) = 3
        FROM pg_attribute WHERE attrelid = orders_table AND attnum > 0 AND NOT attisdropped
    ) THEN
        RAISE EXCEPTION 'RowVane attachment requires id and customer_id BIGINT NOT NULL and a nullable amount_minor BIGINT column';
    END IF;
    IF NOT EXISTS (
        SELECT FROM pg_constraint WHERE conrelid = orders_table AND contype = 'p'
        AND NOT condeferrable AND convalidated
        AND conkey = ARRAY[(SELECT attnum FROM pg_attribute WHERE attrelid = orders_table AND attname = 'id')]
    ) THEN
        RAISE EXCEPTION 'RowVane attachment requires a nondeferrable primary key on id';
    END IF;
    IF (SELECT count(*) FROM (SELECT 1 FROM ONLY public.orders LIMIT 100001) AS candidates) > 100000 THEN
        RAISE EXCEPTION 'RowVane attachment supports at most 100000 existing orders';
    END IF;
END;
$$;
\else
CREATE TABLE public.orders (
    id bigint PRIMARY KEY,
    customer_id bigint NOT NULL,
    amount_minor bigint
);
\endif
\endif

CREATE SCHEMA :"outbox_schema";

CREATE TABLE :"outbox_schema".feed (
    singleton boolean PRIMARY KEY CHECK (singleton),
    feed_id uuid NOT NULL UNIQUE,
    position bigint NOT NULL DEFAULT 0 CHECK (position >= 0),
    changed_keys integer NOT NULL DEFAULT 0 CHECK (changed_keys BETWEEN 0 AND 1000),
    last_xid xid8
);

INSERT INTO :"outbox_schema".feed (singleton, feed_id) VALUES (true, gen_random_uuid());

CREATE TABLE :"outbox_schema".change_log (
    position bigint NOT NULL CHECK (position > 0),
    id bigint NOT NULL,
    image jsonb,
    PRIMARY KEY (position, id)
);

CREATE TABLE :"outbox_schema".consumer (
    singleton boolean PRIMARY KEY CHECK (singleton),
    feed_id uuid NOT NULL REFERENCES :"outbox_schema".feed (feed_id),
    instance_id uuid NOT NULL,
    table_id uuid NOT NULL,
    confirmed_position bigint NOT NULL DEFAULT 0 CHECK (confirmed_position >= 0),
    rowvane_offset bigint NOT NULL DEFAULT 0 CHECK (rowvane_offset = confirmed_position)
);

-- psql cannot interpolate inside function bodies. Qualify their references at
-- install time with one validated identifier and keep the fixed search path.
\if :mapped_capture
SELECT replace($rowvane_install$
CREATE TABLE "__rowvane_outbox__".capture_mapping (
    singleton boolean PRIMARY KEY CHECK (singleton),
    relation_id oid NOT NULL,
    specification jsonb NOT NULL,
    identity jsonb NOT NULL,
    triggers jsonb NOT NULL DEFAULT '[]'
);

CREATE FUNCTION "__rowvane_outbox__".fixed_decimal_type(type_modifier integer) RETURNS text
LANGUAGE plpgsql STABLE STRICT SET search_path = pg_catalog, pg_temp AS $$
DECLARE
    fields text[] := regexp_match(format_type('numeric'::regtype, type_modifier), '^numeric[(]([0-9]+),([0-9]+)[)]$');
BEGIN
    IF fields IS NULL OR fields[1]::integer NOT BETWEEN 1 AND 28
       OR fields[2]::integer > LEAST(9, fields[1]::integer) THEN
        RAISE EXCEPTION 'RowVane capture requires NUMERIC precision from 1 to 28 and scale from 0 to 9 within the precision';
    END IF;
    RETURN format('decimal(%s,%s)', fields[1], fields[2]);
END;
$$;

CREATE FUNCTION "__rowvane_outbox__".capture_identity(relation_id oid, mapping jsonb) RETURNS jsonb
LANGUAGE plpgsql SET search_path = pg_catalog, pg_temp AS $$
DECLARE
    primary_key_id oid;
    attributes jsonb;
    varchar_width bigint;
    invalid_varchar boolean;
    uuid_columns bigint;
BEGIN
    IF NOT EXISTS (
        SELECT FROM pg_class WHERE oid = relation_id AND relkind = 'r' AND relpersistence = 'p'
        AND NOT relispartition AND NOT relrowsecurity AND NOT relforcerowsecurity
    ) OR EXISTS (
        SELECT FROM pg_inherits WHERE inhparent = relation_id OR inhrelid = relation_id
    ) THEN
        RAISE EXCEPTION 'RowVane mapped capture requires an ordinary permanent table without inheritance or row-level security';
    END IF;

    SELECT c.oid INTO primary_key_id FROM pg_constraint c
    JOIN pg_attribute a ON a.attrelid = relation_id
    JOIN pg_index i ON i.indexrelid = c.conindid
    WHERE c.conrelid = relation_id AND c.contype = 'p' AND NOT c.condeferrable AND c.convalidated
      AND c.conkey = ARRAY[a.attnum] AND a.attname::text = mapping->>'key' AND a.attnotnull
      AND (a.atttypid IN ('smallint'::regtype, 'integer'::regtype, 'bigint'::regtype)
        OR (a.atttypid = 'uuid'::regtype AND i.indcollation[0] = 0
          AND EXISTS (
              SELECT FROM pg_opclass op JOIN pg_am am ON am.oid = op.opcmethod
              WHERE op.oid = i.indclass[0] AND op.opcnamespace = 'pg_catalog'::regnamespace
                AND op.opcname = 'uuid_ops' AND op.opcintype = 'uuid'::regtype AND am.amname = 'btree'
          ))
        OR (a.atttypid = 'varchar'::regtype AND current_setting('server_encoding') = 'UTF8'
          AND a.attcollation = 'pg_catalog."C"'::regcollation AND i.indcollation[0] = a.attcollation
          AND EXISTS (
              SELECT FROM pg_opclass op JOIN pg_am am ON am.oid = op.opcmethod
              WHERE op.oid = i.indclass[0] AND op.opcnamespace = 'pg_catalog'::regnamespace
                AND op.opcname = 'text_ops' AND op.opcintype = 'text'::regtype AND am.amname = 'btree'
          )));
    IF NOT FOUND THEN
        RAISE EXCEPTION 'RowVane mapped capture requires a nondeferrable SMALLINT, INTEGER or BIGINT primary key, or a bounded VARCHAR primary key with COLLATE "C" on its column and built-in btree index in a UTF8 database, or a native UUID primary key with the built-in uuid_ops btree index';
    END IF;

    SELECT jsonb_agg(jsonb_strip_nulls(jsonb_build_object('source', a.attname, 'target', col.entry->>'target',
        'attribute', a.attnum, 'type_id', a.atttypid, 'nullable', NOT a.attnotnull,
        'type_modifier', CASE WHEN a.atttypid IN ('timestamptz'::regtype, 'numeric'::regtype, 'varchar'::regtype)
            THEN a.atttypmod END,
        'decimal_type', CASE WHEN a.atttypid = 'numeric'::regtype THEN "__rowvane_outbox__".fixed_decimal_type(a.atttypmod) END))
        ORDER BY col.position)
    INTO attributes
    FROM jsonb_array_elements(mapping->'columns') WITH ORDINALITY AS col(entry, position)
    JOIN pg_attribute a ON a.attrelid = relation_id AND a.attname::text = col.entry->>'source'
      AND a.attnum > 0 AND NOT a.attisdropped AND a.attgenerated = ''
      AND a.atttypid IN ('smallint'::regtype, 'integer'::regtype, 'bigint'::regtype,
                        'boolean'::regtype, 'timestamptz'::regtype, 'numeric'::regtype, 'varchar'::regtype, 'uuid'::regtype);
    IF jsonb_array_length(attributes) IS DISTINCT FROM jsonb_array_length(mapping->'columns') THEN
        RAISE EXCEPTION 'RowVane mapped capture requires nongenerated SMALLINT, INTEGER, BIGINT, BOOLEAN, TIMESTAMPTZ, fixed NUMERIC or bounded VARCHAR columns, or native UUID columns';
    END IF;
    -- Keep a 1000-row position within the request budget even when JSON escapes supplementary Unicode.
    SELECT COALESCE(sum(width), 0),
           COALESCE(bool_or(width IS NULL) FILTER (WHERE kind = 'varchar'::regtype), false),
           count(*) FILTER (WHERE kind = 'uuid'::regtype)
    INTO varchar_width, invalid_varchar, uuid_columns
    FROM jsonb_array_elements(attributes) AS col(entry)
    CROSS JOIN LATERAL (SELECT (entry->>'type_id')::oid AS kind) AS column_type
    CROSS JOIN LATERAL (SELECT CASE WHEN kind = 'varchar'::regtype THEN (regexp_match(
        format_type('varchar'::regtype, (entry->>'type_modifier')::integer),
        '^character varying[(]([1-9][0-9]*)[)]$'))[1]::integer END AS width) AS declared;
    IF invalid_varchar OR varchar_width > 32 THEN
        RAISE EXCEPTION 'RowVane mapped capture requires bounded VARCHAR(n) columns totaling at most 32 declared characters';
    END IF;
    IF 12 * varchar_width + 36 * uuid_columns > 384 THEN
        RAISE EXCEPTION 'RowVane mapped capture exceeds the combined UUID and VARCHAR wire budget';
    END IF;
    IF current_setting('server_encoding') <> 'UTF8' AND EXISTS (
        SELECT FROM jsonb_array_elements(attributes) AS col(entry)
        WHERE (entry->>'type_id')::oid = 'varchar'::regtype
    ) AND NOT EXISTS (
        SELECT FROM pg_conversion
        WHERE condefault AND connamespace = 'pg_catalog'::regnamespace
          AND conforencoding = pg_char_to_encoding(current_setting('server_encoding'))
          AND contoencoding = pg_char_to_encoding('UTF8')
    ) THEN
        RAISE EXCEPTION 'RowVane VARCHAR capture requires a database encoding that can convert to UTF-8';
    END IF;
    IF current_setting('server_version_num')::integer < 140000 AND EXISTS (
        SELECT FROM jsonb_array_elements(attributes) AS col(entry)
        WHERE (entry->>'type_id')::oid = 'timestamptz'::regtype
    ) THEN
        RAISE EXCEPTION 'RowVane TIMESTAMPTZ capture requires PostgreSQL 14 or later for exact microseconds';
    END IF;
    RETURN jsonb_build_object('primary_key_id', primary_key_id, 'attributes', attributes);
END;
$$;

CREATE FUNCTION "__rowvane_outbox__".timestamp_micros(instant timestamptz) RETURNS bigint
LANGUAGE plpgsql IMMUTABLE STRICT SET search_path = pg_catalog, pg_temp AS $$
DECLARE
    utc timestamp;
    micros numeric;
BEGIN
    IF NOT isfinite(instant) THEN
        RAISE EXCEPTION 'RowVane TIMESTAMPTZ capture requires a finite timestamp';
    END IF;
    utc := instant AT TIME ZONE 'UTC';
    -- Keep subsecond precision even at the signed integer boundary.
    micros := (utc::date - DATE '1970-01-01')::numeric * 86400000000
        + EXTRACT(EPOCH FROM utc::time) * 1000000;
    IF micros NOT BETWEEN -9223372036854775808 AND 9223372036854775807 THEN
        RAISE EXCEPTION 'RowVane TIMESTAMPTZ capture requires signed 64-bit Unix microseconds';
    END IF;
    RETURN micros::bigint;
END;
$$;

CREATE FUNCTION "__rowvane_outbox__".fixed_decimal_text(amount numeric) RETURNS text
LANGUAGE plpgsql IMMUTABLE STRICT SET search_path = pg_catalog, pg_temp AS $$
DECLARE
    rendered text := amount::text;
BEGIN
    IF rendered IN ('NaN', 'Infinity', '-Infinity') THEN
        RAISE EXCEPTION 'RowVane capture requires a finite NUMERIC value';
    END IF;
    RETURN rendered;
END;
$$;

CREATE FUNCTION "__rowvane_outbox__".capture_projection(attributes jsonb, trigger_row boolean) RETURNS text
LANGUAGE sql STABLE SET search_path = pg_catalog, pg_temp AS $$
    SELECT string_agg(format('%L, %s', entry->>'target',
        CASE (entry->>'type_id')::oid
            WHEN 'timestamptz'::regtype THEN format('"__rowvane_outbox__".timestamp_micros(%s)', reference)
            WHEN 'numeric'::regtype THEN format('"__rowvane_outbox__".fixed_decimal_text(%s)', reference)
            ELSE reference END), ', ' ORDER BY position)
    FROM jsonb_array_elements(attributes) WITH ORDINALITY AS col(entry, position)
    CROSS JOIN LATERAL (
        SELECT format('%s.%I', CASE WHEN trigger_row THEN '($1)' ELSE 'source' END, entry->>'source') AS reference
    ) AS expression
$$;

DO $$
DECLARE
    mapping jsonb := current_setting('rowvane.capture_mapping')::jsonb;
    identity jsonb;
    named_relation text;
    pinned_relation oid;
    projection text;
    source_rows bigint;
BEGIN
    IF jsonb_typeof(mapping) IS DISTINCT FROM 'object'
       OR mapping - ARRAY['schema', 'table', 'key', 'columns'] <> '{}'::jsonb
       OR jsonb_typeof(mapping->'schema') IS DISTINCT FROM 'string'
       OR jsonb_typeof(mapping->'table') IS DISTINCT FROM 'string'
       OR jsonb_typeof(mapping->'key') IS DISTINCT FROM 'string'
       OR jsonb_typeof(mapping->'columns') IS DISTINCT FROM 'array' THEN
        RAISE EXCEPTION 'RowVane capture_mapping requires schema, table, key, and columns';
    END IF;
    IF NOT octet_length(mapping->>'schema') BETWEEN 1 AND current_setting('max_identifier_length')::integer
       OR NOT octet_length(mapping->>'table') BETWEEN 1 AND current_setting('max_identifier_length')::integer
       OR NOT jsonb_array_length(mapping->'columns') BETWEEN 1 AND 8
       OR mapping->'columns'->0->>'source' IS DISTINCT FROM mapping->>'key' THEN
        RAISE EXCEPTION 'RowVane capture_mapping needs a valid source name and 1 to 8 columns with the key first';
    END IF;
    IF EXISTS (
        SELECT FROM jsonb_array_elements(mapping->'columns') AS col(entry)
        WHERE jsonb_typeof(entry) IS DISTINCT FROM 'object'
           OR entry - ARRAY['source', 'target'] <> '{}'::jsonb
           OR jsonb_typeof(entry->'source') IS DISTINCT FROM 'string'
           OR jsonb_typeof(entry->'target') IS DISTINCT FROM 'string'
           OR NOT octet_length(entry->>'source') BETWEEN 1 AND current_setting('max_identifier_length')::integer
           OR (entry->>'target') COLLATE "C" !~ '^[a-z_][a-z0-9_]{0,62}$'
    ) OR (
        SELECT count(DISTINCT entry->>'source') <> count(*) OR count(DISTINCT entry->>'target') <> count(*)
        FROM jsonb_array_elements(mapping->'columns') AS col(entry)
    ) THEN
        RAISE EXCEPTION 'RowVane capture_mapping needs unique source columns and unique lowercase target identifiers';
    END IF;

    named_relation := format('%I.%I', mapping->>'schema', mapping->>'table');
    pinned_relation := to_regclass(named_relation);
    IF NOT EXISTS (SELECT FROM pg_class WHERE oid = pinned_relation AND relkind = 'r') THEN
        RAISE EXCEPTION 'RowVane mapped capture requires an ordinary permanent table';
    END IF;
    EXECUTE format('LOCK TABLE ONLY %s IN ACCESS EXCLUSIVE MODE', named_relation);
    IF to_regclass(named_relation)::oid IS DISTINCT FROM pinned_relation THEN
        RAISE EXCEPTION 'RowVane mapped source changed while acquiring the install lock';
    END IF;
    IF EXISTS (SELECT FROM pg_trigger WHERE tgrelid = pinned_relation AND NOT tgisinternal) THEN
        RAISE EXCEPTION 'RowVane mapped capture does not support pre-existing user triggers';
    END IF;
    identity := "__rowvane_outbox__".capture_identity(pinned_relation, mapping);
    IF current_setting('rowvane.outbox_schema') = 'rowvane_orders' AND EXISTS (
        SELECT FROM jsonb_array_elements(identity->'attributes') AS col(entry)
        WHERE (entry->>'type_id')::oid = 'uuid'::regtype
    ) THEN
        RAISE EXCEPTION 'UUID capture requires a custom outbox_schema';
    END IF;
    IF (identity->'attributes'->0->>'type_id')::oid = 'varchar'::regtype THEN
        IF current_setting('rowvane.outbox_schema') = 'rowvane_orders' THEN
            RAISE EXCEPTION 'VARCHAR primary keys require a custom outbox_schema';
        END IF;
        ALTER TABLE "__rowvane_outbox__".change_log ALTER COLUMN id TYPE text COLLATE "C" USING id::text;
    ELSIF (identity->'attributes'->0->>'type_id')::oid = 'uuid'::regtype THEN
        ALTER TABLE "__rowvane_outbox__".change_log ALTER COLUMN id TYPE uuid USING NULL::uuid;
    END IF;
    INSERT INTO "__rowvane_outbox__".capture_mapping (singleton, relation_id, specification, identity)
    VALUES (true, pinned_relation, mapping, identity);

    EXECUTE format('SELECT count(*) FROM (SELECT 1 FROM ONLY %s LIMIT 100001) AS candidates', named_relation)
    INTO source_rows;
    IF source_rows > 100000 THEN
        RAISE EXCEPTION 'RowVane mapped capture supports at most 100000 existing rows';
    END IF;
    projection := "__rowvane_outbox__".capture_projection(identity->'attributes', false);
    EXECUTE format($seed$
        WITH seeded AS (
            INSERT INTO "__rowvane_outbox__".change_log (position, id, image)
            SELECT (row_number() OVER (ORDER BY source.%1$I) - 1) / 1000 + 1, source.%1$I,
                   jsonb_build_object(%2$s)
            FROM ONLY %3$s AS source ORDER BY source.%1$I
            RETURNING position
        )
        UPDATE "__rowvane_outbox__".feed SET position = COALESCE((SELECT max(position) FROM seeded), 0) WHERE singleton
    $seed$, mapping->>'key', projection, named_relation);
END;
$$;

CREATE FUNCTION "__rowvane_outbox__".trigger_identity(relation_id oid) RETURNS jsonb
LANGUAGE sql STABLE SET search_path = pg_catalog, pg_temp SET quote_all_identifiers = off AS $$
    SELECT COALESCE(jsonb_agg(jsonb_build_array(oid, tgenabled, pg_get_triggerdef(oid)) ORDER BY oid), '[]'::jsonb)
    FROM pg_trigger WHERE tgrelid = relation_id AND NOT tgisinternal
$$;

CREATE FUNCTION "__rowvane_outbox__".checked_projection(on_write boolean DEFAULT false) RETURNS jsonb
LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog, pg_temp AS $$
DECLARE
    mapped "__rowvane_outbox__".capture_mapping;
    named_relation text;
    key_type oid;
    log_type oid;
BEGIN
    SELECT * INTO STRICT mapped FROM "__rowvane_outbox__".capture_mapping WHERE singleton;
    named_relation := format('%I.%I', mapped.specification->>'schema', mapped.specification->>'table');
    IF to_regclass(named_relation)::oid IS DISTINCT FROM mapped.relation_id THEN
        RAISE EXCEPTION 'RowVane mapped source relation identity changed';
    END IF;
    -- The watcher pins DDL without blocking ordinary writes. Source triggers already hold the DML lock.
    EXECUTE format('LOCK TABLE ONLY %s IN %s MODE', named_relation,
        CASE WHEN on_write THEN 'ACCESS SHARE' ELSE 'SHARE UPDATE EXCLUSIVE' END);
    IF to_regclass(named_relation)::oid IS DISTINCT FROM mapped.relation_id
       OR "__rowvane_outbox__".capture_identity(mapped.relation_id, mapped.specification) IS DISTINCT FROM mapped.identity
       OR "__rowvane_outbox__".trigger_identity(mapped.relation_id) IS DISTINCT FROM mapped.triggers THEN
        RAISE EXCEPTION 'RowVane mapped source projection or triggers changed';
    END IF;
    key_type := (mapped.identity->'attributes'->0->>'type_id')::oid;
    log_type := CASE key_type WHEN 'uuid'::regtype THEN 'uuid'::regtype
        WHEN 'varchar'::regtype THEN 'text'::regtype ELSE 'bigint'::regtype END;
    -- Capture deduplicates by position and key. Pin both columns and their equality while the log is read or written.
    LOCK TABLE ONLY "__rowvane_outbox__".change_log IN ACCESS SHARE MODE;
    IF NOT EXISTS (
        SELECT FROM pg_constraint c
        JOIN pg_index i ON i.indexrelid = c.conindid AND i.indrelid = c.conrelid
        JOIN pg_attribute p ON p.attrelid = c.conrelid AND p.attnum = i.indkey[0]
        JOIN pg_attribute a ON a.attrelid = c.conrelid AND a.attnum = i.indkey[1]
        JOIN pg_opclass pos_op ON pos_op.oid = i.indclass[0]
        JOIN pg_opclass key_op ON key_op.oid = i.indclass[1] AND key_op.opcmethod = pos_op.opcmethod
        JOIN pg_am am ON am.oid = key_op.opcmethod
        WHERE c.conrelid = '"__rowvane_outbox__".change_log'::regclass AND c.conname = 'change_log_pkey'
          AND c.contype = 'p' AND NOT c.condeferrable AND c.convalidated
          AND c.conkey = ARRAY[p.attnum, a.attnum]
          AND i.indisprimary AND i.indisvalid AND i.indnkeyatts = 2 AND am.amname = 'btree'
          AND p.attname = 'position' AND p.atttypid = 'bigint'::regtype AND i.indcollation[0] = 0
          AND pos_op.opcnamespace = 'pg_catalog'::regnamespace AND pos_op.opcname = 'int8_ops'
          AND pos_op.opcintype = p.atttypid
          AND a.attname = 'id' AND a.atttypid = log_type AND i.indcollation[1] = a.attcollation
          AND a.attcollation = CASE WHEN log_type = 'text'::regtype THEN 'pg_catalog."C"'::regcollation::oid ELSE 0::oid END
          AND key_op.opcnamespace = 'pg_catalog'::regnamespace AND key_op.opcintype = a.atttypid
          AND key_op.opcname = CASE log_type WHEN 'uuid'::regtype THEN 'uuid_ops'
              WHEN 'text'::regtype THEN 'text_ops' ELSE 'int8_ops' END
    ) THEN
        RAISE EXCEPTION 'RowVane % outbox key type or ordering changed', CASE log_type
            WHEN 'uuid'::regtype THEN 'UUID' WHEN 'text'::regtype THEN 'text' ELSE 'integer' END;
    END IF;
    RETURN (
        SELECT jsonb_agg(jsonb_strip_nulls(jsonb_build_object('name', entry->>'target',
                    'type', CASE (entry->>'type_id')::oid
                        WHEN 'boolean'::regtype THEN 'bool'
                        WHEN 'timestamptz'::regtype THEN 'timestamp_utc'
                        WHEN 'numeric'::regtype THEN entry->>'decimal_type'
                        WHEN 'varchar'::regtype THEN 'text'
                        WHEN 'uuid'::regtype THEN 'text'
                        ELSE 'int64' END,
                    'nullable', entry->'nullable',
                    'encoding', CASE WHEN (entry->>'type_id')::oid = 'uuid'::regtype THEN 'uuid' END)) ORDER BY position)
        FROM jsonb_array_elements(mapped.identity->'attributes') WITH ORDINALITY AS col(entry, position)
    );
END;
$$;

REVOKE ALL ON FUNCTION "__rowvane_outbox__".capture_identity(oid, jsonb) FROM PUBLIC;
REVOKE ALL ON FUNCTION "__rowvane_outbox__".fixed_decimal_type(integer) FROM PUBLIC;
REVOKE ALL ON FUNCTION "__rowvane_outbox__".fixed_decimal_text(numeric) FROM PUBLIC;
REVOKE ALL ON FUNCTION "__rowvane_outbox__".timestamp_micros(timestamptz) FROM PUBLIC;
REVOKE ALL ON FUNCTION "__rowvane_outbox__".capture_projection(jsonb, boolean) FROM PUBLIC;
REVOKE ALL ON FUNCTION "__rowvane_outbox__".trigger_identity(oid) FROM PUBLIC;
REVOKE ALL ON FUNCTION "__rowvane_outbox__".checked_projection(boolean) FROM PUBLIC;
$rowvane_install$, '"__rowvane_outbox__".', format('%I.', :'outbox_schema'))
\gexec
\else
\if :attach_existing
WITH seeded AS (
    INSERT INTO :"outbox_schema".change_log (position, id, image)
    SELECT (row_number() OVER (ORDER BY id) - 1) / 1000 + 1, id,
           jsonb_build_object('id', id, 'customer_id', customer_id, 'amount_minor', amount_minor)
    FROM ONLY public.orders ORDER BY id
    RETURNING position
)
UPDATE :"outbox_schema".feed SET position = COALESCE((SELECT max(position) FROM seeded), 0) WHERE singleton;
\endif
\endif

SELECT replace($rowvane_install$
CREATE FUNCTION "__rowvane_outbox__".record_change(
    captured_id "__rowvane_outbox__".change_log.id%TYPE, captured_image jsonb
) RETURNS void
LANGUAGE plpgsql SET search_path = pg_catalog, pg_temp AS $$
DECLARE
    capture_xid xid8 := pg_current_xact_id();
    capture_position bigint;
BEGIN
    SELECT position INTO capture_position
    FROM "__rowvane_outbox__".feed WHERE singleton AND last_xid = capture_xid;
    IF NOT FOUND THEN
        UPDATE "__rowvane_outbox__".feed SET position = position + 1, changed_keys = 0, last_xid = capture_xid
        WHERE singleton RETURNING position INTO capture_position;
    END IF;

    -- Other unique indexes may compare distinct source keys as equal.
    INSERT INTO "__rowvane_outbox__".change_log (position, id, image)
    VALUES (capture_position, captured_id, captured_image)
    ON CONFLICT ON CONSTRAINT change_log_pkey DO NOTHING;
    IF FOUND THEN
        UPDATE "__rowvane_outbox__".feed SET changed_keys = changed_keys + 1
        WHERE singleton AND changed_keys < 1000;
        IF NOT FOUND THEN
            RAISE EXCEPTION 'RowVane captures at most 1000 distinct orders per PostgreSQL transaction';
        END IF;
    ELSE
        UPDATE "__rowvane_outbox__".change_log SET image = captured_image
        WHERE position = capture_position AND id = captured_id;
    END IF;
END;
$$;

REVOKE ALL ON FUNCTION "__rowvane_outbox__".record_change FROM PUBLIC;
$rowvane_install$, '"__rowvane_outbox__".', format('%I.', :'outbox_schema'))
\gexec
\if :mapped_capture
SELECT replace($rowvane_install$
CREATE FUNCTION "__rowvane_outbox__".lock_mapped_write() RETURNS trigger
LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog, pg_temp AS $$
BEGIN
    IF TG_OP = 'TRUNCATE' THEN
        RAISE EXCEPTION 'RowVane mapped capture does not support TRUNCATE';
    END IF;
    PERFORM "__rowvane_outbox__".checked_projection(true);
    LOCK TABLE "__rowvane_outbox__".feed IN EXCLUSIVE MODE;
    RETURN NULL;
END;
$$;

CREATE FUNCTION "__rowvane_outbox__".capture_mapped_row() RETURNS trigger
LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog, pg_temp AS $$
DECLARE
    mapped "__rowvane_outbox__".capture_mapping;
    key_name text;
    old_key "__rowvane_outbox__".change_log.id%TYPE;
    captured_id "__rowvane_outbox__".change_log.id%TYPE;
    captured_image jsonb;
    projection text;
BEGIN
    SELECT * INTO STRICT mapped FROM "__rowvane_outbox__".capture_mapping WHERE singleton;
    IF TG_RELID <> mapped.relation_id THEN
        RAISE EXCEPTION 'RowVane mapped source relation identity changed';
    END IF;
    PERFORM "__rowvane_outbox__".checked_projection(true);
    key_name := mapped.specification->>'key';
    IF TG_OP = 'DELETE' THEN
        EXECUTE format('SELECT ($1).%I', key_name) INTO captured_id USING OLD;
    ELSE
        projection := "__rowvane_outbox__".capture_projection(mapped.identity->'attributes', true);
        EXECUTE format('SELECT ($1).%I, jsonb_build_object(%s)', key_name, projection)
        INTO captured_id, captured_image USING NEW;
        IF TG_OP = 'UPDATE' THEN
            EXECUTE format('SELECT ($1).%I', key_name) INTO old_key USING OLD;
            IF captured_id::text COLLATE "C" <> old_key::text COLLATE "C" THEN
                RAISE EXCEPTION 'RowVane mapped capture requires a stable primary key';
            END IF;
        END IF;
    END IF;
    PERFORM "__rowvane_outbox__".record_change(captured_id, captured_image);
    RETURN NULL;
END;
$$;

DO $$
DECLARE
    mapped "__rowvane_outbox__".capture_mapping;
    named_relation text;
BEGIN
    SELECT * INTO STRICT mapped FROM "__rowvane_outbox__".capture_mapping WHERE singleton;
    named_relation := format('%I.%I', mapped.specification->>'schema', mapped.specification->>'table');
    EXECUTE format('CREATE TRIGGER rowvane_orders_write_lock BEFORE INSERT OR UPDATE OR DELETE OR TRUNCATE '
        'ON %s FOR EACH STATEMENT EXECUTE FUNCTION "__rowvane_outbox__".lock_mapped_write()', named_relation);
    EXECUTE format('CREATE TRIGGER rowvane_orders_capture AFTER INSERT OR UPDATE OR DELETE '
        'ON %s FOR EACH ROW EXECUTE FUNCTION "__rowvane_outbox__".capture_mapped_row()', named_relation);
    UPDATE "__rowvane_outbox__".capture_mapping SET triggers = "__rowvane_outbox__".trigger_identity(mapped.relation_id)
    WHERE singleton;
END;
$$;

REVOKE ALL ON FUNCTION "__rowvane_outbox__".lock_mapped_write() FROM PUBLIC;
REVOKE ALL ON FUNCTION "__rowvane_outbox__".capture_mapped_row() FROM PUBLIC;
$rowvane_install$, '"__rowvane_outbox__".', format('%I.', :'outbox_schema'))
\gexec
\else

SELECT replace($rowvane_install$
CREATE FUNCTION "__rowvane_outbox__".lock_orders_write() RETURNS trigger
LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog, pg_temp AS $$
BEGIN
    IF TG_OP = 'TRUNCATE' THEN
        RAISE EXCEPTION 'RowVane orders capture does not support TRUNCATE';
    END IF;
    -- Acquire the feed lock before touching any orders rows. It is held until commit or rollback.
    LOCK TABLE "__rowvane_outbox__".feed IN EXCLUSIVE MODE;
    RETURN NULL;
END;
$$;

CREATE FUNCTION "__rowvane_outbox__".capture_order() RETURNS trigger
LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog, pg_temp AS $$
DECLARE
    captured_id bigint;
    captured_image jsonb;
BEGIN
    IF TG_OP = 'UPDATE' AND NEW.id <> OLD.id THEN
        RAISE EXCEPTION 'RowVane orders capture requires a stable id';
    END IF;

    IF TG_OP = 'DELETE' THEN
        captured_id := OLD.id;
        captured_image := NULL;
    ELSE
        captured_id := NEW.id;
        captured_image := jsonb_build_object('id', NEW.id, 'customer_id', NEW.customer_id,
                                             'amount_minor', NEW.amount_minor);
    END IF;
    PERFORM "__rowvane_outbox__".record_change(captured_id, captured_image);
    RETURN NULL;
END;
$$;

CREATE TRIGGER rowvane_orders_write_lock BEFORE INSERT OR UPDATE OR DELETE OR TRUNCATE
ON public.orders FOR EACH STATEMENT EXECUTE FUNCTION "__rowvane_outbox__".lock_orders_write();

CREATE TRIGGER rowvane_orders_capture AFTER INSERT OR UPDATE OR DELETE
ON public.orders FOR EACH ROW EXECUTE FUNCTION "__rowvane_outbox__".capture_order();

REVOKE ALL ON FUNCTION "__rowvane_outbox__".lock_orders_write() FROM PUBLIC;
REVOKE ALL ON FUNCTION "__rowvane_outbox__".capture_order() FROM PUBLIC;
$rowvane_install$, '"__rowvane_outbox__".', format('%I.', :'outbox_schema'))
\gexec
\endif

COMMIT;
