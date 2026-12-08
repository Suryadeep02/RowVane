BEGIN;
SET LOCAL search_path = pg_catalog, pg_temp;

CREATE TABLE public.orders (
    id bigint PRIMARY KEY,
    customer_id bigint NOT NULL,
    amount_minor bigint
);

CREATE SCHEMA rowvane_orders;

CREATE TABLE rowvane_orders.feed (
    singleton boolean PRIMARY KEY CHECK (singleton),
    feed_id uuid NOT NULL UNIQUE,
    position bigint NOT NULL DEFAULT 0 CHECK (position >= 0),
    changed_keys integer NOT NULL DEFAULT 0 CHECK (changed_keys BETWEEN 0 AND 1000),
    last_xid xid8
);

INSERT INTO rowvane_orders.feed (singleton, feed_id) VALUES (true, gen_random_uuid());

CREATE TABLE rowvane_orders.change_log (
    position bigint NOT NULL CHECK (position > 0),
    id bigint NOT NULL,
    image jsonb,
    PRIMARY KEY (position, id)
);

CREATE TABLE rowvane_orders.consumer (
    singleton boolean PRIMARY KEY CHECK (singleton),
    feed_id uuid NOT NULL REFERENCES rowvane_orders.feed (feed_id),
    instance_id uuid NOT NULL,
    table_id uuid NOT NULL,
    confirmed_position bigint NOT NULL DEFAULT 0 CHECK (confirmed_position >= 0),
    rowvane_offset bigint NOT NULL DEFAULT 0 CHECK (rowvane_offset = confirmed_position)
);

CREATE FUNCTION rowvane_orders.lock_orders_write() RETURNS trigger
LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog, pg_temp AS $$
BEGIN
    IF TG_OP = 'TRUNCATE' THEN
        RAISE EXCEPTION 'RowVane orders capture does not support TRUNCATE';
    END IF;
    -- Acquire the feed lock before touching any orders rows. It is held until commit or rollback.
    LOCK TABLE rowvane_orders.feed IN EXCLUSIVE MODE;
    RETURN NULL;
END;
$$;

CREATE FUNCTION rowvane_orders.capture_order() RETURNS trigger
LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog, pg_temp AS $$
DECLARE
    capture_xid xid8 := pg_current_xact_id();
    capture_position bigint;
    captured_id bigint;
    captured_image jsonb;
BEGIN
    IF TG_OP = 'UPDATE' AND NEW.id <> OLD.id THEN
        RAISE EXCEPTION 'RowVane orders capture requires a stable id';
    END IF;

    SELECT position INTO capture_position
    FROM rowvane_orders.feed WHERE singleton AND last_xid = capture_xid;
    IF NOT FOUND THEN
        UPDATE rowvane_orders.feed SET position = position + 1, changed_keys = 0, last_xid = capture_xid
        WHERE singleton RETURNING position INTO capture_position;
    END IF;

    IF TG_OP = 'DELETE' THEN
        captured_id := OLD.id;
        captured_image := NULL;
    ELSE
        captured_id := NEW.id;
        captured_image := jsonb_build_object('id', NEW.id, 'customer_id', NEW.customer_id,
                                             'amount_minor', NEW.amount_minor);
    END IF;
    INSERT INTO rowvane_orders.change_log (position, id, image)
    VALUES (capture_position, captured_id, captured_image)
    ON CONFLICT (position, id) DO NOTHING;
    IF FOUND THEN
        UPDATE rowvane_orders.feed SET changed_keys = changed_keys + 1
        WHERE singleton AND changed_keys < 1000;
        IF NOT FOUND THEN
            RAISE EXCEPTION 'RowVane captures at most 1000 distinct orders per PostgreSQL transaction';
        END IF;
    ELSE
        UPDATE rowvane_orders.change_log SET image = captured_image
        WHERE position = capture_position AND id = captured_id;
    END IF;
    RETURN NULL;
END;
$$;

CREATE TRIGGER rowvane_orders_write_lock BEFORE INSERT OR UPDATE OR DELETE OR TRUNCATE
ON public.orders FOR EACH STATEMENT EXECUTE FUNCTION rowvane_orders.lock_orders_write();

CREATE TRIGGER rowvane_orders_capture AFTER INSERT OR UPDATE OR DELETE
ON public.orders FOR EACH ROW EXECUTE FUNCTION rowvane_orders.capture_order();

REVOKE ALL ON FUNCTION rowvane_orders.lock_orders_write() FROM PUBLIC;
REVOKE ALL ON FUNCTION rowvane_orders.capture_order() FROM PUBLIC;

COMMIT;
