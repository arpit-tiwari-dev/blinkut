CREATE TABLE IF NOT EXISTS outbox(seq bigserial primary key, event jsonb not null, sent boolean default false);
CREATE INDEX IF NOT EXISTS pending ON outbox(seq) WHERE NOT sent;
CREATE TABLE IF NOT EXISTS inbox(id text primary key);
CREATE TABLE IF NOT EXISTS stock(s text,p text,g text,total bigint,available bigint,held bigint,sold bigint,v bigint,primary key(s,p),check(least(available,held,sold)>=0 and total=available+held+sold));
CREATE TABLE IF NOT EXISTS holds(id text primary key,u text,s text,p text,g text,q bigint check(q>0),k text,state text,deadline timestamptz,trace text,unique(u,k));
CREATE INDEX IF NOT EXISTS expiry ON holds(deadline) WHERE state='HELD';
CREATE TABLE IF NOT EXISTS orders(id text primary key,u text,k text,r text unique,state text,deadline timestamptz,trace text,v bigint default 1,next_at timestamptz default now(),attempt int default 0,unique(u,k));
CREATE TABLE IF NOT EXISTS charges(id text primary key,result text,trace text,due timestamptz,delivered boolean default false,attempt int default 0);
CREATE TABLE IF NOT EXISTS products(s text,p text,available bigint,v bigint,primary key(s,p));
CREATE TABLE IF NOT EXISTS deliveries(id text primary key,body jsonb);
CREATE INDEX IF NOT EXISTS due_charges ON charges(due) WHERE NOT delivered;
CREATE INDEX IF NOT EXISTS pending_orders ON orders(next_at) WHERE state IN ('CONFIRMING','FAILING','PENDING_PAYMENT');
CREATE INDEX IF NOT EXISTS expiring_orders ON orders(deadline) WHERE state='PENDING_PAYMENT';

-- Only unkeyed reservations share a batch. Lock one SKU once, then emit
-- one immutable version per successful hold and persist the final balance.
CREATE OR REPLACE FUNCTION reserve_many(store_key text, product_key text, requests jsonb, ttl_seconds integer)
RETURNS text[] LANGUAGE plpgsql AS $$
DECLARE
    balance stock%ROWTYPE;
    item jsonb;
    units bigint;
    accepted text[] := '{}';
BEGIN
    SELECT * INTO balance FROM stock
      WHERE s=store_key AND p=product_key AND available>0 FOR UPDATE;
    IF NOT FOUND THEN RETURN accepted; END IF;
    FOR item IN SELECT * FROM jsonb_array_elements(requests) LOOP
        units := (item->>'qty')::bigint;
        IF units <= 0 OR units > balance.available THEN CONTINUE; END IF;
        balance.available := balance.available - units;
        balance.held := balance.held + units;
        balance.v := balance.v + 1;
        INSERT INTO holds(id,u,s,p,g,q,k,state,deadline,trace)
        VALUES(item->>'id',item->>'user',store_key,product_key,balance.g,units,
               item->>'id','HELD',clock_timestamp()+make_interval(secs=>ttl_seconds),item->>'trace');
        INSERT INTO outbox(event) VALUES (
          (item->'event') || jsonb_build_object('version',balance.v,'payload',
            to_jsonb(balance) || jsonb_build_object('reservation_id',item->>'id')));
        accepted := array_append(accepted,item->>'id');
        EXIT WHEN balance.available=0;
    END LOOP;
    IF cardinality(accepted)>0 THEN
        UPDATE stock SET available=balance.available,held=balance.held,v=balance.v
          WHERE s=store_key AND p=product_key;
    END IF;
    RETURN accepted;
END $$;
-- Keep the stock lock entirely inside the server. A retry observes the
-- terminal state without changing counters or appending a second event.
CREATE OR REPLACE FUNCTION settle_hold(hold_id text, actor text, operation text,
                                         correlation text, event_id text)
RETURNS TABLE(code integer,expires timestamptz,kind text) LANGUAGE plpgsql AS $$
DECLARE
    h holds%ROWTYPE;
    balance stock%ROWTYPE;
    sold_delta bigint := 0;
BEGIN
    SELECT * INTO h FROM holds WHERE id=hold_id FOR UPDATE;
    IF NOT FOUND OR (actor<>'' AND actor<>h.u) THEN
        RETURN QUERY SELECT 404,'epoch'::timestamptz,''::text;
        RETURN;
    END IF;
    expires := h.deadline;
    kind := '';
    code := 200;
    IF h.state<>'HELD' THEN
        IF (operation='confirm') <> (h.state='CONFIRMED') THEN code := 409; END IF;
        RETURN NEXT;
        RETURN;
    END IF;
    SELECT * INTO STRICT balance FROM stock WHERE s=h.s AND p=h.p FOR UPDATE;
    IF h.g<>balance.g OR clock_timestamp()>=h.deadline THEN
        h.state := 'EXPIRED';
        IF operation='confirm' THEN code := 409; END IF;
    ELSIF operation='confirm' THEN
        sold_delta := h.q;
        h.state := 'CONFIRMED';
    ELSE
        h.state := 'RELEASED';
    END IF;
    UPDATE holds SET state=h.state,confirmed_at=CASE WHEN h.state='CONFIRMED' THEN clock_timestamp() END WHERE id=h.id;
    IF h.g=balance.g THEN
        UPDATE stock SET held=held-h.q,available=available+h.q-sold_delta,
            sold=sold+sold_delta,v=v+1 WHERE s=h.s AND p=h.p RETURNING * INTO balance;
        kind := 'inventory.' || lower(h.state);
        INSERT INTO outbox(event) VALUES (jsonb_build_object(
            'event_id',event_id,'type',kind,'version',balance.v,'schema_version',1,
            -- Match encoding/json escaping used by seed and reserve.
            'aggregate_id',replace(replace(replace(replace(replace(
              array_to_json(ARRAY[h.s,h.p])::text,'&','\u0026'),'<','\u003c'),
              '>','\u003e'),chr(8232),'\u2028'),chr(8233),'\u2029'),
            'timestamp',clock_timestamp(),'correlation_id',coalesce(nullif(correlation,''),h.trace),
            'payload',to_jsonb(balance) || jsonb_build_object('reservation_id',h.id)));
    END IF;
    RETURN NEXT;
END $$;
CREATE TABLE IF NOT EXISTS locations(s text PRIMARY KEY,lat double precision NOT NULL CHECK(abs(lat)<=90),lon double precision NOT NULL CHECK(abs(lon)<=180));
CREATE TABLE IF NOT EXISTS nearest_requests(hold_id text PRIMARY KEY REFERENCES holds(id),lat double precision NOT NULL,lon double precision NOT NULL,km double precision NOT NULL);
ALTER TABLE holds ADD COLUMN IF NOT EXISTS confirmed_at timestamptz;
CREATE INDEX IF NOT EXISTS velocity ON holds(s,p,g,confirmed_at) WHERE confirmed_at IS NOT NULL;
