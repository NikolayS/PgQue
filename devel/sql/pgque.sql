-- pgque.sql -- PgQ Universal Edition
-- Version: 0.3.0-devel
-- Copyright 2026 Nikolay Samokhvalov. Apache-2.0 license.
-- Includes code derived from PgQ (ISC license, Marko Kreen / Skype Technologies OU).
--
-- Install: \i pgque.sql
-- Start:   SELECT pgque.start();
-- Usage:   See https://github.com/NikolayS/pgque

create schema if not exists pgque;

-- ======================================================================
-- Section 1: Tables (derived from PgQ)
-- Origin: pgq/structure/tables.sql
--
-- PgQue transformations applied:
--   1. Schema rename: pgq → pgque (all identifiers, grants, references)
--   2. txid_current() → pg_current_xact_id()::text::bigint (PG14+ API)
--   3. txid_snapshot → pg_snapshot (type rename)
--   4. ev_txid kept as xid8 (required by pg_visible_in_snapshot)
--   5. queue_per_tx_limit column removed (not supported without C)
--   6. set default_with_oids removed (deprecated since PG 12)
--   7. CREATE TABLE → CREATE TABLE IF NOT EXISTS (idempotent install)
-- ======================================================================

-- ----------------------------------------------------------------------
-- Section: Internal Tables
--
-- Overview:
--      pgque.queue                   - Queue configuration
--      pgque.consumer                - Consumer names
--      pgque.subscription            - Consumer registrations
--      pgque.tick                    - Per-queue snapshots (ticks)
--      pgque.event_*                 - Data tables
--      pgque.retry_queue             - Events to be retried later
--
-- 
-- Standard triggers store events in the pgque.event_* data tables
-- There is one top event table pgque.event_<queue_id> for each queue
-- inherited from pgque.event_template wuith three tables for actual data
-- pgque.event_<queue_id>_0 to pgque.event_<queue_id>_2.
--
-- The active table is rotated at interval, so that if all the consubers
-- have passed some poin the oldes one can be emptied using TRUNCATE command
-- for efficiency
-- 
-- 
-- ----------------------------------------------------------------------



-- ----------------------------------------------------------------------
-- Table: pgque.consumer
--
--      Name to id lookup for consumers
--
-- Columns:
--      co_id       - consumer's id for internal usage
--      co_name     - consumer's id for external usage
-- ----------------------------------------------------------------------
create table if not exists pgque.consumer (
        co_id       serial,
        co_name     text        not null,

        constraint consumer_pkey primary key (co_id),
        constraint consumer_name_uq UNIQUE (co_name)
);


-- ----------------------------------------------------------------------
-- Table: pgque.queue
--
--     Information about available queues
--
-- Columns:
--      queue_id                    - queue id for internal usage
--      queue_name                  - queue name visible outside
--      queue_ntables               - how many data tables the queue has
--      queue_cur_table             - which data table is currently active
--      queue_rotation_period       - period for data table rotation
--      queue_switch_step1          - tx when rotation happened
--      queue_switch_step2          - tx after rotation was committed
--      queue_switch_time           - time when switch happened
--      queue_external_ticker       - ticks come from some external sources
--      queue_ticker_paused         - ticker is paused
--      queue_disable_insert        - disallow pgque.insert_event()
--      queue_ticker_max_count      - batch should not contain more events
--      queue_ticker_max_lag        - events should not age more
--      queue_ticker_idle_period    - how often to tick when no events happen
--      queue_data_pfx              - prefix for data table names
--      queue_event_seq             - sequence for event id's
--      queue_tick_seq              - sequence for tick id's
--      queue_extra_maint           - array of functon names to call during maintenance
-- ----------------------------------------------------------------------
create table if not exists pgque.queue (
        queue_id                    serial,
        queue_name                  text        not null,

        queue_ntables               integer     not null default 3,
        queue_cur_table             integer     not null default 0,
        queue_rotation_period       interval    not null default '2 hours',
        queue_switch_step1          bigint      not null default pg_current_xact_id()::text::bigint, -- PgQue transformation: txid_current()→pg_current_xact_id()::text::bigint (PG14+)
        queue_switch_step2          bigint               default pg_current_xact_id()::text::bigint,
        queue_switch_time           timestamptz not null default now(),

        queue_external_ticker       boolean     not null default false,
        queue_disable_insert        boolean     not null default false,
        queue_ticker_paused         boolean     not null default false,

        queue_ticker_max_count      integer     not null default 500,
        queue_ticker_max_lag        interval    not null default '3 seconds',
        queue_ticker_idle_period    interval    not null default '1 minute',

        queue_data_pfx              text        not null,
        queue_event_seq             text        not null,
        queue_tick_seq              text        not null,

        queue_extra_maint           text[],

        constraint queue_pkey primary key (queue_id),
        constraint queue_name_uq unique (queue_name)
);

-- ----------------------------------------------------------------------
-- Table: pgque.tick
--
--      Snapshots for event batching
--
-- Columns:
--      tick_queue      - queue id whose tick it is
--      tick_id         - ticks id (per-queue)
--      tick_time       - time when tick happened
--      tick_snapshot   - transaction state
--      tick_event_seq  - last value for event seq
-- ----------------------------------------------------------------------
create table if not exists pgque.tick (
        tick_queue                  int4            not null,
        tick_id                     bigint          not null,
        tick_time                   timestamptz     not null default now(),
        tick_snapshot               pg_snapshot   not null default pg_current_snapshot(),
        tick_event_seq              bigint          not null, -- may be NULL on upgraded dbs

        constraint tick_pkey primary key (tick_queue, tick_id),
        constraint tick_queue_fkey foreign key (tick_queue)
                                   references pgque.queue (queue_id)
);

-- ----------------------------------------------------------------------
-- Sequence: pgque.batch_id_seq
--
--      Sequence for batch id's.
-- ----------------------------------------------------------------------
create sequence if not exists pgque.batch_id_seq;

-- ----------------------------------------------------------------------
-- Table: pgque.subscription
--
--      Consumer registration on a queue.
--
-- Columns:
--
--      sub_id          - subscription id for internal usage
--      sub_queue       - queue id
--      sub_consumer    - consumer's id
--      sub_last_tick   - last tick the consumer processed
--      sub_batch       - shortcut for queue_id/consumer_id/tick_id
--      sub_next_tick   - batch end pos
-- ----------------------------------------------------------------------
create table if not exists pgque.subscription (
        sub_id                          serial      not null,
        sub_queue                       int4        not null,
        sub_consumer                    int4        not null,
        sub_last_tick                   bigint,
        sub_active                      timestamptz not null default now(),
        sub_batch                       bigint,
        sub_next_tick                   bigint,

        constraint subscription_pkey primary key (sub_queue, sub_consumer),
        constraint subscription_batch_idx unique (sub_batch),
        constraint sub_queue_fkey foreign key (sub_queue)
                                   references pgque.queue (queue_id),
        constraint sub_consumer_fkey foreign key (sub_consumer)
                                   references pgque.consumer (co_id)
);

-- ----------------------------------------------------------------------
-- Table: pgque.event_template
--
--      Parent table for all event tables
--
-- Columns:
--      ev_id               - event's id, supposed to be unique per queue
--      ev_time             - when the event was inserted
--      ev_txid             - transaction id which inserted the event
--      ev_owner            - subscription id that wanted to retry this
--      ev_retry            - how many times the event has been retried, NULL for new events
--      ev_type             - consumer/producer can specify what the data fields contain
--      ev_data             - data field
--      ev_extra1           - extra data field
--      ev_extra2           - extra data field
--      ev_extra3           - extra data field
--      ev_extra4           - extra data field
-- ----------------------------------------------------------------------
create table if not exists pgque.event_template (
        ev_id               bigint          not null,
        ev_time             timestamptz     not null,

        ev_txid             xid8          not null default pg_current_xact_id(), -- PgQue transformation: bigint→xid8 (needed for pg_visible_in_snapshot)
        ev_owner            int4,
        ev_retry            int4,

        ev_type             text,
        ev_data             text,
        ev_extra1           text,
        ev_extra2           text,
        ev_extra3           text,
        ev_extra4           text
);

-- ----------------------------------------------------------------------
-- Table: pgque.retry_queue
--
--      Events to be retried.  When retry time reaches, they will
--      be put back into main queue.
--
-- Columns:
--      ev_retry_after          - time when it should be re-inserted to main queue
--      ev_queue                - queue id, used to speed up event copy into queue
--      *                       - same as pgque.event_template
-- ----------------------------------------------------------------------
create table if not exists pgque.retry_queue (
    ev_retry_after          timestamptz     not null,
    ev_queue                int4            not null,

    like pgque.event_template,

    constraint rq_pkey primary key (ev_owner, ev_id),
    constraint rq_queue_id_fkey foreign key (ev_queue)
                             references pgque.queue (queue_id)
);
alter table pgque.retry_queue alter column ev_owner set not null;
alter table pgque.retry_queue alter column ev_txid drop not null;
create index if not exists rq_retry_idx on pgque.retry_queue (ev_retry_after);

-- ======================================================================
-- Section 2: Internal functions (derived from PgQ)
-- Origin: pgq/functions/*.sql
--
-- PgQue transformations applied:
--   1. Schema rename: pgq → pgque
--   2. txid_* → pg_* function renames (PG14+ snapshot API)
--   3. pg_snapshot_xmin/xmax wrapped with ::text::bigint (xid8→bigint)
--   4. pg_current_xact_id() cast to ::text::bigint (xid8→bigint)
--   5. SECURITY DEFINER functions get SET search_path = pgque, pg_catalog, pg_temp
--   6. pgq_node/Londiste hooks removed from maint_operations
--   7. pg_notify() injected into ticker for LISTEN/NOTIFY wakeup
--   8. create_queue() rejects queue names > 57 bytes (pg_notify limit)
-- ======================================================================


create or replace function pgque.upgrade_schema()
returns int4 as $$
-- updates table structure if necessary
declare
    cnt int4 = 0;
begin

    -- pgque.subscription.sub_last_tick: NOT NULL -> NULL
    perform 1 from information_schema.columns
      where table_schema = 'pgque'
        and table_name = 'subscription'
        and column_name ='sub_last_tick'
        and is_nullable = 'NO';
    if found then
        alter table pgque.subscription
            alter column sub_last_tick
            drop not null;
        cnt := cnt + 1;
    end if;

    -- create roles
    perform 1 from pg_catalog.pg_roles where rolname = 'pgque_reader';
    if not found then
        create role pgque_reader;
        cnt := cnt + 1;
    end if;
    perform 1 from pg_catalog.pg_roles where rolname = 'pgque_writer';
    if not found then
        create role pgque_writer;
        cnt := cnt + 1;
    end if;
    perform 1 from pg_catalog.pg_roles where rolname = 'pgque_admin';
    if not found then
        create role pgque_admin;
        grant pgque_reader to pgque_admin;
        grant pgque_writer to pgque_admin;
        cnt := cnt + 1;
    end if;

    perform 1 from pg_attribute
        where attrelid = 'pgque.queue'::regclass
          and attname = 'queue_extra_maint';
    if not found then
        alter table pgque.queue add column queue_extra_maint text[];
    end if;

    return cnt;
end;
$$ language plpgsql;

create or replace function pgque.batch_event_sql(x_batch_id bigint)
returns text as $$
-- ----------------------------------------------------------------------
-- Function: pgque.batch_event_sql(1)
--      Creates SELECT statement that fetches events for this batch.
--
-- Parameters:
--      x_batch_id    - ID of a active batch.
--
-- Returns:
--      SQL statement.
-- ----------------------------------------------------------------------

-- ----------------------------------------------------------------------
-- Algorithm description:
--      Given 2 snapshots, sn1 and sn2 with sn1 having xmin1, xmax1
--      and sn2 having xmin2, xmax2 create expression that filters
--      right txid's from event table.
--
--      Simplest solution would be
--      > WHERE ev_txid >= xmin1 AND ev_txid <= xmax2
--      >   AND NOT pg_visible_in_snapshot(ev_txid, sn1)
--      >   AND pg_visible_in_snapshot(ev_txid, sn2)
--
--      The simple solution has a problem with long transactions (xmin1 very low).
--      All the batches that happen when the long tx is active will need
--      to scan all events in that range.  Here is 2 optimizations used:
--
--      1)  Use [xmax1..xmax2] for range scan.  That limits the range to
--      txids that actually happened between two snapshots.  For txids
--      in the range [xmin1..xmax1] look which ones were actually
--      committed between snapshots and search for them using exact
--      values using IN (..) list.
--
--      2) As most TX are short, there could be lot of them that were
--      just below xmax1, but were committed before xmax2.  So look
--      if there are ID's near xmax1 and lower the range to include
--      them, thus decresing size of IN (..) list.
-- ----------------------------------------------------------------------
declare
    rec             record;
    sql             text;
    tbl             text;
    arr             text;
    part            text;
    select_fields   text;
    retry_expr      text;
    batch           record;
begin
    select s.sub_last_tick, s.sub_next_tick, s.sub_id, s.sub_queue,
           pg_snapshot_xmax(last.tick_snapshot)::text::bigint as tx_start,
           pg_snapshot_xmax(cur.tick_snapshot)::text::bigint as tx_end,
           last.tick_snapshot as last_snapshot,
           cur.tick_snapshot as cur_snapshot
        into batch
        from pgque.subscription s, pgque.tick last, pgque.tick cur
        where s.sub_batch = x_batch_id
          and last.tick_queue = s.sub_queue
          and last.tick_id = s.sub_last_tick
          and cur.tick_queue = s.sub_queue
          and cur.tick_id = s.sub_next_tick;
    if not found then
        raise exception 'batch not found';
    end if;

    -- load older transactions
    arr := '';
    for rec in
        -- active tx-es in prev_snapshot that were committed in cur_snapshot
        select id1 from
            pg_snapshot_xip(batch.last_snapshot) id1 left join
            pg_snapshot_xip(batch.cur_snapshot) id2 on (id1 = id2)
        where id2 is null
        order by 1 desc
    loop
        -- try to avoid big IN expression, so try to include nearby
        -- tx'es into range
        if batch.tx_start - 100 <= rec.id1::text::bigint then
            batch.tx_start := rec.id1::text::bigint;
        else
            if arr = '' then
                arr := '''' || rec.id1::text || '''::xid8';
            else
                arr := arr || ',''' || rec.id1::text || '''::xid8';
            end if;
        end if;
    end loop;

    -- must match pgque.event_template
    select_fields := 'select ev_id, ev_time, ev_txid, ev_retry, ev_type,'
        || ' ev_data, ev_extra1, ev_extra2, ev_extra3, ev_extra4';
    retry_expr :=  ' and (ev_owner is null or ev_owner = '
        || batch.sub_id::text || ')';

    -- now generate query that goes over all potential tables
    sql := '';
    for rec in
        select xtbl from pgque.batch_event_tables(x_batch_id) xtbl
    loop
        tbl := pgque.quote_fqname(rec.xtbl);
        -- this gets newer queries that definitely are not in prev_snapshot
        part := select_fields
            || ' from pgque.tick cur, pgque.tick last, ' || tbl || ' ev '
            || ' where cur.tick_id = ' || batch.sub_next_tick::text
            || ' and cur.tick_queue = ' || batch.sub_queue::text
            || ' and last.tick_id = ' || batch.sub_last_tick::text
            || ' and last.tick_queue = ' || batch.sub_queue::text
            || ' and ev.ev_txid >= ''' || batch.tx_start::text || '''::xid8'
            || ' and ev.ev_txid <= ''' || batch.tx_end::text || '''::xid8'
            || ' and pg_visible_in_snapshot(ev.ev_txid, cur.tick_snapshot)'
            || ' and not pg_visible_in_snapshot(ev.ev_txid, last.tick_snapshot)'
            || retry_expr;
        -- now include older tx-es, that were ongoing
        -- at the time of prev_snapshot
        if arr <> '' then
            part := part || ' union all '
                || select_fields || ' from ' || tbl || ' ev '
                || ' where ev.ev_txid in (' || arr || ')'
                || retry_expr;
        end if;
        if sql = '' then
            sql := part;
        else
            sql := sql || ' union all ' || part;
        end if;
    end loop;
    if sql = '' then
        raise exception 'could not construct sql for batch %', x_batch_id;
    end if;
    return sql || ' order by 1';
end;
$$ language plpgsql;  -- no perms needed

create or replace function pgque.batch_event_tables(x_batch_id bigint)
returns setof text as $$
-- ----------------------------------------------------------------------
-- Function: pgque.batch_event_tables(1)
--
--     Returns set of table names where this batch events may reside.
--
-- Parameters:
--     x_batch_id    - ID of a active batch.
-- ----------------------------------------------------------------------
declare
    nr                    integer;
    tbl                   text;
    use_prev              integer;
    use_next              integer;
    batch                 record;
begin
    select
           pg_snapshot_xmin(last.tick_snapshot)::text::bigint as tx_min, -- absolute minimum
           pg_snapshot_xmax(cur.tick_snapshot)::text::bigint as tx_max, -- absolute maximum
           q.queue_data_pfx, q.queue_ntables,
           q.queue_cur_table, q.queue_switch_step1, q.queue_switch_step2
        into batch
        from pgque.tick last, pgque.tick cur, pgque.subscription s, pgque.queue q
        where cur.tick_id = s.sub_next_tick
          and cur.tick_queue = s.sub_queue
          and last.tick_id = s.sub_last_tick
          and last.tick_queue = s.sub_queue
          and s.sub_batch = x_batch_id
          and q.queue_id = s.sub_queue;
    if not found then
        raise exception 'Cannot find data for batch %', x_batch_id;
    end if;

    -- if its definitely not in one or other, look into both
    if batch.tx_max < batch.queue_switch_step1 then
        use_prev := 1;
        use_next := 0;
    elsif batch.queue_switch_step2 is not null
      and (batch.tx_min > batch.queue_switch_step2)
    then
        use_prev := 0;
        use_next := 1;
    else
        use_prev := 1;
        use_next := 1;
    end if;

    if use_prev then
        nr := batch.queue_cur_table - 1;
        if nr < 0 then
            nr := batch.queue_ntables - 1;
        end if;
        tbl := batch.queue_data_pfx || '_' || nr::text;
        return next tbl;
    end if;

    if use_next then
        tbl := batch.queue_data_pfx || '_' || batch.queue_cur_table::text;
        return next tbl;
    end if;

    return;
end;
$$ language plpgsql; -- no perms needed

create or replace function pgque.event_retry_raw(
    x_queue text,
    x_consumer text,
    x_retry_after timestamptz,
    x_ev_id bigint,
    x_ev_time timestamptz,
    x_ev_retry integer,
    x_ev_type text,
    x_ev_data text,
    x_ev_extra1 text,
    x_ev_extra2 text,
    x_ev_extra3 text,
    x_ev_extra4 text)
returns bigint as $$
-- ----------------------------------------------------------------------
-- Function: pgque.event_retry_raw(12)
--
--      Allows full control over what goes to retry queue.
--
-- Parameters:
--      x_queue         - name of the queue
--      x_consumer      - name of the consumer
--      x_retry_after   - when the event should be processed again
--      x_ev_id         - event id
--      x_ev_time       - creation time
--      x_ev_retry      - retry count
--      x_ev_type       - user data
--      x_ev_data       - user data
--      x_ev_extra1     - user data
--      x_ev_extra2     - user data
--      x_ev_extra3     - user data
--      x_ev_extra4     - user data
--
-- Returns:
--      Event ID.
-- ----------------------------------------------------------------------
declare
    q record;
    id bigint;
begin
    select sub_id, queue_event_seq, sub_queue into q
      from pgque.consumer, pgque.queue, pgque.subscription
     where queue_name = x_queue
       and co_name = x_consumer
       and sub_consumer = co_id
       and sub_queue = queue_id;
    if not found then
        raise exception 'consumer not registered';
    end if;

    id := x_ev_id;
    if id is null then
        id := nextval(q.queue_event_seq);
    end if;

    insert into pgque.retry_queue (ev_retry_after, ev_queue,
            ev_id, ev_time, ev_owner, ev_retry,
            ev_type, ev_data, ev_extra1, ev_extra2, ev_extra3, ev_extra4)
    values (x_retry_after, q.sub_queue,
            id, x_ev_time, q.sub_id, x_ev_retry,
            x_ev_type, x_ev_data, x_ev_extra1, x_ev_extra2,
            x_ev_extra3, x_ev_extra4);

    return id;
end;
$$ language plpgsql security definer set search_path = pgque, pg_catalog, pg_temp; -- PgQue transformation: pin search_path (SECURITY DEFINER hardening)

create or replace function pgque.find_tick_helper(
    in i_queue_id int4,
    in i_prev_tick_id int8,
    in i_prev_tick_time timestamptz,
    in i_prev_tick_seq int8,
    in i_min_count int8,
    in i_min_interval interval,
    out next_tick_id int8,
    out next_tick_time timestamptz,
    out next_tick_seq int8)
as $$
-- ----------------------------------------------------------------------
-- Function: pgque.find_tick_helper(6)
--
--      Helper function for pgque.next_batch_custom() to do extended tick search.
-- ----------------------------------------------------------------------
declare
    sure    boolean;
    can_set boolean;
    t       record;
    cnt     int8;
    ival    interval;
begin
    -- first, fetch last tick of the queue
    select tick_id, tick_time, tick_event_seq into t
        from pgque.tick
        where tick_queue = i_queue_id
          and tick_id > i_prev_tick_id
        order by tick_queue desc, tick_id desc
        limit 1;
    if not found then
        return;
    end if;
    
    -- check whether batch would end up within reasonable limits
    sure := true;
    can_set := false;
    if i_min_count is not null then
        cnt = t.tick_event_seq - i_prev_tick_seq;
        if cnt >= i_min_count then
            can_set := true;
        end if;
        if cnt > i_min_count * 2 then
            sure := false;
        end if;
    end if;
    if i_min_interval is not null then
        ival = t.tick_time - i_prev_tick_time;
        if ival >= i_min_interval then
            can_set := true;
        end if;
        if ival > i_min_interval * 2 then
            sure := false;
        end if;
    end if;

    -- if last tick too far away, do large scan
    if not sure then
        select tick_id, tick_time, tick_event_seq into t
            from pgque.tick
            where tick_queue = i_queue_id
              and tick_id > i_prev_tick_id
              and ((i_min_count is not null and (tick_event_seq - i_prev_tick_seq) >= i_min_count)
                  or
                   (i_min_interval is not null and (tick_time - i_prev_tick_time) >= i_min_interval))
            order by tick_queue asc, tick_id asc
            limit 1;
        can_set := true;
    end if;
    if can_set then
        next_tick_id := t.tick_id;
        next_tick_time := t.tick_time;
        next_tick_seq := t.tick_event_seq;
    end if;
    return;
end;
$$ language plpgsql stable;

create or replace function pgque.ticker(i_queue_name text, i_tick_id bigint, i_orig_timestamp timestamptz, i_event_seq bigint)
returns bigint as $$
-- ----------------------------------------------------------------------
-- Function: pgque.ticker(3)
--
--     External ticker: Insert a tick with a particular tick_id and timestamp.
--
-- Parameters:
--     i_queue_name     - Name of the queue
--     i_tick_id        - Id of new tick.
--
-- Returns:
--     Tick id.
-- ----------------------------------------------------------------------
begin
    insert into pgque.tick (tick_queue, tick_id, tick_time, tick_event_seq)
    select queue_id, i_tick_id, i_orig_timestamp, i_event_seq
        from pgque.queue
        where queue_name = i_queue_name
          and queue_external_ticker
          and not queue_ticker_paused;
    if not found then
        raise exception 'queue not found or ticker disabled: %', i_queue_name;
    end if;

    -- make sure seqs stay current
    perform pgque.seq_setval(queue_tick_seq, i_tick_id),
            pgque.seq_setval(queue_event_seq, i_event_seq)
        from pgque.queue
        where queue_name = i_queue_name;


    -- pgque: notify listeners after tick
    perform pg_notify('pgque_' || i_queue_name, i_tick_id::text); -- PgQue transformation: LISTEN/NOTIFY wakeup (not in original PgQ)
    return i_tick_id;
end;
$$ language plpgsql security definer set search_path = pgque, pg_catalog, pg_temp;


create or replace function pgque.ticker(i_queue_name text)
returns bigint as $$
-- ----------------------------------------------------------------------
-- Function: pgque.ticker(1)
--
--     Check if tick is needed for the queue and insert it.
--
--     For pgqadm usage.
--
-- Parameters:
--     i_queue_name     - Name of the queue
--
-- Returns:
--     Tick id or NULL if no tick was done.
-- ----------------------------------------------------------------------
declare
    res bigint;
    q record;
    state record;
    last2 record;
begin
    select queue_id, queue_tick_seq, queue_external_ticker,
            queue_ticker_max_count, queue_ticker_max_lag,
            queue_ticker_idle_period, queue_event_seq,
            pgque.seq_getval(queue_event_seq) as event_seq,
            queue_ticker_paused
        into q
        from pgque.queue where queue_name = i_queue_name;
    if not found then
        raise exception 'no such queue';
    end if;

    if q.queue_external_ticker then
        raise exception 'This queue has external tick source.';
    end if;

    if q.queue_ticker_paused then
        raise exception 'Ticker has been paused for this queue';
    end if;

    -- load state from last tick
    select now() - tick_time as lag,
           q.event_seq - tick_event_seq as new_events,
           tick_id, tick_time, tick_event_seq,
           pg_snapshot_xmax(tick_snapshot)::text::bigint as sxmax,
           pg_snapshot_xmin(tick_snapshot)::text::bigint as sxmin
        into state
        from pgque.tick
        where tick_queue = q.queue_id
        order by tick_queue desc, tick_id desc
        limit 1;

    if found then
        if state.sxmin > pg_current_xact_id()::text::bigint then
            raise exception 'Invalid PgQ state: old xmin=%, old xmax=%, cur txid=%',
                            state.sxmin, state.sxmax, pg_current_xact_id()::text::bigint;
        end if;
        if state.new_events < 0 then
            raise warning 'Negative new_events?  old=% cur=%', state.tick_event_seq, q.event_seq;
        end if;
        if state.sxmax > pg_current_xact_id()::text::bigint then
            raise warning 'Dubious PgQ state: old xmax=%, cur txid=%', state.sxmax, pg_current_xact_id()::text::bigint;
        end if;

        if state.new_events > 0 then
            -- there are new events, should we wait a bit?
            if state.new_events < q.queue_ticker_max_count
                and state.lag < q.queue_ticker_max_lag
            then
                return NULL;
            end if;
        else
            -- no new events, should we apply idle period?
            -- check previous event from the last one.
            select state.tick_time - tick_time as lag
                into last2
                from pgque.tick
                where tick_queue = q.queue_id
                    and tick_id < state.tick_id
                order by tick_queue desc, tick_id desc
                limit 1;
            if found then
                -- gradually decrease the tick frequency
                if (state.lag < q.queue_ticker_max_lag / 2)
                    or
                   (state.lag < last2.lag * 2
                    and state.lag < q.queue_ticker_idle_period)
                then
                    return NULL;
                end if;
            end if;
        end if;
    end if;

    insert into pgque.tick (tick_queue, tick_id, tick_event_seq)
        values (q.queue_id, nextval(q.queue_tick_seq), q.event_seq);


    -- pgque: notify listeners after tick
    perform pg_notify('pgque_' || i_queue_name, currval(q.queue_tick_seq)::text); -- PgQue transformation: LISTEN/NOTIFY wakeup (not in original PgQ)
    return currval(q.queue_tick_seq);
end;
$$ language plpgsql security definer set search_path = pgque, pg_catalog, pg_temp;

create or replace function pgque.ticker() returns bigint as $$
-- ----------------------------------------------------------------------
-- Function: pgque.ticker(0)
--
--     Creates ticks for all unpaused queues which dont have external ticker.
--
-- Returns:
--     Number of queues that were processed.
-- ----------------------------------------------------------------------
declare
    res bigint;
    q record;
begin
    res := 0;
    for q in
        select queue_name from pgque.queue
            where not queue_external_ticker
                  and not queue_ticker_paused
            order by queue_name
    loop
        if pgque.ticker(q.queue_name) > 0 then
            res := res + 1;
        end if;
    end loop;
    return res;
end;
$$ language plpgsql security definer set search_path = pgque, pg_catalog, pg_temp;

create or replace function pgque.maint_retry_events()
returns integer as $$
-- ----------------------------------------------------------------------
-- Function: pgque.maint_retry_events(0)
--
--      Moves retry events back to main queue.
--
--      It moves small amount at a time.  It should be called
--      until it returns 0
--
-- Returns:
--      Number of events processed.
-- ----------------------------------------------------------------------
declare
    cnt    integer;
    rec    record;
begin
    cnt := 0;

    -- allow only single event mover at a time, without affecting inserts
    lock table pgque.retry_queue in share update exclusive mode;

    for rec in
        select queue_name,
               ev_id, ev_time, ev_owner, ev_retry, ev_type, ev_data,
               ev_extra1, ev_extra2, ev_extra3, ev_extra4
          from pgque.retry_queue, pgque.queue
         where ev_retry_after <= current_timestamp
           and queue_id = ev_queue and not queue_disable_insert
         order by ev_retry_after
         limit 10
    loop
        cnt := cnt + 1;
        perform pgque.insert_event_raw(rec.queue_name,
                    rec.ev_id, rec.ev_time, rec.ev_owner, rec.ev_retry,
                    rec.ev_type, rec.ev_data, rec.ev_extra1, rec.ev_extra2,
                    rec.ev_extra3, rec.ev_extra4);
        delete from pgque.retry_queue
         where ev_owner = rec.ev_owner
           and ev_id = rec.ev_id;
    end loop;
    return cnt;
end;
$$ language plpgsql; -- need admin access

create or replace function pgque.maint_rotate_tables_step1(i_queue_name text)
returns integer as $$
-- ----------------------------------------------------------------------
-- Function: pgque.maint_rotate_tables_step1(1)
--
--      Rotate tables for one queue.
--
-- Parameters:
--      i_queue_name        - Name of the queue
--
-- Returns:
--      0
-- ----------------------------------------------------------------------
declare
    badcnt          integer;
    cf              record;
    nr              integer;
    tbl             text;
    lowest_tick_id  int8;
    lowest_xmin     int8;
begin
    -- check if needed and load record
    select * from pgque.queue into cf
        where queue_name = i_queue_name
          and queue_rotation_period is not null
          and queue_switch_step2 is not null
          and queue_switch_time + queue_rotation_period < current_timestamp
        for update;
    if not found then
        return 0;
    end if;

    -- if DB is in invalid state, stop
    if pg_current_xact_id()::text::bigint < cf.queue_switch_step1 then
        raise exception 'queue % maint failure: step1=%, current=%',
                i_queue_name, cf.queue_switch_step1, pg_current_xact_id()::text::bigint;
    end if;

    -- find lowest tick for that queue
    select min(sub_last_tick) into lowest_tick_id
      from pgque.subscription
     where sub_queue = cf.queue_id;

    -- if some consumer exists
    if lowest_tick_id is not null then
        -- is the slowest one still on previous table?
        select pg_snapshot_xmin(tick_snapshot)::text::bigint into lowest_xmin
          from pgque.tick
         where tick_queue = cf.queue_id
           and tick_id = lowest_tick_id;
        if not found then
            raise exception 'queue % maint failure: tick % not found', i_queue_name, lowest_tick_id;
        end if;
        if lowest_xmin <= cf.queue_switch_step2 then
            return 0; -- skip rotation then
        end if;
    end if;

    -- nobody on previous table, we can rotate
    
    -- calc next table number and name
    nr := cf.queue_cur_table + 1;
    if nr = cf.queue_ntables then
        nr := 0;
    end if;
    tbl := cf.queue_data_pfx || '_' || nr::text;

    -- there may be long lock on the table from pg_dump,
    -- detect it and skip rotate then
    begin
        execute 'lock table ' || pgque.quote_fqname(tbl) || ' nowait';
        execute 'truncate ' || pgque.quote_fqname(tbl);
    exception
        when lock_not_available then
            -- cannot truncate, skipping rotate
            return 0;
    end;

    -- remember the moment
    update pgque.queue
        set queue_cur_table = nr,
            queue_switch_time = current_timestamp,
            queue_switch_step1 = pg_current_xact_id()::text::bigint,
            queue_switch_step2 = NULL
        where queue_id = cf.queue_id;

    -- Clean ticks by using step2 txid from previous rotation.
    -- That should keep all ticks for all batches that are completely
    -- in old table.  This keeps them for longer than needed, but:
    -- 1. we want the pgque.tick table to be big, to avoid Postgres
    --    accitentally switching to seqscans on that.
    -- 2. that way we guarantee to consumers that they an be moved
    --    back on the queue at least for one rotation_period.
    --    (may help in disaster recovery)
    delete from pgque.tick
        where tick_queue = cf.queue_id
          and pg_snapshot_xmin(tick_snapshot)::text::bigint < cf.queue_switch_step2;

    return 0;
end;
$$ language plpgsql; -- need admin access


create or replace function pgque.maint_rotate_tables_step2()
returns integer as $$
-- ----------------------------------------------------------------------
-- Function: pgque.maint_rotate_tables_step2(0)
--
--      Stores the txid when the rotation was visible.  It should be
--      called in separate transaction than pgque.maint_rotate_tables_step1()
-- ----------------------------------------------------------------------
begin
    update pgque.queue
       set queue_switch_step2 = pg_current_xact_id()::text::bigint
     where queue_switch_step2 is null;
    return 0;
end;
$$ language plpgsql; -- need admin access

create or replace function pgque.maint_tables_to_vacuum()
returns setof text as $$
-- ----------------------------------------------------------------------
-- Function: pgque.maint_tables_to_vacuum(0)
--
--      Returns list of tablenames that need frequent vacuuming.
--
--      The goal is to avoid hardcoding them into maintenance process.
--
-- Returns:
--      List of table names.
-- ----------------------------------------------------------------------
declare
    scm text;
    tbl text;
    fqname text;
begin
    -- assume autovacuum handles them fine
    if current_setting('autovacuum') = 'on' then
        return;
    end if;

    for scm, tbl in values
        ('pgque', 'subscription'),
        ('pgque', 'consumer'),
        ('pgque', 'queue'),
        ('pgque', 'tick'),
        ('pgque', 'retry_queue'),
        ('pgq_ext', 'completed_tick'),
        ('pgq_ext', 'completed_batch'),
        ('pgq_ext', 'completed_event'),
        ('pgq_ext', 'partial_batch'),
        --('pgq_node', 'node_location'),
        --('pgq_node', 'node_info'),
        ('pgq_node', 'local_state'),
        --('pgq_node', 'subscriber_info'),
        --('londiste', 'table_info'),
        ('londiste', 'seq_info'),
        --('londiste', 'applied_execute'),
        --('londiste', 'pending_fkeys'),
        ('txid', 'epoch'),
        ('londiste', 'completed')
    loop
        select n.nspname || '.' || t.relname into fqname
            from pg_class t, pg_namespace n
            where n.oid = t.relnamespace
                and n.nspname = scm
                and t.relname = tbl;
        if found then
            return next fqname;
        end if;
    end loop;
    return;
end;
$$ language plpgsql;

create or replace function pgque.maint_operations(out func_name text, out func_arg text)
returns setof record as $$
-- ----------------------------------------------------------------------
-- Function: pgque.maint_operations(0)
--
--      Returns list of functions to call for maintenance.
--
--      The goal is to avoid hardcoding them into maintenance process.
--
-- Function signature:
--      Function should take either 1 or 0 arguments and return 1 if it wants
--      to be called immediately again, 0 if not.
--
-- Returns:
--      func_name   - Function to call
--      func_arg    - Optional argument to function (queue name)
-- ----------------------------------------------------------------------
declare
    ops text[];
    nrot int4;
begin
    -- rotate step 1
    nrot := 0;
    func_name := 'pgque.maint_rotate_tables_step1';
    for func_arg in
        select queue_name from pgque.queue
            where queue_rotation_period is not null
                and queue_switch_step2 is not null
                and queue_switch_time + queue_rotation_period < current_timestamp
            order by 1
    loop
        nrot := nrot + 1;
        return next;
    end loop;

    -- rotate step 2
    if nrot = 0 then
        select count(1) from pgque.queue
            where queue_rotation_period is not null
                and queue_switch_step2 is null
            into nrot;
    end if;
    if nrot > 0 then
        func_name := 'pgque.maint_rotate_tables_step2';
        func_arg := NULL;
        return next;
    end if;

    -- check if extra field exists
    perform 1 from pg_attribute
      where attrelid = 'pgque.queue'::regclass
        and attname = 'queue_extra_maint';
    if found then
        -- add extra ops
        for func_arg, ops in
            select q.queue_name, queue_extra_maint from pgque.queue q
             where queue_extra_maint is not null
             order by 1
        loop
            for i in array_lower(ops, 1) .. array_upper(ops, 1)
            loop
                func_name = ops[i];
                return next;
            end loop;
        end loop;
    end if;

    -- vacuum tables
    func_name := 'vacuum';
    for func_arg in
        select * from pgque.maint_tables_to_vacuum()
    loop
        return next;
    end loop;

    return;
end;
$$ language plpgsql;

create or replace function pgque.grant_perms(x_queue_name text)
returns integer as $$
-- ----------------------------------------------------------------------
-- Function: pgque.grant_perms(1)
--
--      Make event tables readable by public.
--
-- Parameters:
--      x_queue_name        - Name of the queue.
--
-- Returns:
--      nothing
-- ----------------------------------------------------------------------
declare
    q           record;
    i           integer;
    pos         integer;
    tbl_perms   text;
    seq_perms   text;
    dst_schema  text;
    dst_table   text;
    part_table  text;
begin
    select * from pgque.queue into q
        where queue_name = x_queue_name;
    if not found then
        raise exception 'Queue not found';
    end if;

    -- split data table name to components
    pos := position('.' in q.queue_data_pfx);
    if pos > 0 then
        dst_schema := substring(q.queue_data_pfx for pos - 1);
        dst_table := substring(q.queue_data_pfx from pos + 1);
    else
        dst_schema := 'public';
        dst_table := q.queue_data_pfx;
    end if;

    -- tick seq, normal users don't need to modify it
    execute 'grant select on ' || pgque.quote_fqname(q.queue_tick_seq) || ' to public';

    -- event seq
    execute 'grant select on ' || pgque.quote_fqname(q.queue_event_seq) || ' to public';
    execute 'grant usage on ' || pgque.quote_fqname(q.queue_event_seq) || ' to pgque_admin';

    -- set grants on parent table
    perform pgque._grant_perms_from('pgque', 'event_template', dst_schema, dst_table);

    -- set grants on real event tables
    for i in 0 .. q.queue_ntables - 1 loop
        part_table := dst_table  || '_' || i::text;
        perform pgque._grant_perms_from('pgque', 'event_template', dst_schema, part_table);
    end loop;

    return 1;
end;
$$ language plpgsql security definer set search_path = pgque, pg_catalog, pg_temp;


create or replace function pgque._grant_perms_from(src_schema text, src_table text, dst_schema text, dst_table text)
returns integer as $$
-- ----------------------------------------------------------------------
-- Function: pgque.grant_perms_from(1)
--
--      Copy grants from one table to another.
--      Workaround for missing GRANTS option for CREATE TABLE LIKE.
-- ----------------------------------------------------------------------
declare
    fq_table text;
    sql text;
    g record;
    q_grantee text;
begin
    fq_table := quote_ident(dst_schema) || '.' || quote_ident(dst_table);

    for g in
        select grantor, grantee, privilege_type, is_grantable
            from information_schema.table_privileges
            where table_schema = src_schema
                and table_name = src_table
    loop
        if g.grantee = 'PUBLIC' then
            q_grantee = 'public';
        else
            q_grantee = quote_ident(g.grantee);
        end if;
        sql := 'grant ' || g.privilege_type || ' on ' || fq_table
            || ' to ' || q_grantee;
        if g.is_grantable = 'YES' then
            sql := sql || ' with grant option';
        end if;
        execute sql;
    end loop;

    return 1;
end;
$$ language plpgsql strict;

create or replace function pgque.tune_storage(i_queue_name text)
returns integer as $$
-- ----------------------------------------------------------------------
-- Function: pgque.tune_storage(1)
--
--      Tunes storage settings for queue data tables
-- ----------------------------------------------------------------------
declare
    tbl  text;
    tbloid oid;
    q record;
    i int4;
    sql text;
    pgver int4;
begin
    pgver := current_setting('server_version_num');

    select * into q
      from pgque.queue where queue_name = i_queue_name;
    if not found then
        return 0;
    end if;

    for i in 0 .. (q.queue_ntables - 1) loop
        tbl := q.queue_data_pfx || '_' || i::text;

        -- set fillfactor
        sql := 'alter table ' || tbl || ' set (fillfactor = 100';

        -- autovacuum for 8.4+
        if pgver >= 80400 then
            sql := sql || ', autovacuum_enabled=off, toast.autovacuum_enabled =off';
        end if;
        sql := sql || ')';
        execute sql;

        -- autovacuum for 8.3
        if pgver < 80400 then
            tbloid := tbl::regclass::oid;
            delete from pg_catalog.pg_autovacuum where vacrelid = tbloid;
            insert into pg_catalog.pg_autovacuum values (tbloid, false, -1,-1,-1,-1,-1,-1,-1,-1);
        end if;
    end loop;

    return 1;
end;
$$ language plpgsql strict;



create or replace function pgque.force_tick(i_queue_name text)
returns bigint as $$
-- ----------------------------------------------------------------------
-- Function: pgque.force_tick(2)
--
--      Simulate lots of events happening to force ticker to tick.
--
--      Should be called in loop, with some delay until last tick
--      changes or too much time is passed.
--
--      Such function is needed because paraller calls of pgque.ticker() are
--      dangerous, and cannot be protected with locks as snapshot
--      is taken before locking.
--
-- Parameters:
--      i_queue_name     - Name of the queue
--
-- Returns:
--      Currently last tick id.
-- ----------------------------------------------------------------------
declare
    q  record;
    t  record;
begin
    -- bump seq and get queue id
    select queue_id,
           setval(queue_event_seq, nextval(queue_event_seq)
                                   + queue_ticker_max_count * 2 + 1000) as tmp
      into q from pgque.queue
     where queue_name = i_queue_name
       and not queue_external_ticker
       and not queue_ticker_paused;

    --if not found then
    --    raise notice 'queue not found or ticks not allowed';
    --end if;

    -- return last tick id
    select tick_id into t
      from pgque.tick, pgque.queue
     where tick_queue = queue_id and queue_name = i_queue_name
     order by tick_queue desc, tick_id desc limit 1;

    return t.tick_id;
end;
$$ language plpgsql security definer set search_path = pgque, pg_catalog, pg_temp;


create or replace function pgque.seq_getval(i_seq_name text)
returns bigint as $$
-- ----------------------------------------------------------------------
-- Function: pgque.seq_getval(1)
--
--      Read current last_val from seq, without affecting it.
--
-- Parameters:
--      i_seq_name     - Name of the sequence
--
-- Returns:
--      last value.
-- ----------------------------------------------------------------------
declare
    res     int8;
    fqname  text;
    pos     integer;
    s       text;
    n       text;
begin
    pos := position('.' in i_seq_name);
    if pos > 0 then
        s := substring(i_seq_name for pos - 1);
        n := substring(i_seq_name from pos + 1);
    else
        s := 'public';
        n := i_seq_name;
    end if;
    fqname := quote_ident(s) || '.' || quote_ident(n);

    execute 'select last_value from ' || fqname into res;
    return res;
end;
$$ language plpgsql strict;

create or replace function pgque.seq_setval(i_seq_name text, i_new_value int8)
returns bigint as $$
-- ----------------------------------------------------------------------
-- Function: pgque.seq_setval(2)
--
--      Like setval() but does not allow going back.
--
-- Parameters:
--      i_seq_name      - Name of the sequence
--      i_new_value     - new value
--
-- Returns:
--      current last value.
-- ----------------------------------------------------------------------
declare
    res     int8;
    fqname  text;
begin
    fqname := pgque.quote_fqname(i_seq_name);

    res := pgque.seq_getval(i_seq_name);
    if res < i_new_value then
        perform setval(fqname, i_new_value);
        return i_new_value;
    end if;
    return res;
end;
$$ language plpgsql strict;


create or replace function pgque.quote_fqname(i_name text)
returns text as $$
-- ----------------------------------------------------------------------
-- Function: pgque.quote_fqname(1)
--
--      Quete fully-qualified object name for SQL.
--
--      First dot is taken as schema separator.
--
--      If schema is missing, 'public' is assumed.
--
-- Parameters:
--      i_name  - fully qualified object name.
--
-- Returns:
--      Quoted name.
-- ----------------------------------------------------------------------
declare
    res     text;
    pos     integer;
    s       text;
    n       text;
begin
    pos := position('.' in i_name);
    if pos > 0 then
        s := substring(i_name for pos - 1);
        n := substring(i_name from pos + 1);
    else
        s := 'public';
        n := i_name;
    end if;
    return quote_ident(s) || '.' || quote_ident(n);
end;
$$ language plpgsql strict immutable;

create or replace function pgque.create_queue(i_queue_name text)
returns integer as $$
-- ----------------------------------------------------------------------
-- Function: pgque.create_queue(1)
--
--      Creates new queue with given name.
--
-- Returns:
--      0 - queue already exists
--      1 - queue created
-- Calls:
--      pgque.grant_perms(i_queue_name);
--      pgque.ticker(i_queue_name);
--      pgque.tune_storage(i_queue_name);
-- Tables directly manipulated:
--      insert - pgque.queue
--      create - pgque.event_N () inherits (pgque.event_template)
--      create - pgque.event_N_0 .. pgque.event_N_M () inherits (pgque.event_N)
-- ----------------------------------------------------------------------
declare
    tblpfx   text;
    tblname  text;
    idxpfx   text;
    idxname  text;
    sql      text;
    id       integer;
    tick_seq text;
    ev_seq text;
    n_tables integer;
begin
    if i_queue_name is null then
        raise exception 'Invalid NULL value';
    end if;

    -- pg_notify channel names are limited to 63 bytes by PostgreSQL.
    -- PgQue prefixes them with 'pgque_' (6 bytes), leaving 57 bytes for
    -- the queue name.  Reject names that would overflow the channel name
    -- before any state is written, so callers get a clear error.
    if octet_length(i_queue_name) > 57 then
        raise exception 'queue name too long: % bytes (max 57). '
            'pg_notify channel ''pgque_<queue_name>'' must fit in 63 bytes.',
            octet_length(i_queue_name);
    end if;

    -- check if exists
    perform 1 from pgque.queue where queue_name = i_queue_name;
    if found then
        return 0;
    end if;

    -- insert event
    id := nextval('pgque.queue_queue_id_seq');
    tblpfx := 'pgque.event_' || id::text;
    idxpfx := 'event_' || id::text;
    tick_seq := 'pgque.event_' || id::text || '_tick_seq';
    ev_seq := 'pgque.event_' || id::text || '_id_seq';
    insert into pgque.queue (queue_id, queue_name,
            queue_data_pfx, queue_event_seq, queue_tick_seq)
        values (id, i_queue_name, tblpfx, ev_seq, tick_seq);

    select queue_ntables into n_tables from pgque.queue
        where queue_id = id;

    -- create seqs
    execute 'CREATE SEQUENCE ' || pgque.quote_fqname(tick_seq);
    execute 'CREATE SEQUENCE ' || pgque.quote_fqname(ev_seq);

    -- create data tables
    execute 'CREATE TABLE ' || pgque.quote_fqname(tblpfx) || ' () '
            || ' INHERITS (pgque.event_template)';
    for i in 0 .. (n_tables - 1) loop
        tblname := tblpfx || '_' || i::text;
        idxname := idxpfx || '_' || i::text || '_txid_idx';
        execute 'CREATE TABLE ' || pgque.quote_fqname(tblname) || ' () '
                || ' INHERITS (' || pgque.quote_fqname(tblpfx) || ')';
        execute 'ALTER TABLE ' || pgque.quote_fqname(tblname) || ' ALTER COLUMN ev_id '
                || ' SET DEFAULT nextval(' || quote_literal(ev_seq) || ')';
        execute 'create index ' || quote_ident(idxname) || ' on '
                || pgque.quote_fqname(tblname) || ' (ev_txid)';
    end loop;

    perform pgque.grant_perms(i_queue_name);

    perform pgque.ticker(i_queue_name);

    perform pgque.tune_storage(i_queue_name);

    return 1;
end;
$$ language plpgsql security definer set search_path = pgque, pg_catalog, pg_temp;

create or replace function pgque.drop_queue(x_queue_name text, x_force bool)
returns integer as $$
-- ----------------------------------------------------------------------
-- Function: pgque.drop_queue(2)
--
--     Drop queue and all associated tables.
--
-- Parameters:
--      x_queue_name    - queue name
--      x_force         - ignore (drop) existing consumers
-- Returns:
--      1 - success
-- Calls:
--      pgque.unregister_consumer(queue_name, consumer_name)
--      perform pgque.ticker(i_queue_name);
--      perform pgque.tune_storage(i_queue_name);
-- Tables directly manipulated:
--      delete - pgque.queue
--      drop - pgque.event_N (), pgque.event_N_0 .. pgque.event_N_M 
-- ----------------------------------------------------------------------
declare
    tblname  text;
    q record;
    num integer;
begin
    -- check if exists
    select * into q from pgque.queue
        where queue_name = x_queue_name
        for update;
    if not found then
        raise exception 'No such event queue';
    end if;

    if x_force then
        perform pgque.unregister_consumer(queue_name, consumer_name)
           from pgque.get_consumer_info(x_queue_name);
    else
        -- check if no consumers
        select count(*) into num from pgque.subscription
            where sub_queue = q.queue_id;
        if num > 0 then
            raise exception 'cannot drop queue, consumers still attached';
        end if;
    end if;

    -- drop data tables
    for i in 0 .. (q.queue_ntables - 1) loop
        tblname := q.queue_data_pfx || '_' || i::text;
        execute 'DROP TABLE ' || pgque.quote_fqname(tblname);
    end loop;
    execute 'DROP TABLE ' || pgque.quote_fqname(q.queue_data_pfx);

    -- delete ticks
    delete from pgque.tick where tick_queue = q.queue_id;

    -- drop seqs
    -- FIXME: any checks needed here?
    execute 'DROP SEQUENCE ' || pgque.quote_fqname(q.queue_tick_seq);
    execute 'DROP SEQUENCE ' || pgque.quote_fqname(q.queue_event_seq);

    -- delete event
    delete from pgque.queue
        where queue_name = x_queue_name;

    return 1;
end;
$$ language plpgsql security definer set search_path = pgque, pg_catalog, pg_temp;

create or replace function pgque.drop_queue(x_queue_name text)
returns integer as $$
-- ----------------------------------------------------------------------
-- Function: pgque.drop_queue(1)
--
--     Drop queue and all associated tables.
--     No consumers must be listening on the queue.
--
-- ----------------------------------------------------------------------
begin
    return pgque.drop_queue(x_queue_name, false);
end;
$$ language plpgsql strict;


create or replace function pgque.set_queue_config(
    x_queue_name    text,
    x_param_name    text,
    x_param_value   text)
returns integer as $$
-- ----------------------------------------------------------------------
-- Function: pgque.set_queue_config(3)
--
--
--     Set configuration for specified queue.
--
-- Parameters:
--      x_queue_name    - Name of the queue to configure.
--      x_param_name    - Configuration parameter name.
--      x_param_value   - Configuration parameter value.
--  
-- Returns:
--     0 if event was already in queue, 1 otherwise.
-- Calls:
--      None
-- Tables directly manipulated:
--      update - pgque.queue
-- ----------------------------------------------------------------------
declare
    v_param_name    text;
begin
    -- discard NULL input
    if x_queue_name is null or x_param_name is null then
        raise exception 'Invalid NULL value';
    end if;

    -- check if queue exists
    perform 1 from pgque.queue where queue_name = x_queue_name;
    if not found then
        raise exception 'No such event queue';
    end if;

    -- check if valid parameter name
    v_param_name := 'queue_' || x_param_name;
    if v_param_name not in (
        'queue_ticker_max_count',
        'queue_ticker_max_lag',
        'queue_ticker_idle_period',
        'queue_ticker_paused',
        'queue_rotation_period',
        'queue_external_ticker')
    then
        raise exception 'cannot change parameter "%s"', x_param_name;
    end if;

    execute 'update pgque.queue set ' 
        || v_param_name || ' = ' || quote_literal(x_param_value)
        || ' where queue_name = ' || quote_literal(x_queue_name);

    return 1;
end;
$$ language plpgsql security definer set search_path = pgque, pg_catalog, pg_temp;

create or replace function pgque.insert_event(queue_name text, ev_type text, ev_data text)
returns bigint as $$
-- ----------------------------------------------------------------------
-- Function: pgque.insert_event(3)
--
--      Insert a event into queue.
--
-- Parameters:
--      queue_name      - Name of the queue
--      ev_type         - User-specified type for the event
--      ev_data         - User data for the event
--
-- Returns:
--      Event ID
-- Calls:
--      pgque.insert_event(7)
-- ----------------------------------------------------------------------
begin
    return pgque.insert_event(queue_name, ev_type, ev_data, null, null, null, null);
end;
$$ language plpgsql;



create or replace function pgque.insert_event(
    queue_name text, ev_type text, ev_data text,
    ev_extra1 text, ev_extra2 text, ev_extra3 text, ev_extra4 text)
returns bigint as $$
-- ----------------------------------------------------------------------
-- Function: pgque.insert_event(7)
--
--      Insert a event into queue with all the extra fields.
--
-- Parameters:
--      queue_name      - Name of the queue
--      ev_type         - User-specified type for the event
--      ev_data         - User data for the event
--      ev_extra1       - Extra data field for the event
--      ev_extra2       - Extra data field for the event
--      ev_extra3       - Extra data field for the event
--      ev_extra4       - Extra data field for the event
--
-- Returns:
--      Event ID
-- Calls:
--      pgque.insert_event_raw(11)
-- Tables directly manipulated:
--      insert - pgque.insert_event_raw(11), a C function, inserts into current event_N_M table
-- ----------------------------------------------------------------------
begin
    return pgque.insert_event_raw(queue_name, null, now(), null, null,
            ev_type, ev_data, ev_extra1, ev_extra2, ev_extra3, ev_extra4);
end;
$$ language plpgsql security definer set search_path = pgque, pg_catalog, pg_temp;

create or replace function pgque.current_event_table(x_queue_name text)
returns text as $$
-- ----------------------------------------------------------------------
-- Function: pgque.current_event_table(1)
--
--      Return active event table for particular queue.
--      Event can be added to it without going via functions,
--      e.g. by COPY.
--
--      If queue is disabled and GUC session_replication_role <> 'replica'
--      then raises exception.
--
--      or expressed in a different way - an even table of a disabled queue
--      is returned only on replica
--
-- Note:
--      The result is valid only during current transaction.
--
-- Permissions:
--      Actual insertion requires superuser access.
--
-- Parameters:
--      x_queue_name    - Queue name.
-- ----------------------------------------------------------------------
declare
    res text;
    disabled boolean;
begin
    select queue_data_pfx || '_' || queue_cur_table::text,
           queue_disable_insert
        into res, disabled
        from pgque.queue where queue_name = x_queue_name;
    if not found then
        raise exception 'Event queue not found';
    end if;
    if disabled then
        if current_setting('session_replication_role') <> 'replica' then
            raise exception 'Writing to queue disabled';
        end if;
    end if;
    return res;
end;
$$ language plpgsql; -- no perms needed

create or replace function pgque.register_consumer(
    x_queue_name text,
    x_consumer_id text)
returns integer as $$
-- ----------------------------------------------------------------------
-- Function: pgque.register_consumer(2)
--
--      Subscribe consumer on a queue.
--
--      From this moment forward, consumer will see all events in the queue.
--
-- Parameters:
--      x_queue_name        - Name of queue
--      x_consumer_name     - Name of consumer
--
-- Returns:
--      0  - if already registered
--      1  - if new registration
-- Calls:
--      pgque.register_consumer_at(3)
-- Tables directly manipulated:
--      None
-- ----------------------------------------------------------------------
begin
    return pgque.register_consumer_at(x_queue_name, x_consumer_id, NULL);
end;
$$ language plpgsql security definer set search_path = pgque, pg_catalog, pg_temp;


create or replace function pgque.register_consumer_at(
    x_queue_name text,
    x_consumer_name text,
    x_tick_pos bigint)
returns integer as $$
-- ----------------------------------------------------------------------
-- Function: pgque.register_consumer_at(3)
--
--      Extended registration, allows to specify tick_id.
--
-- Note:
--      For usage in special situations.
--
-- Parameters:
--      x_queue_name        - Name of a queue
--      x_consumer_name     - Name of consumer
--      x_tick_pos          - Tick ID
--
-- Returns:
--      0/1 whether consumer has already registered.
-- Calls:
--      None
-- Tables directly manipulated:
--      update/insert - pgque.subscription
-- ----------------------------------------------------------------------
declare
    tmp         text;
    last_tick   bigint;
    x_queue_id  integer;
    x_consumer_id integer;
    queue integer;
    sub record;
begin
    select queue_id into x_queue_id from pgque.queue
        where queue_name = x_queue_name;
    if not found then
        raise exception 'Event queue not created yet';
    end if;

    /*
     * NO KEY UPDATE serializes registrations without conflicting with
     * subscription FK checks. The upsert/re-read path serializes
     * concurrent creation when there is no row to lock.
     */
    select co_id into x_consumer_id from pgque.consumer
        where co_name = x_consumer_name
        for no key update;
    if not found then
        insert into pgque.consumer (co_name) values (x_consumer_name)
            on conflict (co_name) do nothing;
        select co_id into x_consumer_id from pgque.consumer
            where co_name = x_consumer_name
            for no key update;
        if not found then
            raise exception 'pgque.register_consumer_at: failed to create consumer %', x_consumer_name;
        end if;
    end if;

    -- if particular tick was requested, check if it exists
    if x_tick_pos is not null then
        perform 1 from pgque.tick
            where tick_queue = x_queue_id
              and tick_id = x_tick_pos;
        if not found then
            raise exception 'cannot reposition, tick not found: %', x_tick_pos;
        end if;
    end if;

    -- check if already registered
    select sub_last_tick, sub_batch into sub
        from pgque.subscription
        where sub_consumer = x_consumer_id
          and sub_queue  = x_queue_id;
    if found then
        if x_tick_pos is not null then
            -- if requested, update tick pos and drop partial batch
            update pgque.subscription
                set sub_last_tick = x_tick_pos,
                    sub_batch = null,
                    sub_next_tick = null,
                    sub_active = now()
                where sub_consumer = x_consumer_id
                  and sub_queue = x_queue_id;
        end if;
        -- already registered
        return 0;
    end if;

    --  new registration
    if x_tick_pos is null then
        -- start from current tick
        select tick_id into last_tick from pgque.tick
            where tick_queue = x_queue_id
            order by tick_queue desc, tick_id desc
            limit 1;
        if not found then
            raise exception 'No ticks for this queue.  Please run ticker on database.';
        end if;
    else
        last_tick := x_tick_pos;
    end if;

    -- register
    insert into pgque.subscription (sub_queue, sub_consumer, sub_last_tick)
        values (x_queue_id, x_consumer_id, last_tick);
    return 1;
end;
$$ language plpgsql security definer set search_path = pgque, pg_catalog, pg_temp;


create or replace function pgque.unregister_consumer(
    x_queue_name text,
    x_consumer_name text)
returns integer as $$
-- ----------------------------------------------------------------------
-- Function: pgque.unregister_consumer(2)
--
--      Unsubscribe consumer from the queue.
--      Also consumer's retry events are deleted.
--
-- Parameters:
--      x_queue_name        - Name of the queue
--      x_consumer_name     - Name of the consumer
--
-- Returns:
--      number of (sub)consumers unregistered
-- Calls:
--      None
-- Tables directly manipulated:
--      delete - pgque.retry_queue
--      delete - pgque.subscription
-- ----------------------------------------------------------------------
declare
    x_sub_id integer;
    _sub_id_cnt integer;
    _consumer_id integer;
    _is_subconsumer boolean;
begin
    select s.sub_id, c.co_id,
           -- subconsumers can only have both null or both not null - main consumer for subconsumers has only one not null
           (s.sub_last_tick IS NULL AND s.sub_next_tick IS NULL) OR (s.sub_last_tick IS NOT NULL AND s.sub_next_tick IS NOT NULL)
      into x_sub_id, _consumer_id, _is_subconsumer
      from pgque.subscription s, pgque.consumer c, pgque.queue q
     where s.sub_queue = q.queue_id
       and s.sub_consumer = c.co_id
       and q.queue_name = x_queue_name
       and c.co_name = x_consumer_name
       for update of s, c;
    if not found then
        return 0;
    end if;

    -- consumer + subconsumer count
    select count(*) into _sub_id_cnt
        from pgque.subscription
       where sub_id = x_sub_id;

    -- delete only one subconsumer
    if _sub_id_cnt > 1 and _is_subconsumer then
        delete from pgque.subscription
              where sub_id = x_sub_id
                and sub_consumer = _consumer_id;
        return 1;
    else
        -- delete main consumer (including possible subconsumers)

        -- retry events
        delete from pgque.retry_queue
            where ev_owner = x_sub_id;

        -- this will drop subconsumers too
        delete from pgque.subscription
            where sub_id = x_sub_id;

        perform 1 from pgque.subscription
            where sub_consumer = _consumer_id;
        if not found then
            delete from pgque.consumer
                where co_id = _consumer_id;
        end if;

        return _sub_id_cnt;
    end if;

end;
$$ language plpgsql security definer set search_path = pgque, pg_catalog, pg_temp;

create or replace function pgque.next_batch_info(
    in i_queue_name text,
    in i_consumer_name text,
    out batch_id int8,
    out cur_tick_id int8,
    out prev_tick_id int8,
    out cur_tick_time timestamptz,
    out prev_tick_time timestamptz,
    out cur_tick_event_seq int8,
    out prev_tick_event_seq int8)
as $$
-- ----------------------------------------------------------------------
-- Function: pgque.next_batch_info(2)
--
--      Makes next block of events active.
--
--      If it returns NULL, there is no events available in queue.
--      Consumer should sleep then.
--
--      The values from event_id sequence may give hint how big the
--      batch may be.  But they are inexact, they do not give exact size.
--      Client *MUST NOT* use them to detect whether the batch contains any
--      events at all - the values are unfit for that purpose.
--
-- Parameters:
--      i_queue_name        - Name of the queue
--      i_consumer_name     - Name of the consumer
--
-- Returns:
--      batch_id            - Batch ID or NULL if there are no more events available.
--      cur_tick_id         - End tick id.
--      cur_tick_time       - End tick time.
--      cur_tick_event_seq  - Value from event id sequence at the time tick was issued.
--      prev_tick_id        - Start tick id.
--      prev_tick_time      - Start tick time.
--      prev_tick_event_seq - value from event id sequence at the time tick was issued.
-- Calls:
--      pgque.next_batch_custom(5)
-- Tables directly manipulated:
--      None
-- ----------------------------------------------------------------------
begin
    select f.batch_id, f.cur_tick_id, f.prev_tick_id,
           f.cur_tick_time, f.prev_tick_time,
           f.cur_tick_event_seq, f.prev_tick_event_seq
        into batch_id, cur_tick_id, prev_tick_id, cur_tick_time, prev_tick_time,
             cur_tick_event_seq, prev_tick_event_seq
        from pgque.next_batch_custom(i_queue_name, i_consumer_name, NULL, NULL, NULL) f;
    return;
end;
$$ language plpgsql;

create or replace function pgque.next_batch(
    in i_queue_name text,
    in i_consumer_name text)
returns int8 as $$
-- ----------------------------------------------------------------------
-- Function: pgque.next_batch(2)
--
--      Old function that returns just batch_id.
--
-- Parameters:
--      i_queue_name        - Name of the queue
--      i_consumer_name     - Name of the consumer
--
-- Returns:
--      Batch ID or NULL if there are no more events available.
-- ----------------------------------------------------------------------
declare
    res int8;
begin
    select batch_id into res
        from pgque.next_batch_info(i_queue_name, i_consumer_name);
    return res;
end;
$$ language plpgsql;

create or replace function pgque.next_batch_custom(
    in i_queue_name text,
    in i_consumer_name text,
    in i_min_lag interval,
    in i_min_count int4,
    in i_min_interval interval,
    out batch_id int8,
    out cur_tick_id int8,
    out prev_tick_id int8,
    out cur_tick_time timestamptz,
    out prev_tick_time timestamptz,
    out cur_tick_event_seq int8,
    out prev_tick_event_seq int8)
as $$
-- ----------------------------------------------------------------------
-- Function: pgque.next_batch_custom(5)
--
--      Makes next block of events active.  Block size can be tuned
--      with i_min_count, i_min_interval parameters.  Events age can
--      be tuned with i_min_lag.
--
--      If it returns NULL, there is no events available in queue.
--      Consumer should sleep then.
--
--      The values from event_id sequence may give hint how big the
--      batch may be.  But they are inexact, they do not give exact size.
--      Client *MUST NOT* use them to detect whether the batch contains any
--      events at all - the values are unfit for that purpose.
--
-- Note:
--      i_min_lag together with i_min_interval/i_min_count is inefficient.
--
-- Parameters:
--      i_queue_name        - Name of the queue
--      i_consumer_name     - Name of the consumer
--      i_min_lag           - Consumer wants events older than that
--      i_min_count         - Consumer wants batch to contain at least this many events
--      i_min_interval      - Consumer wants batch to cover at least this much time
--
-- Returns:
--      batch_id            - Batch ID or NULL if there are no more events available.
--      cur_tick_id         - End tick id.
--      cur_tick_time       - End tick time.
--      cur_tick_event_seq  - Value from event id sequence at the time tick was issued.
--      prev_tick_id        - Start tick id.
--      prev_tick_time      - Start tick time.
--      prev_tick_event_seq - value from event id sequence at the time tick was issued.
-- Calls:
--      pgque.insert_event_raw(11)
-- Tables directly manipulated:
--      update - pgque.subscription
-- ----------------------------------------------------------------------
declare
    errmsg          text;
    queue_id        integer;
    sub_id          integer;
    cons_id         integer;
begin
    select s.sub_queue, s.sub_consumer, s.sub_id, s.sub_batch,
            t1.tick_id, t1.tick_time, t1.tick_event_seq,
            t2.tick_id, t2.tick_time, t2.tick_event_seq
        into queue_id, cons_id, sub_id, batch_id,
             prev_tick_id, prev_tick_time, prev_tick_event_seq,
             cur_tick_id, cur_tick_time, cur_tick_event_seq
        from pgque.consumer c,
             pgque.queue q,
             pgque.subscription s
             left join pgque.tick t1
                on (t1.tick_queue = s.sub_queue
                    and t1.tick_id = s.sub_last_tick)
             left join pgque.tick t2
                on (t2.tick_queue = s.sub_queue
                    and t2.tick_id = s.sub_next_tick)
        where q.queue_name = i_queue_name
          and c.co_name = i_consumer_name
          and s.sub_queue = q.queue_id
          and s.sub_consumer = c.co_id;
    if not found then
        errmsg := 'Not subscriber to queue: '
            || coalesce(i_queue_name, 'NULL')
            || '/'
            || coalesce(i_consumer_name, 'NULL');
        raise exception '%', errmsg;
    end if;

    -- sanity check
    if prev_tick_id is null then
        raise exception 'PgQ corruption: Consumer % on queue % does not see tick %', i_consumer_name, i_queue_name, prev_tick_id;
    end if;

    -- has already active batch
    if batch_id is not null then
        return;
    end if;

    if i_min_interval is null and i_min_count is null then
        -- find next tick
        select tick_id, tick_time, tick_event_seq
            into cur_tick_id, cur_tick_time, cur_tick_event_seq
            from pgque.tick
            where tick_id > prev_tick_id
              and tick_queue = queue_id
            order by tick_queue asc, tick_id asc
            limit 1;
    else
        -- find custom tick
        select next_tick_id, next_tick_time, next_tick_seq
          into cur_tick_id, cur_tick_time, cur_tick_event_seq
          from pgque.find_tick_helper(queue_id, prev_tick_id,
                                    prev_tick_time, prev_tick_event_seq,
                                    i_min_count, i_min_interval);
    end if;

    if i_min_lag is not null then
        -- enforce min lag
        if now() - cur_tick_time < i_min_lag then
            cur_tick_id := NULL;
            cur_tick_time := NULL;
            cur_tick_event_seq := NULL;
        end if;
    end if;

    if cur_tick_id is null then
        -- nothing to do
        prev_tick_id := null;
        prev_tick_time := null;
        prev_tick_event_seq := null;
        return;
    end if;

    -- get next batch
    batch_id := nextval('pgque.batch_id_seq');
    update pgque.subscription
        set sub_batch = batch_id,
            sub_next_tick = cur_tick_id,
            sub_active = now()
        where sub_queue = queue_id
          and sub_consumer = cons_id;
    return;
end;
$$ language plpgsql security definer set search_path = pgque, pg_catalog, pg_temp;

create or replace function pgque.get_batch_events(
    in x_batch_id   bigint,
    out ev_id       bigint,
    out ev_time     timestamptz,
    out ev_txid     bigint,
    out ev_retry    int4,
    out ev_type     text,
    out ev_data     text,
    out ev_extra1   text,
    out ev_extra2   text,
    out ev_extra3   text,
    out ev_extra4   text)
returns setof record as $$
-- ----------------------------------------------------------------------
-- Function: pgque.get_batch_events(1)
--
--      Get all events in batch.
--
-- Parameters:
--      x_batch_id      - ID of active batch.
--
-- Returns:
--      List of events.
-- ----------------------------------------------------------------------
declare
    sql text;
begin
    sql := pgque.batch_event_sql(x_batch_id);
    for ev_id, ev_time, ev_txid, ev_retry, ev_type, ev_data,
        ev_extra1, ev_extra2, ev_extra3, ev_extra4
        in execute sql
    loop
        return next;
    end loop;
    return;
end;
$$ language plpgsql; -- no perms needed


-- ----------------------------------------------------------------------
-- Advanced PgQ-compatible primitive. Application roles should use
-- pgque.receive(); get_batch_cursor is kept admin-only in the grants block.
--
-- SECURITY: i_extra_where is concatenated into dynamic SQL verbatim. It is a
-- trusted-SQL fragment, NOT a parameter. A caller can inject arbitrary
-- predicates (including UNION ALL) and forge rows in the returned stream.
-- This behavior is inherited from upstream PgQ; it is acceptable here only
-- because both overloads are revoked from public, pgque_reader, and
-- pgque_writer and granted to pgque_admin only. NEVER pass user-controlled
-- input as i_extra_where, even from admin code paths.
-- ----------------------------------------------------------------------
create or replace function pgque.get_batch_cursor(
    in i_batch_id       bigint,
    in i_cursor_name    text,
    in i_quick_limit    int4,
    in i_extra_where    text,

    out ev_id       bigint,
    out ev_time     timestamptz,
    out ev_txid     bigint,
    out ev_retry    int4,
    out ev_type     text,
    out ev_data     text,
    out ev_extra1   text,
    out ev_extra2   text,
    out ev_extra3   text,
    out ev_extra4   text)
returns setof record as $$
-- ----------------------------------------------------------------------
-- Function: pgque.get_batch_cursor(4)
--
--      Get events in batch using a cursor.
--
-- Parameters:
--      i_batch_id      - ID of active batch.
--      i_cursor_name   - Name for new cursor
--      i_quick_limit   - Number of events to return immediately
--      i_extra_where   - optional where clause to filter events.
--                        Trusted SQL fragment, not a parameter; never pass
--                        user-controlled text. Function is admin-only.
--
-- Returns:
--      List of events.
-- Calls:
--      pgque.batch_event_sql(i_batch_id) - internal function which generates SQL optimised specially for getting events in this batch
-- ----------------------------------------------------------------------
declare
    _cname  text;
    _sql    text;
begin
    if i_batch_id is null or i_cursor_name is null or i_quick_limit is null then
        return;
    end if;

    _cname := quote_ident(i_cursor_name);
    _sql := pgque.batch_event_sql(i_batch_id);

    -- apply extra where
    if i_extra_where is not null then
        _sql := replace(_sql, ' order by 1', '');
        _sql := 'select * from (' || _sql
            || ') _evs where ' || i_extra_where
            || ' order by 1';
    end if;

    -- create cursor
    execute 'declare ' || _cname || ' no scroll cursor for ' || _sql;

    -- if no events wanted, don't bother with execute
    if i_quick_limit <= 0 then
        return;
    end if;

    -- return first block of events
    for ev_id, ev_time, ev_txid, ev_retry, ev_type, ev_data,
        ev_extra1, ev_extra2, ev_extra3, ev_extra4
        in execute 'fetch ' || i_quick_limit::text || ' from ' || _cname
    loop
        return next;
    end loop;

    return;
end;
$$ language plpgsql; -- no perms needed

create or replace function pgque.get_batch_cursor(
    in i_batch_id       bigint,
    in i_cursor_name    text,
    in i_quick_limit    int4,

    out ev_id       bigint,
    out ev_time     timestamptz,
    out ev_txid     bigint,
    out ev_retry    int4,
    out ev_type     text,
    out ev_data     text,
    out ev_extra1   text,
    out ev_extra2   text,
    out ev_extra3   text,
    out ev_extra4   text)
returns setof record as $$
-- ----------------------------------------------------------------------
-- Function: pgque.get_batch_cursor(3)
--
--      Get events in batch using a cursor.
--
-- Parameters:
--      i_batch_id      - ID of active batch.
--      i_cursor_name   - Name for new cursor
--      i_quick_limit   - Number of events to return immediately
--
-- Returns:
--      List of events.
-- Calls:
--      pgque.get_batch_cursor(4)
-- ----------------------------------------------------------------------
begin
    for ev_id, ev_time, ev_txid, ev_retry, ev_type, ev_data,
        ev_extra1, ev_extra2, ev_extra3, ev_extra4
    in
        select * from pgque.get_batch_cursor(i_batch_id,
            i_cursor_name, i_quick_limit, null)
    loop
        return next;
    end loop;
    return;
end;
$$ language plpgsql strict; -- no perms needed

create or replace function pgque.event_retry(
    x_batch_id bigint,
    x_event_id bigint,
    x_retry_time timestamptz)
returns integer as $$
-- ----------------------------------------------------------------------
-- Function: pgque.event_retry(3a)
--
--     Put the event into retry queue, to be processed again later.
--
-- Parameters:
--      x_batch_id      - ID of active batch.
--      x_event_id      - event id
--      x_retry_time    - Time when the event should be put back into queue
--
-- Returns:
--     1 - success
--     0 - event already in retry queue
-- Calls:
--      None
-- Tables directly manipulated:
--      insert - pgque.retry_queue
-- ----------------------------------------------------------------------
begin
    insert into pgque.retry_queue (ev_retry_after, ev_queue,
        ev_id, ev_time, ev_txid, ev_owner, ev_retry, ev_type, ev_data,
        ev_extra1, ev_extra2, ev_extra3, ev_extra4)
    select x_retry_time, sub_queue,
           ev_id, ev_time, NULL, sub_id, coalesce(ev_retry, 0) + 1,
           ev_type, ev_data, ev_extra1, ev_extra2, ev_extra3, ev_extra4
      from pgque.get_batch_events(x_batch_id),
           pgque.subscription
     where sub_batch = x_batch_id
       and ev_id = x_event_id;
    if not found then
        raise exception 'event not found';
    end if;
    return 1;

-- dont worry if the event is already in queue
exception
    when unique_violation then
        return 0;
end;
$$ language plpgsql security definer set search_path = pgque, pg_catalog, pg_temp;


create or replace function pgque.event_retry(
    x_batch_id bigint,
    x_event_id bigint,
    x_retry_seconds integer)
returns integer as $$
-- ----------------------------------------------------------------------
-- Function: pgque.event_retry(3b)
--
--     Put the event into retry queue, to be processed later again.
--
-- Parameters:
--      x_batch_id      - ID of active batch.
--      x_event_id      - event id
--      x_retry_seconds - Time when the event should be put back into queue
--
-- Returns:
--     1 - success
--     0 - event already in retry queue
-- Calls:
--      pgque.event_retry(3a)
-- Tables directly manipulated:
--      None
-- ----------------------------------------------------------------------
declare
    new_retry  timestamptz;
begin
    new_retry := current_timestamp + ((x_retry_seconds::text || ' seconds')::interval);
    return pgque.event_retry(x_batch_id, x_event_id, new_retry);
end;
$$ language plpgsql security definer set search_path = pgque, pg_catalog, pg_temp;

create or replace function pgque.batch_retry(
    i_batch_id bigint,
    i_retry_seconds integer)
returns integer as $$
-- ----------------------------------------------------------------------
-- Function: pgque.batch_retry(2)
--
--     Put whole batch into retry queue, to be processed again later.
--
-- Parameters:
--      i_batch_id      - ID of active batch.
--      i_retry_time    - Time when the event should be put back into queue
--
-- Returns:
--     number of events inserted
-- Calls:
--      None
-- Tables directly manipulated:
--      pgque.retry_queue
-- ----------------------------------------------------------------------
declare
    _retry timestamptz;
    _cnt   integer;
    _s     record;
begin
    _retry := current_timestamp + ((i_retry_seconds::text || ' seconds')::interval);

    select * into _s from pgque.subscription where sub_batch = i_batch_id;
    if not found then
        raise exception 'batch_retry: batch % not found', i_batch_id;
    end if;

    insert into pgque.retry_queue (ev_retry_after, ev_queue,
        ev_id, ev_time, ev_txid, ev_owner, ev_retry,
        ev_type, ev_data, ev_extra1, ev_extra2,
        ev_extra3, ev_extra4)
    select distinct _retry, _s.sub_queue,
           b.ev_id, b.ev_time, NULL::xid8, _s.sub_id, coalesce(b.ev_retry, 0) + 1,
           b.ev_type, b.ev_data, b.ev_extra1, b.ev_extra2,
           b.ev_extra3, b.ev_extra4
      from pgque.get_batch_events(i_batch_id) b
           left join pgque.retry_queue rq
                  on (rq.ev_id = b.ev_id
                      and rq.ev_owner = _s.sub_id
                      and rq.ev_queue = _s.sub_queue)
      where rq.ev_id is null;

    GET DIAGNOSTICS _cnt = ROW_COUNT;
    return _cnt;
end;
$$ language plpgsql security definer set search_path = pgque, pg_catalog, pg_temp;


create or replace function pgque.finish_batch(
    x_batch_id bigint)
returns integer as $$
-- ----------------------------------------------------------------------
-- Function: pgque.finish_batch(1)
--
--      Closes a batch.  No more operations can be done with events
--      of this batch.
--
-- Parameters:
--      x_batch_id      - id of batch.
--
-- Returns:
--      1 if batch was found, 0 otherwise.
-- Calls:
--      None
-- Tables directly manipulated:
--      update - pgque.subscription
-- ----------------------------------------------------------------------
begin
    update pgque.subscription
        set sub_active = now(),
            sub_last_tick = sub_next_tick,
            sub_next_tick = null,
            sub_batch = null
        where sub_batch = x_batch_id;
    if not found then
        raise warning 'finish_batch: batch % not found', x_batch_id;
        return 0;
    end if;

    return 1;
end;
$$ language plpgsql security definer set search_path = pgque, pg_catalog, pg_temp;

drop function if exists pgque.get_queue_info();
drop function if exists pgque.get_queue_info(text);

create or replace function pgque.get_queue_info(
    out queue_name                  text,
    out queue_ntables               integer,
    out queue_cur_table             integer,
    out queue_rotation_period       interval,
    out queue_switch_time           timestamptz,
    out queue_external_ticker       boolean,
    out queue_ticker_paused         boolean,
    out queue_ticker_max_count      integer,
    out queue_ticker_max_lag        interval,
    out queue_ticker_idle_period    interval,
    out ticker_lag                  interval,
    out ev_per_sec                  float8,
    out ev_new                      bigint,
    out last_tick_id                bigint)
returns setof record as $$
-- ----------------------------------------------------------------------
-- Function: pgque.get_queue_info(0)
--
--      Get info about all queues.
--
-- Returns:
--      List of pgque.ret_queue_info records.
--     queue_name                  - queue name
--     queue_ntables               - number of tables in this queue
--     queue_cur_table             - ???
--     queue_rotation_period       - how often the event_N_M tables in this queue are rotated
--     queue_switch_time           - ??? when was this queue last rotated
--     queue_external_ticker       - ???
--     queue_ticker_paused         - ??? is ticker paused in this queue
--     queue_ticker_max_count      - max number of events before a tick is issued
--     queue_ticker_max_lag        - maks time without a tick
--     queue_ticker_idle_period    - how often the ticker should check this queue
--     ticker_lag                  - time from last tick
--     ev_per_sec                  - how many events per second this queue serves
--     ev_new                      - ???
--     last_tick_id                - last tick id for this queue
--
-- ----------------------------------------------------------------------
begin
    for queue_name, queue_ntables, queue_cur_table, queue_rotation_period,
        queue_switch_time, queue_external_ticker, queue_ticker_paused,
        queue_ticker_max_count, queue_ticker_max_lag, queue_ticker_idle_period,
        ticker_lag, ev_per_sec, ev_new, last_tick_id
    in select
        f.queue_name, f.queue_ntables, f.queue_cur_table, f.queue_rotation_period,
        f.queue_switch_time, f.queue_external_ticker, f.queue_ticker_paused,
        f.queue_ticker_max_count, f.queue_ticker_max_lag, f.queue_ticker_idle_period,
        f.ticker_lag, f.ev_per_sec, f.ev_new, f.last_tick_id
        from pgque.get_queue_info(null) f
    loop
        return next;
    end loop;
    return;
end;
$$ language plpgsql security definer set search_path = pgque, pg_catalog, pg_temp;

create or replace function pgque.get_queue_info(
    in i_queue_name                 text,
    out queue_name                  text,
    out queue_ntables               integer,
    out queue_cur_table             integer,
    out queue_rotation_period       interval,
    out queue_switch_time           timestamptz,
    out queue_external_ticker       boolean,
    out queue_ticker_paused         boolean,
    out queue_ticker_max_count      integer,
    out queue_ticker_max_lag        interval,
    out queue_ticker_idle_period    interval,
    out ticker_lag                  interval,
    out ev_per_sec                  float8,
    out ev_new                      bigint,
    out last_tick_id                bigint)
returns setof record as $$
-- ----------------------------------------------------------------------
-- Function: pgque.get_queue_info(1)
--
--      Get info about particular queue.
--
-- Returns:
--      One pgque.ret_queue_info record.
--      contente same as forpgque.get_queue_info() 
-- ----------------------------------------------------------------------
declare
    _ticker_lag interval;
    _top_tick_id bigint;
    _ht_tick_id bigint;
    _top_tick_time timestamptz;
    _top_tick_event_seq bigint;
    _ht_tick_time timestamptz;
    _ht_tick_event_seq bigint;
    _queue_id integer;
    _queue_event_seq text;
begin
    for queue_name, queue_ntables, queue_cur_table, queue_rotation_period,
        queue_switch_time, queue_external_ticker, queue_ticker_paused,
        queue_ticker_max_count, queue_ticker_max_lag, queue_ticker_idle_period,
        _queue_id, _queue_event_seq
    in select
        q.queue_name, q.queue_ntables, q.queue_cur_table,
        q.queue_rotation_period, q.queue_switch_time,
        q.queue_external_ticker, q.queue_ticker_paused,
        q.queue_ticker_max_count, q.queue_ticker_max_lag,
        q.queue_ticker_idle_period,
        q.queue_id, q.queue_event_seq
        from pgque.queue q
        where (i_queue_name is null or q.queue_name = i_queue_name)
        order by q.queue_name
    loop
        -- most recent tick
        select (current_timestamp - t.tick_time),
               tick_id, t.tick_time, t.tick_event_seq
            into ticker_lag, _top_tick_id, _top_tick_time, _top_tick_event_seq
            from pgque.tick t
            where t.tick_queue = _queue_id
            order by t.tick_queue desc, t.tick_id desc
            limit 1;
        -- slightly older tick
        select ht.tick_id, ht.tick_time, ht.tick_event_seq
            into _ht_tick_id, _ht_tick_time, _ht_tick_event_seq
            from pgque.tick ht
            where ht.tick_queue = _queue_id
             and ht.tick_id >= _top_tick_id - 20
            order by ht.tick_queue asc, ht.tick_id asc
            limit 1;
        if _ht_tick_time < _top_tick_time then
            ev_per_sec = (_top_tick_event_seq - _ht_tick_event_seq) / extract(epoch from (_top_tick_time - _ht_tick_time));
        else
            ev_per_sec = null;
        end if;
        ev_new = pgque.seq_getval(_queue_event_seq) - _top_tick_event_seq;
        last_tick_id = _top_tick_id;
        return next;
    end loop;
    return;
end;
$$ language plpgsql security definer set search_path = pgque, pg_catalog, pg_temp;


create or replace function pgque.get_consumer_info(
    out queue_name      text,
    out consumer_name   text,
    out lag             interval,
    out last_seen       interval,
    out last_tick       bigint,
    out current_batch   bigint,
    out next_tick       bigint,
    out pending_events  bigint)
returns setof record as $$
-- ----------------------------------------------------------------------
-- Function: pgque.get_consumer_info(0)
--
--      Returns info about all consumers on all queues.
--
-- Returns:
--      See pgque.get_consumer_info(2)
-- ----------------------------------------------------------------------
begin
    for queue_name, consumer_name, lag, last_seen,
        last_tick, current_batch, next_tick, pending_events
    in
        select f.queue_name, f.consumer_name, f.lag, f.last_seen,
               f.last_tick, f.current_batch, f.next_tick, f.pending_events
            from pgque.get_consumer_info(null, null) f
    loop
        return next;
    end loop;
    return;
end;
$$ language plpgsql security definer set search_path = pgque, pg_catalog, pg_temp;



create or replace function pgque.get_consumer_info(
    in i_queue_name     text,
    out queue_name      text,
    out consumer_name   text,
    out lag             interval,
    out last_seen       interval,
    out last_tick       bigint,
    out current_batch   bigint,
    out next_tick       bigint,
    out pending_events  bigint)
returns setof record as $$
-- ----------------------------------------------------------------------
-- Function: pgque.get_consumer_info(1)
--
--      Returns info about all consumers on single queue.
--
-- Returns:
--      See pgque.get_consumer_info(2)
-- ----------------------------------------------------------------------
begin
    for queue_name, consumer_name, lag, last_seen,
        last_tick, current_batch, next_tick, pending_events
    in
        select f.queue_name, f.consumer_name, f.lag, f.last_seen,
               f.last_tick, f.current_batch, f.next_tick, f.pending_events
            from pgque.get_consumer_info(i_queue_name, null) f
    loop
        return next;
    end loop;
    return;
end;
$$ language plpgsql security definer set search_path = pgque, pg_catalog, pg_temp;



create or replace function pgque.get_consumer_info(
    in i_queue_name     text,
    in i_consumer_name  text,
    out queue_name      text,
    out consumer_name   text,
    out lag             interval,
    out last_seen       interval,
    out last_tick       bigint,
    out current_batch   bigint,
    out next_tick       bigint,
    out pending_events  bigint)
returns setof record as $$
-- ----------------------------------------------------------------------
-- Function: pgque.get_consumer_info(2)
--
--      Get info about particular consumer on particular queue.
--
-- Parameters:
--      i_queue_name        - name of a queue. (null = all)
--      i_consumer_name     - name of a consumer (null = all)
--
-- Returns:
--      queue_name          - Queue name
--      consumer_name       - Consumer name
--      lag                 - How old are events the consumer is processing
--      last_seen           - When the consumer seen by pgq
--      last_tick           - Tick ID of last processed tick
--      current_batch       - Current batch ID, if one is active or NULL
--      next_tick           - If batch is active, then its final tick.
-- ----------------------------------------------------------------------
declare
    _pending_events bigint;
    _queue_id bigint;
begin
    for queue_name, consumer_name, lag, last_seen,
        last_tick, current_batch, next_tick, _pending_events, _queue_id
    in
        select q.queue_name, c.co_name,
               current_timestamp - t.tick_time,
               current_timestamp - s.sub_active,
               s.sub_last_tick, s.sub_batch, s.sub_next_tick,
               t.tick_event_seq, q.queue_id
          from pgque.queue q,
               pgque.consumer c,
               pgque.subscription s
               left join pgque.tick t
                 on (t.tick_queue = s.sub_queue and t.tick_id = s.sub_last_tick)
         where q.queue_id = s.sub_queue
           and c.co_id = s.sub_consumer
           and (i_queue_name is null or q.queue_name = i_queue_name)
           and (i_consumer_name is null or c.co_name = i_consumer_name)
         order by 1,2
    loop
        select t.tick_event_seq - _pending_events
            into pending_events
            from pgque.tick t
            where t.tick_queue = _queue_id
            order by t.tick_queue desc, t.tick_id desc
            limit 1;
        return next;
    end loop;
    return;
end;
$$ language plpgsql security definer set search_path = pgque, pg_catalog, pg_temp;


create or replace function pgque.get_batch_info(
    in x_batch_id       bigint,
    out queue_name      text,
    out consumer_name   text,
    out batch_start     timestamptz,
    out batch_end       timestamptz,
    out prev_tick_id    bigint,
    out tick_id         bigint,
    out lag             interval,
    out seq_start       bigint,
    out seq_end         bigint)
as $$
-- ----------------------------------------------------------------------
-- Function: pgque.get_batch_info(1)
--
--      Returns detailed info about a batch.
--
-- Parameters:
--      x_batch_id      - id of a active batch.
--
-- Returns: ??? pls check
--      queue_name      - which queue this batch came from
--      consumer_name   - batch processed by
--      batch_start     - start time of batch
--      batch_end       - end time of batch
--      prev_tick_id    - start tick for this batch
--      tick_id         - end tick for this batch
--      lag             - now() - tick_id.time 
--      seq_start       - start event id for batch
--      seq_end         - end event id for batch
-- ----------------------------------------------------------------------
begin
    select q.queue_name, c.co_name,
           prev.tick_time, cur.tick_time,
           s.sub_last_tick, s.sub_next_tick,
           current_timestamp - cur.tick_time,
           prev.tick_event_seq, cur.tick_event_seq
        into queue_name, consumer_name, batch_start, batch_end,
             prev_tick_id, tick_id, lag, seq_start, seq_end
        from pgque.subscription s, pgque.tick cur, pgque.tick prev,
             pgque.queue q, pgque.consumer c
        where s.sub_batch = x_batch_id
          and prev.tick_id = s.sub_last_tick
          and prev.tick_queue = s.sub_queue
          and cur.tick_id = s.sub_next_tick
          and cur.tick_queue = s.sub_queue
          and q.queue_id = s.sub_queue
          and c.co_id = s.sub_consumer;
    return;
end;
$$ language plpgsql security definer set search_path = pgque, pg_catalog, pg_temp;

-- ======================================================================
-- Section 3: PL/pgSQL event insertion (derived from PgQ)
-- Origin: pgq/lowlevel_pl/insert_event.sql
-- PgQue transformations: schema rename, txid→pg_* renames, search_path
-- ======================================================================


-- ----------------------------------------------------------------------
-- Function: pgque.insert_event_raw(11)
--
--      Actual event insertion.  Used also by retry queue maintenance.
--
-- Parameters:
--      queue_name      - Name of the queue
--      ev_id           - Event ID.  If NULL, will be taken from seq.
--      ev_time         - Event creation time.
--      ev_owner        - Subscription ID when retry event. If NULL, the event is for everybody.
--      ev_retry        - Retry count. NULL for first-time events.
--      ev_type         - user data
--      ev_data         - user data
--      ev_extra1       - user data
--      ev_extra2       - user data
--      ev_extra3       - user data
--      ev_extra4       - user data
--
-- Returns:
--      Event ID.
-- ----------------------------------------------------------------------
create or replace function pgque.insert_event_raw(
    queue_name text, ev_id bigint, ev_time timestamptz,
    ev_owner integer, ev_retry integer, ev_type text, ev_data text,
    ev_extra1 text, ev_extra2 text, ev_extra3 text, ev_extra4 text)
returns int8 as $$
declare
    qstate record;
    _qname text;
begin
    _qname := queue_name;
    select q.queue_id,
        pgque.quote_fqname(q.queue_data_pfx || '_' || q.queue_cur_table::text) as cur_table_name,
        nextval(q.queue_event_seq) as next_ev_id,
        q.queue_disable_insert
    from pgque.queue q where q.queue_name = _qname into qstate;

    if not found then
        raise exception 'queue not found: %', _qname;
    end if;

    if ev_id is null then
        ev_id := qstate.next_ev_id;
    end if;

    if qstate.queue_disable_insert then
        if current_setting('session_replication_role') <> 'replica' then
            raise exception 'Insert into queue disallowed';
        end if;
    end if;

    execute 'insert into ' || qstate.cur_table_name
        || ' (ev_id, ev_time, ev_owner, ev_retry,'
        || ' ev_type, ev_data, ev_extra1, ev_extra2, ev_extra3, ev_extra4)'
        || 'values ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10)'
        using ev_id, ev_time, ev_owner, ev_retry,
              ev_type, ev_data, ev_extra1, ev_extra2, ev_extra3, ev_extra4;

    return ev_id;
end;
$$ language plpgsql;

-- ======================================================================
-- Section 4: Trigger functions (derived from PgQ)
-- Origin: pgq/lowlevel_pl/{jsontriga,logutriga,sqltriga}.sql
-- PgQue transformations: schema rename, search_path hardening
-- ======================================================================

create or replace function pgque.jsontriga() returns trigger as $$
-- ----------------------------------------------------------------------
-- Function: pgque.jsontriga()
--
--      Trigger function that puts row data in JSON-encoded form into queue.
--
-- Purpose:
--      Convert row data into easily parseable form.
--
-- Trigger parameters:
--      arg1 - queue name
--      argX - any number of optional arg, in any order
--
-- Optional arguments:
--      SKIP                - The actual operation should be skipped (BEFORE trigger)
--      ignore=col1[,col2]  - don't look at the specified arguments
--      pkey=col1[,col2]    - Set pkey fields for the table, autodetection will be skipped
--      backup              - Put urlencoded contents of old row to ev_extra2
--      colname=EXPR        - Override field value with SQL expression.  Can reference table
--                            columns.  colname can be: ev_type, ev_data, ev_extra1 .. ev_extra4
--      when=EXPR           - If EXPR returns false, don't insert event.
--
-- Queue event fields:
--      ev_type      - I/U/D ':' pkey_column_list
--      ev_data      - column values urlencoded
--      ev_extra1    - table name
--      ev_extra2    - optional urlencoded backup
--
-- Regular listen trigger example:
-- >   CREATE TRIGGER triga_nimi AFTER INSERT OR UPDATE ON customer
-- >   FOR EACH ROW EXECUTE PROCEDURE pgque.jsontriga('qname');
--
-- Redirect trigger example:
-- >   CREATE TRIGGER triga_nimi BEFORE INSERT OR UPDATE ON customer
-- >   FOR EACH ROW EXECUTE PROCEDURE pgque.jsontriga('qname', 'SKIP');
-- ----------------------------------------------------------------------
declare
    qname text;
    ev_type text;
    ev_data text;
    ev_extra1 text;
    ev_extra2 text;
    ev_extra3 text;
    ev_extra4 text;
    do_skip boolean := false;
    do_backup boolean := false;
    do_insert boolean := true;
    do_deny boolean := false;
    extra_ignore_list text[];
    full_ignore_list text[];
    ignore_list text[] := '{}';
    pkey_list text[];
    pkey_str text;
    field_sql_sfx text;
    field_sql text[] := '{}';
    data_sql text;
    ignore_col_changes int4 := 0;
begin
    if TG_NARGS < 1 then
        raise exception 'Trigger needs queue name';
    end if;
    qname := TG_ARGV[0];

    -- standard output
    ev_extra1 := TG_TABLE_SCHEMA || '.' || TG_TABLE_NAME;

    -- prepare to handle magic fields
    field_sql_sfx := ')::text as val from (select $1.*) r';
    extra_ignore_list := array['_pgq_ev_type', '_pgq_ev_extra1', '_pgq_ev_extra2',
                               '_pgq_ev_extra3', '_pgq_ev_extra4']::text[];

    -- parse trigger args
    declare
        got boolean;
        argpair text[];
        i integer;
    begin
        for i in 1 .. TG_NARGS-1 loop
            if TG_ARGV[i] in ('skip', 'SKIP') then
                do_skip := true;
            elsif TG_ARGV[i] = 'backup' then
                do_backup := true;
            elsif TG_ARGV[i] = 'deny' then
                do_deny := true;
            else
                got := false;
                for argpair in select regexp_matches(TG_ARGV[i], '^([^=]+)=(.*)') loop
                    got := true;
                    if argpair[1] = 'pkey' then
                        pkey_str := argpair[2];
                        pkey_list := string_to_array(pkey_str, ',');
                    elsif argpair[1] = 'ignore' then
                        ignore_list := string_to_array(argpair[2], ',');
                    elsif argpair[1] ~ '^ev_(type|extra[1-4])$' then
                        field_sql := array_append(field_sql, 'select ' || quote_literal(argpair[1])
                                                  || '::text as key, (' || argpair[2] || field_sql_sfx);
                    elsif argpair[1] = 'when' then
                        field_sql := array_append(field_sql, 'select ' || quote_literal(argpair[1])
                                                  || '::text as key, (case when (' || argpair[2]
                                                  || ')::boolean then ''proceed'' else null end' || field_sql_sfx);
                    else
                        got := false;
                    end if;
                end loop;
                if not got then
                    raise exception 'bad argument: %', TG_ARGV[i];
                end if;
            end if;
        end loop;
    end;

    full_ignore_list := ignore_list || extra_ignore_list;

    if pkey_str is null then
        select array_agg(pk.attname)
            from (select k.attname from pg_index i, pg_attribute k
                    where i.indrelid = TG_RELID
                        and k.attrelid = i.indexrelid and i.indisprimary
                        and k.attnum > 0 and not k.attisdropped
                    order by k.attnum) pk
            into pkey_list;
        if pkey_list is null then
            pkey_list := '{}';
            pkey_str := '';
        else
            pkey_str := array_to_string(pkey_list, ',');
        end if;
    end if;
    if pkey_str = '' and TG_OP in ('UPDATE', 'DELETE') then
        raise exception 'Update/Delete on table without pkey';
    end if;

    if TG_OP not in ('INSERT', 'UPDATE', 'DELETE', 'TRUNCATE') then
        raise exception 'TG_OP not supported: %', TG_OP;
    end if;

    -- fill ev_type
    select to_json(t.*)::text
        from (select TG_OP as op, array[TG_TABLE_SCHEMA,TG_TABLE_NAME] as "table", pkey_list as "pkey") t
        into ev_type;

    -- early exit?
    if current_setting('session_replication_role') = 'local' then
        if TG_WHEN = 'AFTER' or TG_OP = 'TRUNCATE' then
            return null;
        elsif TG_OP = 'DELETE' then
            return OLD;
        else
            return NEW;
        end if;
    elsif do_deny then
        raise exception 'Table ''%.%'' to queue ''%'': change not allowed (%)',
                    TG_TABLE_SCHEMA, TG_TABLE_NAME, qname, TG_OP;
    elsif TG_OP = 'TRUNCATE' then
        perform pgque.insert_event(qname, ev_type, '{}', ev_extra1, ev_extra2, ev_extra3, ev_extra4);
        return null;
    end if;

    -- process table columns
    declare
        attr record;
        pkey_sql_buf text[];
        qcol text;
        data_sql_buf text[];
        ignore_sql text;
        ignore_sql_buf text[];
        pkey_change_sql text;
        pkey_col_changes int4 := 0;
        valexp text;
    begin
        for attr in
            select k.attnum, k.attname, k.atttypid
                from pg_attribute k
                where k.attrelid = TG_RELID and k.attnum > 0 and not k.attisdropped
                order by k.attnum
        loop
            qcol := quote_ident(attr.attname);
            if attr.attname = any (ignore_list) then
                ignore_sql_buf := array_append(ignore_sql_buf,
                    'select case when rold.' || qcol || ' is null and rnew.' || qcol || ' is null then false'
                        || ' when rold.' || qcol || ' is null or rnew.' || qcol || ' is null then true'
                        || ' else rold.' || qcol || ' <> rnew.' || qcol
                        || ' end as is_changed '
                        || 'from (select $1.*) rold, (select $2.*) rnew');
                continue;
            elsif attr.attname = any (extra_ignore_list) then
                field_sql := array_prepend('select ' || quote_literal(substring(attr.attname from 6))
                                           || '::text as key, (r.' || qcol || field_sql_sfx, field_sql);
                continue;
            end if;

            -- force cast to text or not
            if attr.atttypid in ('timestamptz'::regtype::oid, 'timestamp'::regtype::oid,
                    'int8'::regtype::oid, 'int4'::regtype::oid, 'int2'::regtype::oid,
                    'date'::regtype::oid, 'boolean'::regtype::oid) then
                valexp := 'to_json(r.' || qcol || ')::text';
            else
                valexp := 'to_json(r.' || qcol || '::text)::text';
            end if;

            if attr.attname = any (pkey_list) then
                pkey_sql_buf := array_append(pkey_sql_buf,
                        'select case when rold.' || qcol || ' is null and rnew.' || qcol || ' is null then false'
                        || ' when rold.' || qcol || ' is null or rnew.' || qcol || ' is null then true'
                        || ' else rold.' || qcol || ' <> rnew.' || qcol
                        || ' end as is_changed '
                        || 'from (select $1.*) rold, (select $2.*) rnew');
            end if;

            data_sql_buf := array_append(data_sql_buf,
                    'select ' || quote_literal(to_json(attr.attname) || ':')
                    || ' || coalesce(' || valexp || ', ''null'') as jpair from (select $1.*) r');
        end loop;

        -- SQL to see if pkey columns have changed
        if TG_OP = 'UPDATE' then
            pkey_change_sql := 'select count(1) from (' || array_to_string(pkey_sql_buf, ' union all ')
                            || ') cols where cols.is_changed';
            execute pkey_change_sql using OLD, NEW into pkey_col_changes;
            if pkey_col_changes > 0 then
                raise exception 'primary key update not allowed';
            end if;
        end if;

        -- SQL to see if ignored columns have changed
        if TG_OP = 'UPDATE' and array_length(ignore_list, 1) is not null then
            ignore_sql := 'select count(1) from (' || array_to_string(ignore_sql_buf, ' union all ')
                || ') cols where cols.is_changed';
            execute ignore_sql using OLD, NEW into ignore_col_changes;
        end if;

        -- SQL to load data
        data_sql := 'select ''{'' || array_to_string(array_agg(cols.jpair), '','') || ''}'' from ('
                 || array_to_string(data_sql_buf, ' union all ') || ') cols';
    end;

    -- render data
    declare
        old_data text;
    begin
        if TG_OP = 'INSERT' then
            execute data_sql using NEW into ev_data;
        elsif TG_OP = 'UPDATE' then

            -- render NEW
            execute data_sql using NEW into ev_data;

            -- render OLD when needed
            if do_backup or array_length(ignore_list, 1) is not null then
                execute data_sql using OLD into old_data;
            end if;

            -- only change was to ignored columns?
            if old_data = ev_data and ignore_col_changes > 0 then
                do_insert := false;
            end if;

            -- is backup needed?
            if do_backup then
                ev_extra2 := old_data;
            end if;
        elsif TG_OP = 'DELETE' then
            execute data_sql using OLD into ev_data;
        end if;
    end;

    -- apply magic args and columns
    declare
        col text;
        val text;
        rmain record;
        sql text;
    begin
        if do_insert and array_length(field_sql, 1) is not null then
            if TG_OP = 'DELETE' then
                rmain := OLD;
            else
                rmain := NEW;
            end if;

            sql := array_to_string(field_sql, ' union all ');
            for col, val in
                execute sql using rmain
            loop
                if col = 'ev_type' then
                    ev_type := val;
                elsif col = 'ev_extra1' then
                    ev_extra1 := val;
                elsif col = 'ev_extra2' then
                    ev_extra2 := val;
                elsif col = 'ev_extra3' then
                    ev_extra3 := val;
                elsif col = 'ev_extra4' then
                    ev_extra4 := val;
                elsif col = 'when' then
                    if val is null then
                        do_insert := false;
                    end if;
                end if;
            end loop;
        end if;
    end;

    -- insert final values
    if do_insert then
        perform pgque.insert_event(qname, ev_type, ev_data, ev_extra1, ev_extra2, ev_extra3, ev_extra4);
    end if;

    if do_skip or TG_WHEN = 'AFTER' or TG_OP = 'TRUNCATE' then
        return null;
    elsif TG_OP = 'DELETE' then
        return OLD;
    else
        return NEW;
    end if;
end;
$$ language plpgsql;

create or replace function pgque.logutriga() returns trigger as $$
-- ----------------------------------------------------------------------
-- Function: pgque.logutriga()
--
--      Trigger function that puts row data in urlencoded form into queue.
--
-- Purpose:
--	Used as producer for several PgQ standard consumers (cube_dispatcher, 
--      queue_mover, table_dispatcher).  Basically for cases where the
--      consumer wants to parse the event and look at the actual column values.
--
-- Trigger parameters:
--      arg1 - queue name
--      argX - any number of optional arg, in any order
--
-- Optional arguments:
--      SKIP                - The actual operation should be skipped (BEFORE trigger)
--      ignore=col1[,col2]  - don't look at the specified arguments
--      pkey=col1[,col2]    - Set pkey fields for the table, autodetection will be skipped
--      backup              - Put urlencoded contents of old row to ev_extra2
--      colname=EXPR        - Override field value with SQL expression.  Can reference table
--                            columns.  colname can be: ev_type, ev_data, ev_extra1 .. ev_extra4
--      when=EXPR           - If EXPR returns false, don't insert event.
--
-- Queue event fields:
--      ev_type      - I/U/D ':' pkey_column_list
--      ev_data      - column values urlencoded
--      ev_extra1    - table name
--      ev_extra2    - optional urlencoded backup
--
-- Regular listen trigger example:
-- >   CREATE TRIGGER triga_nimi AFTER INSERT OR UPDATE ON customer
-- >   FOR EACH ROW EXECUTE PROCEDURE pgque.logutriga('qname');
--
-- Redirect trigger example:
-- >   CREATE TRIGGER triga_nimi BEFORE INSERT OR UPDATE ON customer
-- >   FOR EACH ROW EXECUTE PROCEDURE pgque.logutriga('qname', 'SKIP');
-- ----------------------------------------------------------------------
declare
    qname text;
    ev_type text;
    ev_data text;
    ev_extra1 text;
    ev_extra2 text;
    ev_extra3 text;
    ev_extra4 text;
    do_skip boolean := false;
    do_backup boolean := false;
    do_insert boolean := true;
    do_deny boolean := false;
    extra_ignore_list text[];
    full_ignore_list text[];
    ignore_list text[] := '{}';
    pkey_list text[];
    pkey_str text;
    field_sql_sfx text;
    field_sql text[] := '{}';
    data_sql text;
    ignore_col_changes int4 := 0;
begin
    if TG_NARGS < 1 then
        raise exception 'Trigger needs queue name';
    end if;
    qname := TG_ARGV[0];

    -- standard output
    ev_extra1 := TG_TABLE_SCHEMA || '.' || TG_TABLE_NAME;

    -- prepare to handle magic fields
    field_sql_sfx := ')::text as val from (select $1.*) r';
    extra_ignore_list := array['_pgq_ev_type', '_pgq_ev_extra1', '_pgq_ev_extra2',
                               '_pgq_ev_extra3', '_pgq_ev_extra4']::text[];

    -- parse trigger args
    declare
        got boolean;
        argpair text[];
        i integer;
    begin
        for i in 1 .. TG_NARGS-1 loop
            if TG_ARGV[i] in ('skip', 'SKIP') then
                do_skip := true;
            elsif TG_ARGV[i] = 'backup' then
                do_backup := true;
            elsif TG_ARGV[i] = 'deny' then
                do_deny := true;
            else
                got := false;
                for argpair in select regexp_matches(TG_ARGV[i], '^([^=]+)=(.*)') loop
                    got := true;
                    if argpair[1] = 'pkey' then
                        pkey_str := argpair[2];
                        pkey_list := string_to_array(pkey_str, ',');
                    elsif argpair[1] = 'ignore' then
                        ignore_list := string_to_array(argpair[2], ',');
                    elsif argpair[1] ~ '^ev_(type|extra[1-4])$' then
                        field_sql := array_append(field_sql, 'select ' || quote_literal(argpair[1])
                                                  || '::text as key, (' || argpair[2] || field_sql_sfx);
                    elsif argpair[1] = 'when' then
                        field_sql := array_append(field_sql, 'select ' || quote_literal(argpair[1])
                                                  || '::text as key, (case when (' || argpair[2]
                                                  || ')::boolean then ''proceed'' else null end' || field_sql_sfx);
                    else
                        got := false;
                    end if;
                end loop;
                if not got then
                    raise exception 'bad argument: %', TG_ARGV[i];
                end if;
            end if;
        end loop;
    end;

    full_ignore_list := ignore_list || extra_ignore_list;

    if pkey_str is null then
        select array_agg(pk.attname)
            from (select k.attname from pg_index i, pg_attribute k
                    where i.indrelid = TG_RELID
                        and k.attrelid = i.indexrelid and i.indisprimary
                        and k.attnum > 0 and not k.attisdropped
                    order by k.attnum) pk
            into pkey_list;
        if pkey_list is null then
            pkey_list := '{}';
            pkey_str := '';
        else
            pkey_str := array_to_string(pkey_list, ',');
        end if;
    end if;
    if pkey_str = '' and TG_OP in ('UPDATE', 'DELETE') then
        raise exception 'Update/Delete on table without pkey';
    end if;

    if TG_OP = 'INSERT' then
        ev_type := 'I:' || pkey_str;
    elsif TG_OP = 'UPDATE' then
        ev_type := 'U:' || pkey_str;
    elsif TG_OP = 'DELETE' then
        ev_type := 'D:' || pkey_str;
    elsif TG_OP = 'TRUNCATE' then
        ev_type := 'R';
    else
        raise exception 'TG_OP not supported: %', TG_OP;
    end if;

    if current_setting('session_replication_role') = 'local' then
        if TG_WHEN = 'AFTER' or TG_OP = 'TRUNCATE' then
            return null;
        elsif TG_OP = 'DELETE' then
            return OLD;
        else
            return NEW;
        end if;
    elsif do_deny then
        raise exception 'Table ''%.%'' to queue ''%'': change not allowed (%)',
                    TG_TABLE_SCHEMA, TG_TABLE_NAME, qname, TG_OP;
    elsif TG_OP = 'TRUNCATE' then
        perform pgque.insert_event(qname, ev_type, '', ev_extra1, ev_extra2, ev_extra3, ev_extra4);
        return null;
    end if;

    -- process table columns
    declare
        attr record;
        pkey_sql_buf text[];
        qcol text;
        data_sql_buf text[];
        ignore_sql text;
        ignore_sql_buf text[];
        pkey_change_sql text;
        pkey_col_changes int4 := 0;
        valexp text;
    begin
        for attr in
            select k.attnum, k.attname, k.atttypid
                from pg_attribute k
                where k.attrelid = TG_RELID and k.attnum > 0 and not k.attisdropped
                order by k.attnum
        loop
            qcol := quote_ident(attr.attname);
            if attr.attname = any (ignore_list) then
                ignore_sql_buf := array_append(ignore_sql_buf,
                    'select case when rold.' || qcol || ' is null and rnew.' || qcol || ' is null then false'
                        || ' when rold.' || qcol || ' is null or rnew.' || qcol || ' is null then true'
                        || ' else rold.' || qcol || ' <> rnew.' || qcol
                        || ' end as is_changed '
                        || 'from (select $1.*) rold, (select $2.*) rnew');
                continue;
            elsif attr.attname = any (extra_ignore_list) then
                field_sql := array_prepend('select ' || quote_literal(substring(attr.attname from 6))
                                           || '::text as key, (r.' || qcol || field_sql_sfx, field_sql);
                continue;
            end if;

            if attr.atttypid = 'boolean'::regtype::oid then
                valexp := 'case r.' || qcol || ' when true then ''t'' when false then ''f'' else null end';
            else
                valexp := 'r.' || qcol || '::text';
            end if;

            if attr.attname = any (pkey_list) then
                pkey_sql_buf := array_append(pkey_sql_buf,
                        'select case when rold.' || qcol || ' is null and rnew.' || qcol || ' is null then false'
                        || ' when rold.' || qcol || ' is null or rnew.' || qcol || ' is null then true'
                        || ' else rold.' || qcol || ' <> rnew.' || qcol
                        || ' end as is_changed '
                        || 'from (select $1.*) rold, (select $2.*) rnew');
            end if;

            data_sql_buf := array_append(data_sql_buf,
                    'select pgque._urlencode(' || quote_literal(attr.attname)
                    || ') || coalesce(''='' || pgque._urlencode(' || valexp
                    || '), '''') as upair from (select $1.*) r');
        end loop;

        -- SQL to see if pkey columns have changed
        if TG_OP = 'UPDATE' then
            pkey_change_sql := 'select count(1) from (' || array_to_string(pkey_sql_buf, ' union all ')
                            || ') cols where cols.is_changed';
            execute pkey_change_sql using OLD, NEW into pkey_col_changes;
            if pkey_col_changes > 0 then
                raise exception 'primary key update not allowed';
            end if;
        end if;

        -- SQL to see if ignored columns have changed
        if TG_OP = 'UPDATE' and array_length(ignore_list, 1) is not null then
            ignore_sql := 'select count(1) from (' || array_to_string(ignore_sql_buf, ' union all ')
                || ') cols where cols.is_changed';
            execute ignore_sql using OLD, NEW into ignore_col_changes;
        end if;

        -- SQL to load data
        data_sql := 'select array_to_string(array_agg(cols.upair), ''&'') from ('
                 || array_to_string(data_sql_buf, ' union all ') || ') cols';
    end;

    -- render data
    declare
        old_data text;
    begin
        if TG_OP = 'INSERT' then
            execute data_sql using NEW into ev_data;
        elsif TG_OP = 'UPDATE' then

            -- render NEW
            execute data_sql using NEW into ev_data;

            -- render OLD when needed
            if do_backup or array_length(ignore_list, 1) is not null then
                execute data_sql using OLD into old_data;
            end if;

            -- only change was to ignored columns?
            if old_data = ev_data and ignore_col_changes > 0 then
                do_insert := false;
            end if;

            -- is backup needed?
            if do_backup then
                ev_extra2 := old_data;
            end if;
        elsif TG_OP = 'DELETE' then
            execute data_sql using OLD into ev_data;
        end if;
    end;

    -- apply magic args and columns
    declare
        col text;
        val text;
        rmain record;
        sql text;
    begin
        if do_insert and array_length(field_sql, 1) is not null then
            if TG_OP = 'DELETE' then
                rmain := OLD;
            else
                rmain := NEW;
            end if;

            sql := array_to_string(field_sql, ' union all ');
            for col, val in
                execute sql using rmain
            loop
                if col = 'ev_type' then
                    ev_type := val;
                elsif col = 'ev_extra1' then
                    ev_extra1 := val;
                elsif col = 'ev_extra2' then
                    ev_extra2 := val;
                elsif col = 'ev_extra3' then
                    ev_extra3 := val;
                elsif col = 'ev_extra4' then
                    ev_extra4 := val;
                elsif col = 'when' then
                    if val is null then
                        do_insert := false;
                    end if;
                end if;
            end loop;
        end if;
    end;

    -- insert final values
    if do_insert then
        perform pgque.insert_event(qname, ev_type, ev_data, ev_extra1, ev_extra2, ev_extra3, ev_extra4);
    end if;

    if do_skip or TG_WHEN = 'AFTER' or TG_OP = 'TRUNCATE' then
        return null;
    elsif TG_OP = 'DELETE' then
        return OLD;
    else
        return NEW;
    end if;
end;
$$ language plpgsql;

create or replace function pgque._urlencode(val text)
returns text as $$
    select replace(string_agg(pair[1] || regexp_replace(encode(convert_to(pair[2], 'utf8'), 'hex'), '..', E'%\\&', 'g'), ''), '%20', '+')
        from regexp_matches($1, '([-_.a-zA-Z0-9]*)([^-_.a-zA-Z0-9]*)', 'g') pair
$$ language sql strict immutable;

create or replace function pgque.sqltriga() returns trigger as $$
-- ----------------------------------------------------------------------
-- Function: pgque.sqltriga()
--
--      Trigger function that puts row data in SQL-fragment form into queue.
--
-- Purpose:
--      Anciant way to implement replication.
--
-- Trigger parameters:
--      arg1 - queue name
--      argX - any number of optional arg, in any order
--
-- Optional arguments:
--      SKIP                - The actual operation should be skipped (BEFORE trigger)
--      ignore=col1[,col2]  - don't look at the specified arguments
--      pkey=col1[,col2]    - Set pkey fields for the table, autodetection will be skipped
--      backup              - Put urlencoded contents of old row to ev_extra2
--      colname=EXPR        - Override field value with SQL expression.  Can reference table
--                            columns.  colname can be: ev_type, ev_data, ev_extra1 .. ev_extra4
--      when=EXPR           - If EXPR returns false, don't insert event.
--
-- Queue event fields:
--      ev_type      - I/U/D ':' pkey_column_list
--      ev_data      - column values urlencoded
--      ev_extra1    - table name
--      ev_extra2    - optional urlencoded backup
--
-- Regular listen trigger example:
-- >   CREATE TRIGGER triga_nimi AFTER INSERT OR UPDATE ON customer
-- >   FOR EACH ROW EXECUTE PROCEDURE pgque.logutriga('qname');
--
-- Redirect trigger example:
-- >   CREATE TRIGGER triga_nimi BEFORE INSERT OR UPDATE ON customer
-- >   FOR EACH ROW EXECUTE PROCEDURE pgque.logutriga('qname', 'SKIP');
-- ----------------------------------------------------------------------
declare
    qname text;
    ev_type text;
    ev_data text;
    ev_extra1 text;
    ev_extra2 text;
    ev_extra3 text;
    ev_extra4 text;
    do_skip boolean := false;
    do_backup boolean := false;
    do_insert boolean := true;
    do_deny boolean := false;
    extra_ignore_list text[];
    full_ignore_list text[];
    ignore_list text[] := '{}';
    pkey_list text[];
    pkey_str text;
    field_sql_sfx text;
    field_sql text[] := '{}';
    data_sql text;
    ignore_col_changes int4 := 0;
begin
    if TG_NARGS < 1 then
        raise exception 'Trigger needs queue name';
    end if;
    qname := TG_ARGV[0];

    -- standard output
    ev_extra1 := TG_TABLE_SCHEMA || '.' || TG_TABLE_NAME;

    -- prepare to handle magic fields
    field_sql_sfx := ')::text as val from (select $1.*) r';
    extra_ignore_list := array['_pgq_ev_type', '_pgq_ev_extra1', '_pgq_ev_extra2',
                               '_pgq_ev_extra3', '_pgq_ev_extra4']::text[];

    -- parse trigger args
    declare
        got boolean;
        argpair text[];
        i integer;
    begin
        for i in 1 .. TG_NARGS-1 loop
            if TG_ARGV[i] in ('skip', 'SKIP') then
                do_skip := true;
            elsif TG_ARGV[i] = 'backup' then
                do_backup := true;
            elsif TG_ARGV[i] = 'deny' then
                do_deny := true;
            else
                got := false;
                for argpair in select regexp_matches(TG_ARGV[i], '^([^=]+)=(.*)') loop
                    got := true;
                    if argpair[1] = 'pkey' then
                        pkey_str := argpair[2];
                        pkey_list := string_to_array(pkey_str, ',');
                    elsif argpair[1] = 'ignore' then
                        ignore_list := string_to_array(argpair[2], ',');
                    elsif argpair[1] ~ '^ev_(type|extra[1-4])$' then
                        field_sql := array_append(field_sql, 'select ' || quote_literal(argpair[1])
                                                  || '::text as key, (' || argpair[2] || field_sql_sfx);
                    elsif argpair[1] = 'when' then
                        field_sql := array_append(field_sql, 'select ' || quote_literal(argpair[1])
                                                  || '::text as key, (case when (' || argpair[2]
                                                  || ')::boolean then ''proceed'' else null end' || field_sql_sfx);
                    else
                        got := false;
                    end if;
                end loop;
                if not got then
                    raise exception 'bad argument: %', TG_ARGV[i];
                end if;
            end if;
        end loop;
    end;

    full_ignore_list := ignore_list || extra_ignore_list;

    if pkey_str is null then
        select array_agg(pk.attname)
            from (select k.attname from pg_index i, pg_attribute k
                    where i.indrelid = TG_RELID
                        and k.attrelid = i.indexrelid and i.indisprimary
                        and k.attnum > 0 and not k.attisdropped
                    order by k.attnum) pk
            into pkey_list;
        if pkey_list is null then
            pkey_list := '{}';
            pkey_str := '';
        else
            pkey_str := array_to_string(pkey_list, ',');
        end if;
    end if;
    if pkey_str = '' and TG_OP in ('UPDATE', 'DELETE') then
        raise exception 'Update/Delete on table without pkey';
    end if;

    if TG_OP = 'INSERT' then
        ev_type := 'I';
    elsif TG_OP = 'UPDATE' then
        ev_type := 'U';
    elsif TG_OP = 'DELETE' then
        ev_type := 'D';
    elsif TG_OP = 'TRUNCATE' then
        ev_type := 'R';
    else
        raise exception 'TG_OP not supported: %', TG_OP;
    end if;

    if current_setting('session_replication_role') = 'local' then
        if TG_WHEN = 'AFTER' or TG_OP = 'TRUNCATE' then
            return null;
        elsif TG_OP = 'DELETE' then
            return OLD;
        else
            return NEW;
        end if;
    elsif do_deny then
        raise exception 'Table ''%.%'' to queue ''%'': change not allowed (%)',
                    TG_TABLE_SCHEMA, TG_TABLE_NAME, qname, TG_OP;
    elsif TG_OP = 'TRUNCATE' then
        perform pgque.insert_event(qname, ev_type, '', ev_extra1, ev_extra2, ev_extra3, ev_extra4);
        return null;
    end if;

    -- process table columns
    declare
        attr record;
        pkey_sql_buf text[];
        qcol text;
        data_sql_buf text[];
        ignore_sql text;
        ignore_sql_buf text[];
        pkey_change_sql text;
        pkey_col_changes int4 := 0;
        valexp text;
        sql1_buf text[] := '{}'; -- I:cols, U:vals, D:-
        sql2_buf text[] := '{}'; -- I:vals, U:pks, D:pks
        sql1_buf_fallback text[] := '{}';
        val_sql text;
        has_changed boolean;
    begin
        for attr in
            select k.attnum, k.attname, k.atttypid
                from pg_attribute k
                where k.attrelid = TG_RELID and k.attnum > 0 and not k.attisdropped
                order by k.attnum
        loop
            qcol := quote_ident(attr.attname);
            if attr.attname = any (ignore_list) then
                ignore_sql_buf := array_append(ignore_sql_buf,
                    'select case when rold.' || qcol || ' is null and rnew.' || qcol || ' is null then false'
                        || ' when rold.' || qcol || ' is null or rnew.' || qcol || ' is null then true'
                        || ' else rold.' || qcol || ' <> rnew.' || qcol
                        || ' end as is_changed '
                        || 'from (select $1.*) rold, (select $2.*) rnew');
                continue;
            elsif attr.attname = any (extra_ignore_list) then
                field_sql := array_prepend('select ' || quote_literal(substring(attr.attname from 6))
                                           || '::text as key, (r.' || qcol || field_sql_sfx, field_sql);
                continue;
            end if;

            if attr.atttypid = 'boolean'::regtype::oid then
                valexp := 'case r.' || qcol || ' when true then ''t'' when false then ''f'' else null end';
            else
                valexp := 'r.' || qcol || '::text';
            end if;

            if attr.attname = any (pkey_list) then
                pkey_sql_buf := array_append(pkey_sql_buf,
                        'select case when rold.' || qcol || ' is null and rnew.' || qcol || ' is null then false'
                        || ' when rold.' || qcol || ' is null or rnew.' || qcol || ' is null then true'
                        || ' else rold.' || qcol || ' <> rnew.' || qcol
                        || ' end as is_changed '
                        || 'from (select $1.*) rold, (select $2.*) rnew');
                if TG_OP in ('UPDATE', 'DELETE') then
                    sql2_buf := array_append(sql2_buf, 'select ' || quote_literal(qcol)
                        || ' || coalesce(''='' || quote_literal(' || valexp|| '), '' is null'') as val'
                        || ' from (select $1.*) r');
                    if array_length(sql1_buf_fallback, 1) is null then
                        sql1_buf_fallback := array_append(sql1_buf_fallback, 'select ' || quote_literal(qcol || '=')
                            || ' || quote_nullable(' || valexp || ') as val'
                            || ' from (select $1.*) r');
                    end if;
                    continue;
                end if;
            end if;

            if TG_OP = 'INSERT' then
                sql1_buf := array_append(sql1_buf, qcol);
                sql2_buf := array_append(sql2_buf, 'select coalesce(quote_literal(' || valexp || '), ''null'') as val'
                    || ' from (select $1.*) r');
            elsif TG_OP = 'UPDATE' then
                execute 'select quote_nullable(rold.' || qcol || ') <> quote_nullable(rnew.' || qcol || ') as has_changed'
                    || ' from (select $1.*) rold, (select $2.*) rnew'
                    using OLD, NEW into has_changed;
                if has_changed then
                    sql1_buf := array_append(sql1_buf, 'select ' || quote_literal(qcol || '=')
                        || ' || quote_nullable(' || valexp || ') as val'
                        || ' from (select $1.*) r');
                end if;
            end if;
        end loop;

        -- SQL to see if pkey columns have changed
        if TG_OP = 'UPDATE' then
            pkey_change_sql := 'select count(1) from (' || array_to_string(pkey_sql_buf, ' union all ')
                            || ') cols where cols.is_changed';
            execute pkey_change_sql using OLD, NEW into pkey_col_changes;
            if pkey_col_changes > 0 then
                raise exception 'primary key update not allowed';
            end if;
        end if;

        -- SQL to see if ignored columns have changed
        if TG_OP = 'UPDATE' and array_length(ignore_list, 1) is not null then
            ignore_sql := 'select count(1) from (' || array_to_string(ignore_sql_buf, ' union all ')
                || ') cols where cols.is_changed';
            execute ignore_sql using OLD, NEW into ignore_col_changes;
        end if;

        -- SQL to load data
        if TG_OP = 'INSERT' then
            data_sql := 'select array_to_string(array[''('', '
                || quote_literal(array_to_string(sql1_buf, ','))
                || ', '') values ('','
                || '(select array_to_string(array_agg(s.val), '','') from (' || array_to_string(sql2_buf, ' union all ') || ') s)'
                || ', '')'''
                || '], '''')';
        elsif TG_OP = 'UPDATE' then
            if array_length(sql1_buf, 1) is null then
                sql1_buf := sql1_buf_fallback;
            end if;
            data_sql := 'select array_to_string(array['
                || '(select array_to_string(array_agg(s.val), '','') from (' || array_to_string(sql1_buf, ' union all ') || ') s)'
                || ', '' where '','
                || '(select array_to_string(array_agg(s.val), '' and '') from (' || array_to_string(sql2_buf, ' union all ') || ') s)'
                || '], '''')';
        else
            data_sql := 'select array_to_string(array['
                || '(select array_to_string(array_agg(s.val), '' and '') from (' || array_to_string(sql2_buf, ' union all ') || ') s)'
                || '], '''')';
        end if;
    end;

    -- render data
    declare
        old_data text;
    begin
        if TG_OP = 'INSERT' then
            execute data_sql using NEW into ev_data;
        elsif TG_OP = 'UPDATE' then

            -- render NEW
            execute data_sql using NEW into ev_data;

            -- render OLD when needed
            if do_backup or array_length(ignore_list, 1) is not null then
                execute data_sql using OLD into old_data;
            end if;

            -- only change was to ignored columns?
            if old_data = ev_data and ignore_col_changes > 0 then
                do_insert := false;
            end if;

            -- is backup needed?
            if do_backup then
                ev_extra2 := old_data;
            end if;
        elsif TG_OP = 'DELETE' then
            execute data_sql using OLD into ev_data;
        end if;
    end;

    -- apply magic args and columns
    declare
        col text;
        val text;
        rmain record;
        sql text;
    begin
        if do_insert and array_length(field_sql, 1) is not null then
            if TG_OP = 'DELETE' then
                rmain := OLD;
            else
                rmain := NEW;
            end if;

            sql := array_to_string(field_sql, ' union all ');
            for col, val in
                execute sql using rmain
            loop
                if col = 'ev_type' then
                    ev_type := val;
                elsif col = 'ev_extra1' then
                    ev_extra1 := val;
                elsif col = 'ev_extra2' then
                    ev_extra2 := val;
                elsif col = 'ev_extra3' then
                    ev_extra3 := val;
                elsif col = 'ev_extra4' then
                    ev_extra4 := val;
                elsif col = 'when' then
                    if val is null then
                        do_insert := false;
                    end if;
                end if;
            end loop;
        end if;
    end;

    -- insert final values
    if do_insert then
        perform pgque.insert_event(qname, ev_type, ev_data, ev_extra1, ev_extra2, ev_extra3, ev_extra4);
    end if;

    if do_skip or TG_WHEN = 'AFTER' or TG_OP = 'TRUNCATE' then
        return null;
    elsif TG_OP = 'DELETE' then
        return OLD;
    else
        return NEW;
    end if;
end;
$$ language plpgsql;

-- ======================================================================
-- Section 5: Default grants (derived from PgQ)
-- Origin: pgq/structure/grants.sql
-- PgQue transformations: pgq_reader/writer/admin → pgque_reader/writer/admin
-- ======================================================================



grant usage on schema pgque to public;

-- old default grants
grant select on table pgque.consumer to public;
grant select on table pgque.queue to public;
grant select on table pgque.tick to public;
grant select on table pgque.queue to public;
grant select on table pgque.subscription to public;
grant select on table pgque.event_template to public;
grant select on table pgque.retry_queue to public;

-- ======================================================================
-- Section 6: pgque additions (NEW — not derived from PgQ)
-- ======================================================================

-- pgque-additions/config.sql
-- pgque.config — singleton configuration table
-- Copyright 2026 Nikolay Samokhvalov. Apache-2.0 license.

create table if not exists pgque.config (
    singleton       bool primary key default true check (singleton),
    ticker_job_id   bigint,
    maint_job_id    bigint,
    scheduler       text
        constraint config_scheduler_check
        check (scheduler in ('pg_cron', 'pg_timetable')),
    tick_period_ms  integer not null default 100
        constraint config_tick_period_ms_check
        check (
            tick_period_ms between 1 and 1000
            and case
                when tick_period_ms between 1 and 1000 then 1000 % tick_period_ms = 0
                else false
            end
        ),
    installed_at    timestamptz not null default clock_timestamp()
);

-- Idempotent insert
insert into pgque.config (singleton) values (true)
on conflict (singleton) do nothing;

-- Add tick_period_ms on upgrade from a pre-tick-period install.
do $$
begin
    if not exists (
        select 1 from information_schema.columns
        where table_schema = 'pgque' and table_name = 'config'
          and column_name = 'scheduler'
    ) then
        alter table pgque.config
            add column scheduler text;
    end if;

    alter table pgque.config
        drop constraint if exists config_scheduler_check;
    alter table pgque.config
        add constraint config_scheduler_check
        check (scheduler in ('pg_cron', 'pg_timetable'));

    if not exists (
        select 1 from information_schema.columns
        where table_schema = 'pgque' and table_name = 'config'
          and column_name = 'tick_period_ms'
    ) then
        alter table pgque.config
            add column tick_period_ms integer not null default 100;
    end if;

    -- v0.2.0 safety: ticker_loop runs within pg_cron's 1000 ms slot and uses
    -- integer iteration counts, so only exact divisors of 1000 produce the
    -- reported cadence. Normalize any pre-constraint experimental value before
    -- tightening the check.
    update pgque.config
       set tick_period_ms = 100
     where not case
        when tick_period_ms between 1 and 1000 then 1000 % tick_period_ms = 0
        else false
     end;

    alter table pgque.config
        drop constraint if exists config_tick_period_ms_check;
    alter table pgque.config
        add constraint config_tick_period_ms_check
        check (
            tick_period_ms between 1 and 1000
            and case
                when tick_period_ms between 1 and 1000 then 1000 % tick_period_ms = 0
                else false
            end
        );
end $$;

-- pgque-additions/queue_max_retries.sql
-- Add queue_max_retries column to pgque.queue
-- Copyright 2026 Nikolay Samokhvalov. Apache-2.0 license.
--
-- The queue table is defined in PgQ's tables.sql.  After the transformed
-- PgQ schema is installed, we add this pgque-specific column.

do $$
begin
    if not exists (
        select 1 from information_schema.columns
        where table_schema = 'pgque' and table_name = 'queue'
        and column_name = 'queue_max_retries'
    ) then
        alter table pgque.queue add column queue_max_retries int4;
    end if;
end $$;

-- Override set_queue_config to also accept queue_max_retries.
--
-- #100: validate parameter values before writing them to pgque.queue.
-- The base PgQ implementation accepts any string PostgreSQL can cast to the
-- column type, so a typo like ticker_max_count=0 or rotation_period=-1h
-- silently produced broken ticker / rotation behavior. Reject nonsensical
-- values up front with a clear error.
create or replace function pgque.set_queue_config(
    x_queue_name    text,
    x_param_name    text,
    x_param_value   text)
returns integer as $$
declare
    v_param_name    text;
    v_int_val       int8;
    v_interval_val  interval;
begin
    -- discard NULL input
    if x_queue_name is null or x_param_name is null then
        raise exception 'Invalid NULL value';
    end if;

    -- check if queue exists
    perform 1 from pgque.queue where queue_name = x_queue_name;
    if not found then
        raise exception 'No such event queue';
    end if;

    -- check if valid parameter name
    v_param_name := 'queue_' || x_param_name;
    if v_param_name not in (
        'queue_ticker_max_count',
        'queue_ticker_max_lag',
        'queue_ticker_idle_period',
        'queue_ticker_paused',
        'queue_rotation_period',
        'queue_external_ticker',
        'queue_max_retries')
    then
        raise exception 'cannot change parameter "%s"', x_param_name;
    end if;

    -- Per-parameter semantic validation (#100). Type errors (non-numeric for
    -- integer params, non-interval for interval params) still surface as
    -- PostgreSQL cast errors during the UPDATE; this block adds the
    -- range/sign checks that PG cannot infer from the column type alone.
    -- NULL values pass through to reset the column to its DEFAULT.
    if x_param_value is not null then
        case v_param_name
            when 'queue_max_retries' then
                v_int_val := x_param_value::int8;
                if v_int_val < 0 then
                    raise exception 'set_queue_config: max_retries must be >= 0, got %', v_int_val;
                end if;
            when 'queue_ticker_max_count' then
                v_int_val := x_param_value::int8;
                if v_int_val <= 0 then
                    raise exception 'set_queue_config: ticker_max_count must be > 0, got %', v_int_val;
                end if;
            when 'queue_ticker_max_lag' then
                v_interval_val := x_param_value::interval;
                if v_interval_val <= interval '0' then
                    raise exception 'set_queue_config: ticker_max_lag must be > 0, got %', v_interval_val;
                end if;
            when 'queue_ticker_idle_period' then
                v_interval_val := x_param_value::interval;
                if v_interval_val <= interval '0' then
                    raise exception 'set_queue_config: ticker_idle_period must be > 0, got %', v_interval_val;
                end if;
            when 'queue_rotation_period' then
                v_interval_val := x_param_value::interval;
                if v_interval_val <= interval '0' then
                    raise exception 'set_queue_config: rotation_period must be > 0, got %', v_interval_val;
                end if;
            else
                -- queue_ticker_paused / queue_external_ticker: bool, validated by cast.
                null;
        end case;
    end if;

    execute 'update pgque.queue set '
        || v_param_name || ' = '
        || case when x_param_value is null then 'DEFAULT' else quote_literal(x_param_value) end
        || ' where queue_name = ' || quote_literal(x_queue_name);

    return 1;
end;
$$ language plpgsql security definer set search_path = pgque, pg_catalog, pg_temp;

-- pgque-additions/lifecycle.sql
-- pgque lifecycle functions
-- Copyright 2026 Nikolay Samokhvalov. Apache-2.0 license.

-- pgque.ticker_loop()
--
-- Sub-second tick driver: runs inside one pg_cron slot (1 second cadence) and
-- internally invokes pgque.ticker() at the rate configured in
-- pgque.config.tick_period_ms (default 100 ms = 10 ticks/sec).
--
-- Implemented as a PROCEDURE so it can `commit` between iterations: every
-- pgque.ticker() call thereby gets its own transaction and the per-iteration
-- xmin is released, preserving the rotation behaviour the metadata tables
-- depend on.
-- Note: a procedure that uses COMMIT cannot also carry a SET clause (Postgres
-- restriction), so search_path is not pinned at the procedure level.  All
-- references inside the body are fully schema-qualified, and the procedure
-- only invokes SECURITY DEFINER functions (pgque.ticker / pgque.config) that
-- pin their own search_path. ticker_loop itself is SECURITY INVOKER and
-- callable only by pgque_admin / superuser (see grants below).
--
-- statement_timeout: NOT enforced from inside this procedure. Two reasons:
-- (a) statement_timeout is a top-level-statement timer — the CALL is the
--     statement, and its timer is fixed at invocation, so set_config inside
--     the body changes the GUC value but does not restart or apply the
--     timer to mid-procedure work; pg_sleep / ticker() run unguarded.
-- (b) the obvious workaround of "SET statement_timeout = ...; CALL ..." in
--     the pg_cron command is rejected at runtime: pg_cron concatenates the
--     two statements into one multi-statement transaction, and the
--     procedure's COMMIT then raises "invalid transaction termination".
-- The loop's clock_timestamp()-based budget below limits how many additional
-- iterations a slow run can chain together, but it cannot cancel a stuck
-- ticker() call. A hung ticker() will pin the pg_cron worker until an admin
-- pg_cancel_backend()s it. ticker() is short, well-trodden, and has no
-- code paths that block indefinitely under normal operation; we accept the
-- residual risk rather than ship a guardrail that doesn't actually fire.
create or replace procedure pgque.ticker_loop()
language plpgsql
as $$
declare
    v_period_ms     integer;
    v_window_ms     constant integer := 1000;
    v_started_at    timestamptz := clock_timestamp();
    v_elapsed_ms    double precision;
    v_iter_budget   integer;
    i               integer;
begin
    select tick_period_ms into v_period_ms from pgque.config;
    if v_period_ms is null or v_period_ms < 1 then
        v_period_ms := 100;
    end if;
    if v_period_ms > v_window_ms then
        v_period_ms := v_window_ms;
    end if;

    v_iter_budget := greatest(1, v_window_ms / v_period_ms);

    for i in 1 .. v_iter_budget loop
        perform pgque.ticker();
        commit;

        if i = v_iter_budget then
            exit;
        end if;

        v_elapsed_ms := extract(epoch from (clock_timestamp() - v_started_at)) * 1000.0;
        if v_elapsed_ms + v_period_ms >= v_window_ms then
            exit;
        end if;

        perform pg_sleep(v_period_ms / 1000.0);
    end loop;
end;
$$;

/*
 * pgque.retry_events_loop() -- drain due retry events across up to 100 passes
 * (1,000 events) within an 18-second wall-clock budget, committing after every
 * pass so completed passes are never rolled back on a later failure, re-queued
 * events become visible to ticker() immediately, and xmin is never pinned.
 * SECURITY INVOKER (cannot pin search_path on a COMMIT-bearing procedure);
 * references are fully schema-qualified and execute is granted only to
 * pgque_admin (roles.sql).
 */
create or replace procedure pgque.retry_events_loop()
language plpgsql
as $$
declare
    v_deadline timestamptz := pg_catalog.clock_timestamp() + pg_catalog.make_interval(secs => 18);
    v_moved integer;
    i integer;
begin
    for i in 1 .. 100 loop
        if pg_catalog.clock_timestamp() >= v_deadline then
            exit;
        end if;

        /* Bound lock waits inside each 10-event pass so a blocked pass fails
           fast instead of stalling scheduled runs indefinitely. */
        perform pg_catalog.set_config('lock_timeout', '5s', true);
        select pgque.maint_retry_events() into v_moved;
        commit;

        if coalesce(v_moved, 0) = 0 then
            exit;
        end if;
    end loop;
end;
$$;

-- pgque.set_tick_period_ms(ms)
--
-- Configure how often pgque.ticker_loop() invokes pgque.ticker(). Default is
-- 100 ms (10 ticks/sec). Lower values cut producer→consumer latency for non-LISTEN
-- consumers; higher values reduce WAL volume and metadata churn.
--
-- Takes effect on the next pg_cron slot (≤1 s) without rescheduling.
create or replace function pgque.set_tick_period_ms(p_period_ms integer)
returns integer as $$
begin
    -- 1..1000 ms and an exact divisor of the 1000 ms pg_cron slot: ticker_loop
    -- uses integer iteration counts, so arbitrary values (for example 251 or
    -- 750) would report an ideal cadence that cannot actually run in one slot.
    -- Reject them rather than silently flooring the effective rate.
    if p_period_ms is null or p_period_ms < 1 or p_period_ms > 1000 then
        raise exception 'tick_period_ms must be an exact divisor of 1000 between 1 and 1000 (got %)',
            coalesce(p_period_ms::text, 'NULL');
    end if;
    if 1000 % p_period_ms <> 0 then
        raise exception 'tick_period_ms must be an exact divisor of 1000 between 1 and 1000 (got %)',
            p_period_ms;
    end if;
    update pgque.config set tick_period_ms = p_period_ms;
    return p_period_ms;
end;
$$ language plpgsql security definer set search_path = pgque, pg_catalog, pg_temp;

create or replace function pgque.start()
returns void as $$
declare
    v_ticker_id bigint;
    v_retry_id bigint;
    v_maint_id bigint;
    v_step2_id bigint;
    v_dbname text;
    v_period_ms integer;
begin
    -- pg_cron is optional; start() specifically requires it because it schedules jobs.
    if not exists (select 1 from pg_extension where extname = 'pg_cron') then
        raise exception 'pg_cron extension is not installed. '
            'PgQue itself works without pg_cron, but pgque.start() schedules cron jobs. '
            'Install pg_cron first, or run pgque.ticker() and pgque.maint() manually.';
    end if;

    -- Idempotent: stop existing jobs first
    perform pgque.stop_timetable();
    perform pgque.stop();

    v_dbname := current_database();
    select tick_period_ms into v_period_ms from pgque.config;

    -- Ticker: pg_cron fires every 1 second; pgque.ticker_loop() then
    -- internally re-ticks at pgque.config.tick_period_ms cadence (default
    -- 100 ms = 10 ticks/sec). Tune via pgque.set_tick_period_ms(ms).
    --
    -- Bare CALL: NO `SET statement_timeout = ...;` prefix. pg_cron
    -- concatenates SET + CALL into one multi-statement transaction, and a
    -- procedure that issues COMMIT inside that wrapper raises "invalid
    -- transaction termination". See ticker_loop's source comment for the
    -- full reasoning on why a per-iteration statement_timeout cannot be
    -- enforced from inside the procedure either.
    select cron.schedule_in_database(
        'pgque_ticker',
        '1 second',
        $sql$CALL pgque.ticker_loop()$sql$,
        v_dbname
    ) into v_ticker_id;

    -- Retry events: every 30 seconds (move nack'd events from the retry
    -- queue back into the main event stream for the next tick). Bare CALL
    -- mirrors ticker_loop(): retry_events_loop() commits each 10-event pass
    -- inside an 18s wall-clock budget.
    select cron.schedule_in_database(
        'pgque_retry_events',
        '30 seconds',
        $sql$CALL pgque.retry_events_loop()$sql$,
        v_dbname
    ) into v_retry_id;

    -- Maintenance: every 30 seconds (rotation step 1 and vacuum).
    select cron.schedule_in_database(
        'pgque_maint',
        '30 seconds',
        $sql$SET statement_timeout = '25s'; SELECT pgque.maint()$sql$,
        v_dbname
    ) into v_maint_id;

    -- Rotation step2: every 10 seconds, SEPARATE transaction from step1.
    -- PgQ requires step1 and step2 in different transactions so that
    -- step2's txid is guaranteed to be visible to all new transactions.
    select cron.schedule_in_database(
        'pgque_rotate_step2',
        '10 seconds',
        $sql$SELECT pgque.maint_rotate_tables_step2()$sql$,
        v_dbname
    ) into v_step2_id;

    -- Store job IDs in config (retry + rotate_step2 unscheduled by name)
    update pgque.config
    set ticker_job_id = v_ticker_id,
        maint_job_id = v_maint_id,
        scheduler = 'pg_cron';

    raise notice 'pgque started: ticker=% (% ticks/sec), retry_events=%, maint=%, rotate_step2=%',
        v_ticker_id, (1000.0 / v_period_ms)::numeric(10, 2),
        v_retry_id, v_maint_id, v_step2_id;
end;
$$ language plpgsql security definer set search_path = pgque, pg_catalog, pg_temp;

create or replace function pgque.stop()
returns void as $$
declare
    v_ticker_id bigint;
    v_maint_id bigint;
    v_has_pgcron bool;
    v_scheduler text;
begin
    -- Read current job IDs
    select ticker_job_id, maint_job_id, scheduler
    into v_ticker_id, v_maint_id, v_scheduler
    from pgque.config;

    -- stop() is the generic PgQue stop entrypoint; delegate when pg_timetable
    -- owns the active jobs.
    if v_scheduler = 'pg_timetable' then
        perform pgque.stop_timetable();
        return;
    end if;

    -- Check if pg_cron is available
    select exists (select 1 from pg_extension where extname = 'pg_cron')
    into v_has_pgcron;

    if v_has_pgcron and (v_scheduler is null or v_scheduler = 'pg_cron') then
        -- Unschedule ticker if it exists; ignore only genuinely absent stale IDs.
        if v_ticker_id is not null then
            begin
                perform cron.unschedule(v_ticker_id);
            exception when others then
                if exists (select 1 from cron.job where jobid = v_ticker_id) then
                    raise;
                end if;
                raise notice 'pgque.stop: ticker job % not found (stale config cleared: %)', v_ticker_id, sqlerrm;
            end;
        end if;

        -- Unschedule maint if it exists; ignore only genuinely absent stale IDs.
        if v_maint_id is not null then
            begin
                perform cron.unschedule(v_maint_id);
            exception when others then
                if exists (select 1 from cron.job where jobid = v_maint_id) then
                    raise;
                end if;
                raise notice 'pgque.stop: maint job % not found (stale config cleared: %)', v_maint_id, sqlerrm;
            end;
        end if;

        -- Unschedule retry_events by name (job ID not stored in config).
        -- Ignore if job doesn't exist (first run or already removed).
        begin
            perform cron.unschedule('pgque_retry_events');
        exception when others then
            raise notice 'pgque.stop: retry_events job not found (OK on first install)';
        end;

        -- Unschedule rotate_step2 by name (job ID not stored in config)
        -- Ignore if job doesn't exist (first run or already removed)
        begin
            perform cron.unschedule('pgque_rotate_step2');
        exception when others then
            raise notice 'pgque.stop: rotate_step2 job not found (OK on first install)';
        end;
    end if;

    -- Clear pg_cron job IDs (only when scheduler is pg_cron or unset).
    update pgque.config
    set ticker_job_id = null,
        maint_job_id = null,
        scheduler = null
    where scheduler is null or scheduler = 'pg_cron';
end;
$$ language plpgsql security definer set search_path = pgque, pg_catalog, pg_temp;


create or replace function pgque.start_timetable(i_ticks_per_second integer default 10)
returns void as $$
declare
    v_ticker_id bigint;
    v_retry_id bigint;
    v_maint_id bigint;
    v_step2_id bigint;
    v_period_ms integer;
    v_timetable_owner oid;
    v_add_job_reg regprocedure;
    v_delete_job_reg regprocedure;
    v_owner_super bool;
begin
    -- pg_timetable is optional and external (standalone scheduler). It creates
    -- the timetable schema on first run; PgQue only needs its SQL API here.
    if to_regnamespace('timetable') is null then
        raise exception 'pg_timetable schema/API is not installed. '
            'Run pg_timetable against this database first, or use pgque.start() for pg_cron.';
    end if;

    -- Support both modern pg_timetable (12-argument add_job with job_on_error)
    -- and older v4-style installs (11-argument add_job). The named-argument
    -- calls below only use parameters common to both versions.
    v_add_job_reg := coalesce(
        to_regprocedure('timetable.add_job(text,timetable.cron,text,jsonb,timetable.command_kind,text,integer,boolean,boolean,boolean,boolean,text)'),
        to_regprocedure('timetable.add_job(text,timetable.cron,text,jsonb,timetable.command_kind,text,integer,boolean,boolean,boolean,boolean)')
    );
    v_delete_job_reg := to_regprocedure('timetable.delete_job(text)');
    if v_add_job_reg is null or v_delete_job_reg is null then
        raise exception 'pg_timetable schema/API is not installed. '
            'Run pg_timetable against this database first, or use pgque.start() for pg_cron.';
    end if;

    -- start_timetable() is SECURITY DEFINER, so do not invoke arbitrary code
    -- from any schema named "timetable". Trust only a pg_timetable schema owned
    -- by the PgQue owner or by a superuser, and require the called functions to
    -- share that owner. This prevents a low-privilege fake timetable schema from
    -- becoming a definer-privilege trampoline.
    select nspowner into v_timetable_owner
    from pg_namespace where oid = 'timetable'::regnamespace;
    select rolsuper into v_owner_super
    from pg_roles where oid = v_timetable_owner;
    if v_timetable_owner <> current_user::regrole and not coalesce(v_owner_super, false) then
        raise exception 'untrusted pg_timetable schema owner: %', v_timetable_owner::regrole;
    end if;
    if exists (
        select 1
        from pg_proc
        where oid in (v_add_job_reg::oid, v_delete_job_reg::oid)
          and proowner <> v_timetable_owner
    ) then
        raise exception 'untrusted pg_timetable API owner: add_job/delete_job must be owned by timetable schema owner';
    end if;

    if i_ticks_per_second is null or i_ticks_per_second < 1 or i_ticks_per_second > 1000
       or 1000 % i_ticks_per_second <> 0 then
        raise exception 'ticks_per_second must be an exact divisor of 1000 between 1 and 1000 (got %)',
            coalesce(i_ticks_per_second::text, 'NULL');
    end if;

    v_period_ms := 1000 / i_ticks_per_second;
    perform pgque.set_tick_period_ms(v_period_ms);

    -- Idempotent: remove any old PgQue jobs from both schedulers.  This avoids
    -- double-ticking if an operator switches from pg_cron to pg_timetable.
    perform pgque.stop_timetable();
    perform pgque.stop();

    execute $sql$
        select timetable.add_job(
            job_name => 'pgque_ticker',
            job_schedule => '@every 1 second'::timetable.cron,
            job_command => 'CALL pgque.ticker_loop()',
            job_kind => 'SQL'::timetable.command_kind,
            job_max_instances => 1,
            job_ignore_errors => false
        )
    $sql$ into v_ticker_id;

    execute $sql$
        select timetable.add_job(
            job_name => 'pgque_retry_events',
            job_schedule => '@every 30 seconds'::timetable.cron,
            job_command => 'CALL pgque.retry_events_loop()',
            job_kind => 'SQL'::timetable.command_kind,
            job_max_instances => 1,
            job_ignore_errors => false
        )
    $sql$ into v_retry_id;

    /* retry_events_loop() issues COMMIT between passes, which requires
       autonomous execution outside pg_timetable's chain transaction block. */
    execute $sql$
        update timetable.task
        set autonomous = true
        where chain_id = $1
    $sql$ using v_retry_id;

    execute $sql$
        select timetable.add_job(
            job_name => 'pgque_maint',
            job_schedule => '@every 30 seconds'::timetable.cron,
            job_command => 'select pgque.maint()',
            job_kind => 'SQL'::timetable.command_kind,
            job_max_instances => 1,
            job_ignore_errors => false
        )
    $sql$ into v_maint_id;

    execute $sql$
        select timetable.add_job(
            job_name => 'pgque_rotate_step2',
            job_schedule => '@every 10 seconds'::timetable.cron,
            job_command => 'select pgque.maint_rotate_tables_step2()',
            job_kind => 'SQL'::timetable.command_kind,
            job_max_instances => 1,
            job_ignore_errors => false
        )
    $sql$ into v_step2_id;

    update pgque.config
    set ticker_job_id = v_ticker_id,
        maint_job_id = v_maint_id,
        scheduler = 'pg_timetable';

    raise notice 'pgque started with pg_timetable: ticker=% (% ticks/sec), retry_events=%, maint=%, rotate_step2=%',
        v_ticker_id, i_ticks_per_second, v_retry_id, v_maint_id, v_step2_id;
end;
$$ language plpgsql security definer set search_path = pgque, pg_catalog, pg_temp;

create or replace function pgque.stop_timetable()
returns void as $$
declare
    v_has_timetable bool;
    v_timetable_owner oid;
    v_delete_job_reg regprocedure;
    v_owner_super bool;
    v_scheduler text;
begin
    select scheduler into v_scheduler from pgque.config;

    v_has_timetable := to_regnamespace('timetable') is not null
        and to_regprocedure('timetable.delete_job(text)') is not null;

    if v_has_timetable then
        v_delete_job_reg := to_regprocedure('timetable.delete_job(text)');
        select nspowner into v_timetable_owner
        from pg_namespace where oid = 'timetable'::regnamespace;
        select rolsuper into v_owner_super
        from pg_roles where oid = v_timetable_owner;
        if v_timetable_owner <> current_user::regrole and not coalesce(v_owner_super, false) then
            if v_scheduler = 'pg_timetable' then
                raise exception 'untrusted pg_timetable schema owner: %', v_timetable_owner::regrole;
            end if;
            return;
        end if;
        if exists (
            select 1
            from pg_proc
            where oid = v_delete_job_reg::oid
              and proowner <> v_timetable_owner
        ) then
            if v_scheduler = 'pg_timetable' then
                raise exception 'untrusted pg_timetable API owner: delete_job must be owned by timetable schema owner';
            end if;
            return;
        end if;

        -- delete_job(name) returns false when absent; no exception noise needed.
        execute $sql$select timetable.delete_job('pgque_ticker')$sql$;
        execute $sql$select timetable.delete_job('pgque_retry_events')$sql$;
        execute $sql$select timetable.delete_job('pgque_maint')$sql$;
        execute $sql$select timetable.delete_job('pgque_rotate_step2')$sql$;
    end if;

    update pgque.config
    set ticker_job_id = null,
        maint_job_id = null,
        scheduler = null
    where scheduler = 'pg_timetable';
end;
$$ language plpgsql security definer set search_path = pgque, pg_catalog, pg_temp;

create or replace function pgque.uninstall()
returns void as $$
begin
    /* Extension installs (pg_tle) must go through the extension machinery:
       dropping the schema under the extension errors with a confusing
       dependency message. */
    if exists (select 1 from pg_catalog.pg_extension where extname = 'pgque') then
        raise exception 'pgque is installed as an extension; run: '
            'drop extension pgque cascade; (for pg_tle installs, use '
            'sql/pgque-tle-uninstall.sql to also unregister from pg_tle)';
    end if;
    -- Stop pg_cron jobs before dropping the schema.
    if exists (select 1 from pg_extension where extname = 'pg_cron') then
        perform pgque.stop();
    end if;
    if to_regnamespace('timetable') is not null then
        perform pgque.stop_timetable();
    end if;
    -- Drop everything
    drop schema pgque cascade;
    -- Note: roles are not dropped here (they may be in use by other databases)
    raise notice 'pgque uninstalled. Run DROP ROLE IF EXISTS pgque_reader, pgque_writer, pgque_admin; manually if needed.';
end;
$$ language plpgsql security definer set search_path = pgque, pg_catalog, pg_temp;

create or replace function pgque.version()
returns text as $$
begin
    /* Devel builds carry a '-devel' version; a release stamp replaces this
       literal with the release version, then a follow-up restores '-devel'.
       transform.sh reads this literal, so keep it a valid semver string. */
    return '0.3.0-devel';
end;
$$ language plpgsql security definer set search_path = pgque, pg_catalog, pg_temp;

create or replace function pgque.status()
returns table (
    component text,
    status text,
    detail text
) as $$
begin
    -- PostgreSQL version
    return query select 'postgresql'::text, 'info'::text, pg_catalog.version()::text;

    -- pgque version
    return query select 'pgque'::text, 'info'::text, pgque.version();

    -- Scheduler status (new summary row).
    return query
    select 'scheduler'::text,
        coalesce(c.scheduler, 'manual')::text,
        format('ticker_job_id=%s, maint_job_id=%s, tick_period_ms=%s (%s ticks/sec)',
            coalesce(c.ticker_job_id::text, 'NULL'),
            coalesce(c.maint_job_id::text, 'NULL'),
            c.tick_period_ms,
            (1000.0 / c.tick_period_ms)::numeric(10, 2))
    from pgque.config c;

    -- Backward-compatible rows retained for scripts that parse status() by
    -- component name.
    return query
    select 'ticker'::text,
        case when c.ticker_job_id is not null then 'scheduled' else 'stopped' end,
        case when c.ticker_job_id is not null
            then format('scheduler=%s, job_id=%s, tick_period_ms=%s (%s ticks/sec)',
                coalesce(c.scheduler, 'manual'),
                c.ticker_job_id,
                c.tick_period_ms,
                (1000.0 / c.tick_period_ms)::numeric(10, 2))
            else format('not scheduled (tick_period_ms=%s)', c.tick_period_ms)
        end
    from pgque.config c;

    return query
    select 'maintenance'::text,
        case when c.maint_job_id is not null then 'scheduled' else 'stopped' end,
        case when c.maint_job_id is not null
            then format('scheduler=%s, job_id=%s', coalesce(c.scheduler, 'manual'), c.maint_job_id)
            else 'not scheduled'
        end
    from pgque.config c;

    if not exists (select 1 from pg_extension where extname = 'pg_cron') then
        return query select 'pg_cron'::text, 'unavailable'::text,
            'use pgque.start_timetable() for pg_timetable, or call pgque.ticker() / pgque.maint() manually'::text;
    end if;

    if to_regnamespace('timetable') is null then
        return query select 'pg_timetable'::text, 'unavailable'::text,
            'run pg_timetable against this database, then call pgque.start_timetable()'::text;
    end if;

    -- Queue count
    return query select 'queues'::text, 'info'::text,
        (select count(*)::text from pgque.queue) || ' queues configured';

    -- Consumer count
    return query select 'consumers'::text, 'info'::text,
        (select count(*)::text from pgque.subscription) || ' active subscriptions';
end;
$$ language plpgsql security definer set search_path = pgque, pg_catalog, pg_temp;

-- pgque-additions/tick_helpers.sql
-- pgque tick helpers
-- Copyright 2026 Nikolay Samokhvalov. Apache-2.0 license.
--
-- pgque.force_next_tick(queue) is the clearer name for the inherited
-- PgQ helper pgque.force_tick(queue). They share one body (this function
-- delegates to pgque.force_tick) so behavior is identical and there is no
-- drift risk.
--
-- Why "force_next_tick"? The name says this affects the next ticker pass:
-- the function bumps the queue's event sequence past the ticker_max_count
-- threshold so the next pgque.ticker() call sees plenty of "new" events
-- and skips the throttle. It does NOT insert a tick by itself. The
-- canonical idiom is the pair:
--
--     select pgque.force_next_tick('q'); -- force next ticker pass
--     select pgque.ticker();             -- materialise the tick
--
-- The historical name pgque.force_tick is misleading: it suggests the
-- function inserts a tick row directly, which it does not. force_tick
-- stays as a permanent alias for backward compatibility (it is the
-- upstream PgQ name, in use since the Skype/Marko Kreen era ~2007).

create or replace function pgque.force_next_tick(i_queue_name text)
returns bigint as $$
-- ----------------------------------------------------------------------
-- Function: pgque.force_next_tick(1)
--
--      Force the NEXT pgque.ticker() call to insert a tick by bumping the
--      queue's event sequence past ticker_max_count / ticker_max_lag
--      thresholds.
--
--      Bumps queue_event_seq by ticker_max_count * 2 + 1000 to simulate
--      a burst of events. Does NOT insert a tick itself — callers must
--      invoke pgque.ticker() (or pgque.ticker(queue)) afterwards.
--
-- Parameters:
--      i_queue_name     - Name of the queue
--
-- Returns:
--      Currently last tick id (the most recent EXISTING tick on the
--      queue, not a newly created one).
-- ----------------------------------------------------------------------
begin
    return pgque.force_tick(i_queue_name);
end;
$$ language plpgsql security definer set search_path = pgque, pg_catalog, pg_temp;

-- force_next_tick is admin-only (matches force_tick). The schema-wide
-- "grant execute on all functions … to pgque_admin" earlier in the
-- install handles the grant; the schema-wide revoke from PUBLIC at
-- the bottom of the install handles the lockdown. Nothing extra to
-- emit here.

-- pgque-additions/roles.sql
-- pgque security roles
-- Copyright 2026 Nikolay Samokhvalov. Apache-2.0 license.

-- Create roles idempotently.
do $$
begin
    if not exists (select from pg_roles where rolname = 'pgque_reader') then
        create role pgque_reader;
    end if;
    if not exists (select from pg_roles where rolname = 'pgque_writer') then
        create role pgque_writer;
    end if;
    if not exists (select from pg_roles where rolname = 'pgque_admin') then
        create role pgque_admin;
    end if;
end $$;

-- Role hierarchy: pgque_admin inherits both pgque_reader and pgque_writer.
-- pgque_reader and pgque_writer are SIBLINGS, not parent/child — this matches
-- upstream PgQ's `create role pgq_admin in role pgq_reader, pgq_writer;`
-- model.
--
-- Why siblings, not writer-inherits-reader: a producer-only role MUST NOT be
-- able to call consumer-side primitives like finish_batch / ack / next_batch.
-- Otherwise any role that can pgque.send() can also ack any consumer's batch
-- by id (issue #102) and read/mutate other consumers' active batches
-- (issue #106). Apps that both produce and consume must be granted BOTH
-- pgque_reader and pgque_writer explicitly.
--
-- Upgrade path (CRITICAL): pre-#163 installs granted pgque_reader to
-- pgque_writer. Postgres does NOT revoke prior role grants on re-install,
-- so we must do it explicitly. Without this, in-place upgrades silently
-- retain the vulnerable inheritance and the security fix is a no-op.
do $$
begin
    if pg_has_role('pgque_writer', 'pgque_reader', 'member') then
        revoke pgque_reader from pgque_writer;
    end if;
end $$;

-- Grant role hierarchy idempotently. Use explicit membership checks instead
-- of GRANT IF NOT EXISTS so this stays compatible with PG14/15.
do $$
begin
    if not pg_has_role('pgque_admin', 'pgque_reader', 'member') then
        grant pgque_reader to pgque_admin;
    end if;
    if not pg_has_role('pgque_admin', 'pgque_writer', 'member') then
        grant pgque_writer to pgque_admin;
    end if;
end $$;

-- ---------------------------------------------------------------------------
-- Reader: consume events. Includes batch processing primitives — registering
-- consumers, opening/closing batches, retrying events. Mirrors PgQ's
-- pgq_reader role.
-- ---------------------------------------------------------------------------
grant usage on schema pgque to pgque_reader;
grant select on all tables in schema pgque to pgque_reader;

-- get_queue_info — 0-arg (all queues) and 1-arg (single queue)
grant execute on function pgque.get_queue_info() to pgque_reader;
grant execute on function pgque.get_queue_info(text) to pgque_reader;

-- get_consumer_info — 0-arg, 1-arg, 2-arg overloads
grant execute on function pgque.get_consumer_info() to pgque_reader;
grant execute on function pgque.get_consumer_info(text) to pgque_reader;
grant execute on function pgque.get_consumer_info(text, text) to pgque_reader;

-- get_batch_info(bigint)
grant execute on function pgque.get_batch_info(bigint) to pgque_reader;

-- version
grant execute on function pgque.version() to pgque_reader;

-- Upgrade path (CRITICAL): the consumer-side primitives below moved from
-- pgque_writer to pgque_reader in #163. Postgres preserves function-level
-- grants across `create or replace function`, so a re-install on a pre-#163
-- database silently keeps the old pgque_writer grants. Explicitly revoke
-- before re-granting. Each revoke is idempotent (no-op if the grant doesn't
-- exist).
revoke execute on function pgque.register_consumer(text, text) from pgque_writer;
revoke execute on function pgque.register_consumer_at(text, text, bigint) from pgque_writer;
revoke execute on function pgque.unregister_consumer(text, text) from pgque_writer;
revoke execute on function pgque.next_batch(text, text) from pgque_writer;
revoke execute on function pgque.next_batch_info(text, text) from pgque_writer;
revoke execute on function pgque.next_batch_custom(text, text, interval, int4, interval) from pgque_writer;
revoke execute on function pgque.get_batch_events(bigint) from pgque_writer;
revoke execute on function pgque.finish_batch(bigint) from pgque_writer;
revoke execute on function pgque.event_retry(bigint, bigint, timestamptz) from pgque_writer;
revoke execute on function pgque.event_retry(bigint, bigint, integer) from pgque_writer;

-- consumer registration (consumer side: create/move/drop a subscription cursor)
grant execute on function pgque.register_consumer(text, text) to pgque_reader;
grant execute on function pgque.register_consumer_at(text, text, bigint) to pgque_reader;
grant execute on function pgque.unregister_consumer(text, text) to pgque_reader;

-- batch processing
grant execute on function pgque.next_batch(text, text) to pgque_reader;
grant execute on function pgque.next_batch_info(text, text) to pgque_reader;
grant execute on function pgque.next_batch_custom(text, text, interval, int4, interval) to pgque_reader;
grant execute on function pgque.get_batch_events(bigint) to pgque_reader;
grant execute on function pgque.finish_batch(bigint) to pgque_reader;

-- event retry — timestamptz and integer overloads
grant execute on function pgque.event_retry(bigint, bigint, timestamptz) to pgque_reader;
grant execute on function pgque.event_retry(bigint, bigint, integer) to pgque_reader;

-- ---------------------------------------------------------------------------
-- Writer: produce events. Strictly producer-side primitives.
-- ---------------------------------------------------------------------------

-- insert_event — 3-arg and 7-arg overloads
grant execute on function pgque.insert_event(text, text, text) to pgque_writer;
grant execute on function pgque.insert_event(text, text, text, text, text, text, text) to pgque_writer;

-- Note: grants for the modern API wrappers (send*, subscribe, unsubscribe,
-- receive, ack, nack) live colocated with their definitions in
-- sql/pgque-api/*.sql. transform.sh appends pgque-additions/ before
-- pgque-api/, so API-layer grants cannot reference their functions from
-- this file. send* go to pgque_writer; subscribe/unsubscribe/receive/ack/nack
-- go to pgque_reader.

-- Deny-by-default: revoke PUBLIC EXECUTE so role grants below are authoritative.
revoke execute on all functions in schema pgque from public;

-- ---------------------------------------------------------------------------
-- Admin: full access to everything in the pgque schema
-- ---------------------------------------------------------------------------
grant all on schema pgque to pgque_admin;
grant all on all tables in schema pgque to pgque_admin;
grant all on all sequences in schema pgque to pgque_admin;
grant execute on all functions in schema pgque to pgque_admin;

-- uninstall() drops the entire schema — only superuser / schema owner should run it.
-- Revoke from pgque_admin (the "all functions" grant above would otherwise include it).
revoke execute on function pgque.uninstall() from pgque_admin;

-- insert_event_bulk() is an internal primitive for SECURITY DEFINER send_batch()
-- wrappers. It is defined later during a full install, so revoke here only
-- when roles.sql is run after pgque-api/send.sql has already been loaded.
do $$
begin
    if to_regprocedure('pgque.insert_event_bulk(text, text, text[])') is not null then
        revoke execute on function pgque.insert_event_bulk(text, text, text[])
            from public, pgque_reader, pgque_writer, pgque_admin;
    end if;
end $$;


-- get_batch_cursor is an advanced PgQ-compatible primitive.
-- Keep both overloads admin-only; application roles should use pgque.receive().
revoke execute on function pgque.get_batch_cursor(bigint, text, int4)        from public, pgque_reader, pgque_writer;
revoke execute on function pgque.get_batch_cursor(bigint, text, int4, text)  from public, pgque_reader, pgque_writer;

-- Procedure grants. "execute on all functions" / public-revoke above does NOT
-- cover procedures, so admin-only grants are spelled out explicitly.
revoke execute on procedure pgque.ticker_loop() from public;
grant execute on procedure pgque.ticker_loop() to pgque_admin;
revoke execute on procedure pgque.retry_events_loop() from public;
grant execute on procedure pgque.retry_events_loop() to pgque_admin;

-- pgque-additions/dlq.sql
-- pgque dead letter queue (DLQ) -- table + helper functions
-- Copyright 2026 Nikolay Samokhvalov. Apache-2.0 license.
--
-- PgQ has a retry queue but no dead letter queue. pgque adds one.
-- See SPECx.md section 4.5.

-- pgque.dead_letter table
--
-- FK behavior: both dl_queue_id and dl_consumer_id use `on delete cascade`.
-- Rationale:
--   - `pgque.drop_queue()` deletes the pgque.queue row unconditionally. DLQ
--     entries for a dropped queue are meaningless, so cascading them is
--     correct (users who want to preserve the audit trail should call
--     `pgque.dlq_purge` or copy the rows out before dropping the queue).
--   - `pgque.unregister_consumer()` deletes the pgque.consumer row only when
--     the consumer has no other subscriptions. That is an explicit,
--     user-initiated action (not routine maintenance), so cascading the
--     historical DLQ rows tied to that (now-removed) consumer id is the
--     least-surprising default. Same escape hatch: purge/copy first if the
--     audit trail matters.
create table if not exists pgque.dead_letter (
    dl_id           bigserial primary key,
    dl_queue_id     int4 not null references pgque.queue(queue_id)    on delete cascade,
    dl_consumer_id  int4 not null references pgque.consumer(co_id)    on delete cascade,
    dl_time         timestamptz not null default now(),
    dl_reason       text,

    -- Original event fields (copied from event at time of death)
    ev_id           bigint not null,
    ev_time         timestamptz not null,
    ev_txid         xid8,
    ev_retry        int4,
    ev_type         text,
    ev_data         text,
    ev_extra1       text,
    ev_extra2       text,
    ev_extra3       text,
    ev_extra4       text
);

create index if not exists dl_queue_time_idx
    on pgque.dead_letter (dl_queue_id, dl_time);

-- Unique index: one DLQ row per (queue, consumer, original ev_id).
-- Required for idempotent insert in event_dead() (#104).
create unique index if not exists dl_queue_consumer_ev_idx
    on pgque.dead_letter (dl_queue_id, dl_consumer_id, ev_id);

-- pgque.event_dead() -- move event to DLQ (called by nack() when max retries exceeded)
-- The insert uses ON CONFLICT DO NOTHING so that repeated nack() calls for
-- the same terminal message are idempotent (fix for #104).
create or replace function pgque.event_dead(
    i_batch_id bigint,
    i_event_id bigint,
    i_reason text,
    i_ev_time timestamptz,
    i_ev_txid xid8,
    i_ev_retry int4,
    i_ev_type text,
    i_ev_data text,
    i_ev_extra1 text default null,
    i_ev_extra2 text default null,
    i_ev_extra3 text default null,
    i_ev_extra4 text default null)
returns integer as $$
declare
    v_sub record;
begin
    -- Look up subscription from batch. For cooperative subconsumers, route
    -- the DLQ row to the coop_main's co_id rather than the member's. Member
    -- consumer rows are ephemeral (workers come and go); the main is the
    -- persistent consumer-group identity. Anchoring DLQ rows to the member
    -- would let unregister_subconsumer (which deletes the orphan member
    -- consumer row) cascade-delete a freshly inserted DLQ row before commit.
    select
        s.sub_queue,
        coalesce(m.sub_consumer, s.sub_consumer) as sub_consumer
    into v_sub
    from pgque.subscription s
    left join pgque.subscription m
        on s.sub_role = 'coop_member'
        and m.sub_id = s.sub_id
        and m.sub_queue = s.sub_queue
        and m.sub_role = 'coop_main'
    where s.sub_batch = i_batch_id;
    if not found then
        raise exception 'batch not found: %', i_batch_id;
    end if;

    -- Idempotent insert: if the same (queue, consumer, ev_id) tuple already
    -- exists (repeated nack() before ack()), silently skip the duplicate.
    insert into pgque.dead_letter (
        dl_queue_id, dl_consumer_id, dl_reason,
        ev_id, ev_time, ev_txid, ev_retry, ev_type, ev_data,
        ev_extra1, ev_extra2, ev_extra3, ev_extra4)
    values (
        v_sub.sub_queue, v_sub.sub_consumer, i_reason,
        i_event_id, i_ev_time, i_ev_txid, i_ev_retry, i_ev_type, i_ev_data,
        i_ev_extra1, i_ev_extra2, i_ev_extra3, i_ev_extra4)
    on conflict (dl_queue_id, dl_consumer_id, ev_id) do nothing;

    return 1;
end;
$$ language plpgsql security definer set search_path = pgque, pg_catalog, pg_temp;

-- pgque.dlq_inspect() -- inspect DLQ entries for a queue
create or replace function pgque.dlq_inspect(
    i_queue_name text, i_limit_count int default 100)
returns setof pgque.dead_letter as $$
begin
    return query
    select dl.*
    from pgque.dead_letter dl
    join pgque.queue q on q.queue_id = dl.dl_queue_id
    where q.queue_name = i_queue_name
    order by dl.dl_time desc
    limit i_limit_count;
end;
$$ language plpgsql security definer set search_path = pgque, pg_catalog, pg_temp;

-- pgque.dlq_replay() -- replay a single dead letter event back into the queue
/* The initial `for update of dl` serializes concurrent replays of one dl_id:
   the second caller blocks, then re-selects, finds no row, and raises.
   When the dead-lettered (queue, consumer) still has an active subscription,
   replay scopes ev_owner to that subscription's sub_id so sibling fan-out
   consumers do not receive duplicate events; otherwise it falls back to
   queue-wide broadcast (ev_owner = null). */
create or replace function pgque.dlq_replay(i_dead_letter_id bigint)
returns bigint as $$
declare
    v_dl record;
    v_sub_id integer;
    v_new_eid bigint;
begin
    select dl.*, q.queue_name into v_dl
    from pgque.dead_letter dl
    join pgque.queue q on q.queue_id = dl.dl_queue_id
    where dl.dl_id = i_dead_letter_id
    for update of dl;

    if not found then
        raise exception 'dead letter entry not found: %', i_dead_letter_id;
    end if;

    select s.sub_id into v_sub_id
    from pgque.subscription s
    where s.sub_queue = v_dl.dl_queue_id
      and s.sub_consumer = v_dl.dl_consumer_id;

    if v_sub_id is not null then
        v_new_eid := pgque.insert_event_raw(
            v_dl.queue_name, null, now(), v_sub_id, null,
            v_dl.ev_type, v_dl.ev_data,
            v_dl.ev_extra1, v_dl.ev_extra2, v_dl.ev_extra3, v_dl.ev_extra4);
    else
        v_new_eid := pgque.insert_event(
            v_dl.queue_name, v_dl.ev_type, v_dl.ev_data,
            v_dl.ev_extra1, v_dl.ev_extra2, v_dl.ev_extra3, v_dl.ev_extra4);
    end if;

    -- Remove from DLQ
    delete from pgque.dead_letter where dl_id = i_dead_letter_id;

    return v_new_eid;
end;
$$ language plpgsql security definer set search_path = pgque, pg_catalog, pg_temp;

-- pgque.dlq_replay_all() -- replay all DLQ events for a queue.
/* Returns (replayed, failed, first_error); per-event failures are caught so
   one bad event does not abort the rest, and surfaced via raise warning (so
   callers can detect partial success via failed > 0). `for update of dl skip
   locked` skips rows a concurrent replay already holds rather than blocking
   only to replay them twice. Replayed rows are scoped to their dead-lettered
   subscription's sub_id when still subscribed (avoiding sibling fan-out
   duplicates). */

-- Drop first: the return type changed, and create or replace cannot alter it.
drop function if exists pgque.dlq_replay_all(text);
create or replace function pgque.dlq_replay_all(i_queue_name text,
    out replayed bigint, out failed bigint, out first_error text)
returns record as $$
declare
    v_dl record;
    v_sub_id integer;
begin
    replayed := 0;
    failed := 0;
    first_error := null;

    for v_dl in
        select dl.dl_id, dl.dl_queue_id, dl.dl_consumer_id,
               dl.ev_type, dl.ev_data,
               dl.ev_extra1, dl.ev_extra2, dl.ev_extra3, dl.ev_extra4,
               q.queue_name
        from pgque.dead_letter dl
        join pgque.queue q on q.queue_id = dl.dl_queue_id
        where q.queue_name = i_queue_name
        for update of dl skip locked
    loop
        begin
            select s.sub_id into v_sub_id
            from pgque.subscription s
            where s.sub_queue = v_dl.dl_queue_id
              and s.sub_consumer = v_dl.dl_consumer_id;

            if v_sub_id is not null then
                perform pgque.insert_event_raw(
                    v_dl.queue_name, null, now(), v_sub_id, null,
                    v_dl.ev_type, v_dl.ev_data,
                    v_dl.ev_extra1, v_dl.ev_extra2, v_dl.ev_extra3, v_dl.ev_extra4);
            else
                perform pgque.insert_event(
                    v_dl.queue_name, v_dl.ev_type, v_dl.ev_data,
                    v_dl.ev_extra1, v_dl.ev_extra2, v_dl.ev_extra3, v_dl.ev_extra4);
            end if;
            delete from pgque.dead_letter where dl_id = v_dl.dl_id;
            replayed := replayed + 1;
        exception when others then
            failed := failed + 1;
            if first_error is null then
                first_error := format('dl_id=%s: %s', v_dl.dl_id, sqlerrm);
            end if;
            raise warning 'dlq_replay_all: failed to replay dl_id=%, error: %',
                v_dl.dl_id, sqlerrm;
        end;
    end loop;
end;
$$ language plpgsql security definer set search_path = pgque, pg_catalog, pg_temp;

-- pgque.dlq_purge() -- purge old DLQ entries
create or replace function pgque.dlq_purge(
    i_queue_name text, i_older_than interval default '30 days')
returns integer as $$
declare
    v_cnt integer;
begin
    delete from pgque.dead_letter
    where dl_queue_id = (select queue_id from pgque.queue where queue_name = i_queue_name)
      and dl_time < now() - i_older_than;
    get diagnostics v_cnt = row_count;
    return v_cnt;
end;
$$ language plpgsql security definer set search_path = pgque, pg_catalog, pg_temp;

-- ---------------------------------------------------------------------------
-- Grants
-- ---------------------------------------------------------------------------
-- dlq.sql runs after roles.sql in transform.sh, so role names already exist.
-- However, roles.sql's blanket "grant select on all tables / execute on all
-- functions" passes ran *before* dlq.sql created these objects, so they do
-- NOT cover the DLQ table and functions. The explicit grants below are
-- therefore required (not redundant) for every role mentioned, including
-- pgque_admin.
--
-- dlq_inspect is read-only — available to pgque_reader and above.
-- dlq_replay / dlq_replay_all re-insert events into queues — writer-level
-- because they call insert_event(), the canonical produce primitive.
-- (Replaying a dead-letter is conceptually a produce action: the event ends
-- up back on the queue tail. A pure consumer with only pgque_reader cannot
-- replay; that is intentional.)
-- dlq_purge / event_dead: admin-level operations (purge = data loss,
-- event_dead = internal DLQ hook called from nack()). Granted to pgque_admin
-- explicitly for the reason above.
--
grant select on pgque.dead_letter                           to pgque_reader;
grant all    on pgque.dead_letter                           to pgque_admin;
grant all    on sequence pgque.dead_letter_dl_id_seq        to pgque_admin;

-- Grant to intended roles.
grant execute on function pgque.dlq_inspect(text, int)      to pgque_reader;
grant execute on function pgque.dlq_replay(bigint)          to pgque_writer;
grant execute on function pgque.dlq_replay_all(text)        to pgque_writer;
grant execute on function pgque.event_dead(
    bigint, bigint, text, timestamptz, xid8, int4,
    text, text, text, text, text, text)                     to pgque_admin;
grant execute on function pgque.dlq_purge(text, interval)   to pgque_admin;

-- pgque-additions/hardening.sql
-- pgque hardening overrides for #100.
-- Copyright 2026 Nikolay Samokhvalov. Apache-2.0 license.
--
-- Two findings from the round-2 raw-SQL audit:
--
--   Finding 2: pgque.ticker(queue, tick_id, ts, event_seq) — the external
--   ticker push API — accepted any tick_id / event_seq the (queue, tick_id)
--   PK didn't reject. Non-monotonic input could create ticks that consumers
--   would never reach. The override validates that tick_id is strictly
--   greater than the queue's current max tick_id and event_seq is at least
--   the previous tick's event_seq.
--
--   Finding 3: pgque.force_tick(queue) returned NULL when the queue was
--   missing, paused, or marked external_ticker. Silent NULL is a footgun
--   in scripts and tests. The override raises clear errors instead.

-- Override the 4-arg external ticker with monotonicity checks.
create or replace function pgque.ticker(
    i_queue_name text,
    i_tick_id bigint,
    i_orig_timestamp timestamptz,
    i_event_seq bigint)
returns bigint as $$
declare
    v_queue_id    int4;
    v_paused      bool;
    v_external    bool;
    v_max_tick    bigint;
    v_max_seq     bigint;
begin
    -- Resolve queue and capture validation flags up front.
    select queue_id, queue_ticker_paused, queue_external_ticker
      into v_queue_id, v_paused, v_external
      from pgque.queue
     where queue_name = i_queue_name;
    if not found then
        raise exception 'queue not found: %', i_queue_name;
    end if;
    if v_paused then
        raise exception 'queue % is paused (queue_ticker_paused = true)',
            i_queue_name;
    end if;
    if not v_external then
        raise exception 'queue % is not configured for external ticker '
            '(queue_external_ticker = false); use pgque.ticker(queue) instead',
            i_queue_name;
    end if;

    -- Monotonicity: tick_id must be strictly greater than current max.
    select coalesce(max(tick_id), 0)
      into v_max_tick
      from pgque.tick
     where tick_queue = v_queue_id;
    if i_tick_id <= v_max_tick then
        raise exception 'external ticker tick_id must be strictly greater than current max (% <= %)',
            i_tick_id, v_max_tick;
    end if;

    -- Monotonicity: event_seq must be >= previous tick's event_seq.
    -- Equal is allowed (no new events between ticks); strictly less is a bug.
    select tick_event_seq
      into v_max_seq
      from pgque.tick
     where tick_queue = v_queue_id
     order by tick_id desc
     limit 1;
    if v_max_seq is not null and i_event_seq < v_max_seq then
        raise exception 'external ticker event_seq must be >= previous tick (% < %)',
            i_event_seq, v_max_seq;
    end if;

    -- All checks passed: insert the tick and update sequence state.
    insert into pgque.tick (tick_queue, tick_id, tick_time, tick_event_seq)
    values (v_queue_id, i_tick_id, i_orig_timestamp, i_event_seq);

    perform pgque.seq_setval(queue_tick_seq, i_tick_id),
            pgque.seq_setval(queue_event_seq, i_event_seq)
       from pgque.queue
      where queue_id = v_queue_id;

    perform pg_notify('pgque_' || i_queue_name, i_tick_id::text);
    return i_tick_id;
end;
$$ language plpgsql security definer set search_path = pgque, pg_catalog, pg_temp;

-- Override force_tick: raise instead of silently returning NULL when the
-- target queue is missing, paused, or configured for external ticker.
create or replace function pgque.force_tick(i_queue_name text)
returns bigint as $$
declare
    v_queue_id    int4;
    v_paused      bool;
    v_external    bool;
    v_max_count   int4;
    v_max_tick    bigint;
begin
    select queue_id, queue_ticker_paused, queue_external_ticker, queue_ticker_max_count
      into v_queue_id, v_paused, v_external, v_max_count
      from pgque.queue
     where queue_name = i_queue_name;
    if not found then
        raise exception 'queue not found: %', i_queue_name;
    end if;
    if v_paused then
        raise exception 'queue % is paused (queue_ticker_paused = true)',
            i_queue_name;
    end if;
    if v_external then
        raise exception 'queue % is configured for external ticker; '
            'force_tick is meaningless — push ticks via pgque.ticker(queue, tick_id, ts, event_seq)',
            i_queue_name;
    end if;

    -- Bump event-seq past ticker_max_count so the next pgque.ticker() run ticks.
    perform setval(queue_event_seq, nextval(queue_event_seq) + v_max_count * 2 + 1000)
       from pgque.queue
      where queue_id = v_queue_id;

    -- Return the current last tick id (the one before force_tick took effect).
    -- If the queue has no ticks yet, returns NULL — same as the upstream
    -- behavior on a brand-new queue.
    select tick_id
      into v_max_tick
      from pgque.tick
     where tick_queue = v_queue_id
     order by tick_id desc
     limit 1;
    return v_max_tick;
end;
$$ language plpgsql security definer set search_path = pgque, pg_catalog, pg_temp;

-- ======================================================================
-- Section 7: pgque-api (NEW — not derived from PgQ)
-- ======================================================================

-- pgque-api/maint.sql
-- pgque maint() -- default maintenance runner for v0.1
-- Copyright 2026 Nikolay Samokhvalov. Apache-2.0 license.
--
-- Runs PgQ maintenance operations (rotation, retry, extra hooks).
-- Experimental addons may override this function to extend maintenance.

-- maint() runs rotation step1 and retry. Step2 needs its own transaction
-- (PgQ design requirement) and is scheduled separately by pgque.start().
create or replace function pgque.maint()
returns integer as $$
declare
    f record;
    r integer;
    total integer := 0;
    -- Owner of this function (the install owner / SECURITY DEFINER principal).
    v_maint_owner name;
    v_func_owner  name;
    v_func_oid    oid;
    v_pass        integer;
begin
    -- Resolve install-owner name once per call (pg_get_userbyid avoids pg_authid).
    select pg_catalog.pg_get_userbyid(p.proowner) into v_maint_owner
    from pg_proc p
    join pg_namespace n on n.oid = p.pronamespace
    where n.nspname = 'pgque'
      and p.proname = 'maint'
      and pg_catalog.pg_get_function_arguments(p.oid) = '';

    for f in select func_name, func_arg from pgque.maint_operations()
    loop
        if f.func_name = 'pgque.maint_rotate_tables_step2' then
            continue;
        elsif f.func_name = 'vacuum' then
            continue;
        elsif f.func_arg is not null then
            -- Resolve to regprocedure; invalid names raise a catchable exception.
            begin
                execute format('select %L::regprocedure', f.func_name || '(text)')
                into v_func_oid;
            exception when others then
                raise warning 'pgque.maint: skipping % — invalid regprocedure: %', f.func_name, sqlerrm;
                continue;
            end;

            -- Ownership check: extra-maint function must be owned by the install owner.
            select pg_catalog.pg_get_userbyid(p.proowner) into v_func_owner
            from pg_proc p
            where p.oid = v_func_oid;

            if v_func_owner is distinct from v_maint_owner then
                raise warning 'pgque.maint: skipping % — owner % is not maint() owner %', f.func_name, v_func_owner, v_maint_owner;
                continue;
            end if;

            /* Honor maint_operations() contract: extra-maint hooks return 1 when
               another immediate pass is needed (bounded to 50 passes per run). */
            v_pass := 0;
            loop
                execute 'select ' || f.func_name || '(' || quote_literal(f.func_arg) || ')' into r;
                total := total + coalesce(r, 0);
                v_pass := v_pass + 1;
                exit when f.func_name = 'pgque.maint_rotate_tables_step1'
                    or r is distinct from 1
                    or v_pass >= 50;
            end loop;
        else
            execute 'select ' || f.func_name || '()' into r;
            total := total + r;
        end if;
    end loop;

    return total;
end;
$$ language plpgsql security definer set search_path = pgque, pg_catalog, pg_temp;

grant execute on function pgque.maint() to pgque_admin;

-- pgque-api/paged_state.sql
-- pgque-api/paged_state.sql -- Durable state for bounded batch pages
-- Copyright 2026 Nikolay Samokhvalov. Apache-2.0 license.
-- Includes code derived from PgQ (ISC license, Marko Kreen / Skype Technologies OU).

/*
 * One row follows one concrete subscription. Active delivery fields may move
 * between cooperative members, but acknowledgement receipts stay with the
 * member that recorded them.
 */
create table if not exists pgque.page_state (
    queue_id               int4        not null,
    consumer_id            int4        not null,
    active_batch_id        int8        unique,
    prev_tick_id           int8,
    next_tick_id           int8,
    mode                   text        check (mode in ('normal', 'coop', 'partition')),
    acked_event_id         int8,
    acked_page_number      int8        not null default 0,
    pending_token          uuid        unique,
    pending_last_event_id  int8,
    pending_page_size      int4,
    pending_final          boolean,
    pending_worker         text,
    pending_lease_ttl      interval,
    pending_lease_until    timestamptz,
    partition_co_name      text,
    partition_slot         int4,
    partition_n            int4,
    partition_epoch        int8,
    last_ack_token         uuid        unique,
    last_ack_worker        text,
    last_ack_request       jsonb,
    last_ack_finished      boolean,

    primary key (queue_id, consumer_id),
    foreign key (queue_id, consumer_id)
        references pgque.subscription (sub_queue, sub_consumer)
        on delete cascade
) with (fillfactor = 80);

alter table pgque.page_state set (fillfactor = 80);
alter table pgque.subscription set (fillfactor = 80);

revoke all on table pgque.page_state from public;
revoke all on table pgque.page_state
    from pgque_reader, pgque_writer, pgque_admin;

/*
 * Serialize behind the active subscription before checking the paging guard.
 * An unknown or already-finished batch remains an unguarded no-op so callers
 * can preserve their existing stale-batch behavior.
 */
create or replace function pgque._assert_unpaged(i_batch_id bigint)
returns void as $$
declare
    v_queue_id int4;
    v_consumer_id int4;
begin
    select
        s.sub_queue,
        s.sub_consumer
    into
        v_queue_id,
        v_consumer_id
    from pgque.subscription as s
    where s.sub_batch = i_batch_id
    for update;
    if not found then
        return;
    end if;

    perform 1
    from pgque.page_state as ps
    where
        ps.queue_id = v_queue_id
        and ps.consumer_id = v_consumer_id
        and ps.active_batch_id is not null
    for update;
    if found then
        raise exception 'batch % is managed by paged delivery', i_batch_id
            using errcode = '55000';
    end if;
end;
$$ language plpgsql security definer set search_path = pgque, pg_catalog, pg_temp;

/* Clear delivery state without discarding the most recent ack receipt. */
create or replace function pgque._clear_paged_active(
    i_queue_id int4,
    i_consumer_id int4)
returns void as $$
begin
    update pgque.page_state
    set
        active_batch_id = null,
        prev_tick_id = null,
        next_tick_id = null,
        mode = null,
        acked_event_id = null,
        acked_page_number = 0,
        pending_token = null,
        pending_last_event_id = null,
        pending_page_size = null,
        pending_final = null,
        pending_worker = null,
        pending_lease_ttl = null,
        pending_lease_until = null,
        partition_co_name = null,
        partition_slot = null,
        partition_n = null,
        partition_epoch = null
    where
        queue_id = i_queue_id
        and consumer_id = i_consumer_id;
end;
$$ language plpgsql security definer set search_path = pgque, pg_catalog, pg_temp;

/*
 * Move only active cooperative progress. The destination and victim receipts
 * remain on their original rows. Destination-first locking matches cooperative
 * allocation's current-member-before-victim order.
 */
create or replace function pgque._transfer_paged_active(
    i_queue_id int4,
    i_victim_consumer_id int4,
    i_destination_consumer_id int4,
    i_new_batch_id bigint)
returns void as $$
declare
    v_source pgque.page_state%rowtype;
begin
    insert into pgque.page_state (queue_id, consumer_id)
    values (i_queue_id, i_destination_consumer_id)
    on conflict (queue_id, consumer_id) do nothing;

    perform 1
    from pgque.page_state as ps
    where
        ps.queue_id = i_queue_id
        and ps.consumer_id = i_destination_consumer_id
    for update;

    select ps.*
    into v_source
    from pgque.page_state as ps
    where
        ps.queue_id = i_queue_id
        and ps.consumer_id = i_victim_consumer_id
        and ps.active_batch_id is not null
    for update;
    if not found then
        raise exception 'paged cooperative victim has no active state'
            using errcode = '55000';
    end if;

    update pgque.page_state
    set
        active_batch_id = i_new_batch_id,
        prev_tick_id = v_source.prev_tick_id,
        next_tick_id = v_source.next_tick_id,
        mode = v_source.mode,
        acked_event_id = v_source.acked_event_id,
        acked_page_number = v_source.acked_page_number,
        pending_token = null,
        pending_last_event_id = v_source.pending_last_event_id,
        pending_page_size = v_source.pending_page_size,
        pending_final = v_source.pending_final,
        pending_worker = null,
        pending_lease_ttl = v_source.pending_lease_ttl,
        pending_lease_until = null,
        partition_co_name = v_source.partition_co_name,
        partition_slot = v_source.partition_slot,
        partition_n = v_source.partition_n,
        partition_epoch = v_source.partition_epoch
    where
        queue_id = i_queue_id
        and consumer_id = i_destination_consumer_id;

    perform pgque._clear_paged_active(
        i_queue_id,
        i_victim_consumer_id
    );
end;
$$ language plpgsql security definer set search_path = pgque, pg_catalog, pg_temp;

revoke execute on function pgque._assert_unpaged(bigint)
    from public, pgque_reader, pgque_writer, pgque_admin;
revoke execute on function pgque._clear_paged_active(int4, int4)
    from public, pgque_reader, pgque_writer, pgque_admin;
revoke execute on function pgque._transfer_paged_active(int4, int4, int4, bigint)
    from public, pgque_reader, pgque_writer, pgque_admin;

-- pgque-api/receive.sql
-- pgque.receive(), pgque.ack(), pgque.nack() -- modern consume API
-- Copyright 2026 Nikolay Samokhvalov. Apache-2.0 license.
-- Includes code derived from PgQ (ISC license, Marko Kreen / Skype Technologies OU).
--
-- These functions wrap PgQ primitives (next_batch, get_batch_events,
-- finish_batch, event_retry) into a simpler receive/ack/nack interface.
-- See SPECx.md sections 4.2 and 4.3.

-- pgque.message type (idempotent creation)
do $$
begin
    if to_regtype('pgque.message') is null then
        create type pgque.message as (
            msg_id      bigint,
            batch_id    bigint,
            type        text,
            payload     text,
            retry_count int4,
            created_at  timestamptz,
            extra1      text,
            extra2      text,
            extra3      text,
            extra4      text
        );
    end if;
end $$;

/* A `#` name is a slot only when subscribe_slot materialized matching
   partition metadata. Ordinary consumers created before `#` was reserved
   remain ordinary consumers after upgrade. */
create or replace function pgque._is_partition_slot_consumer(
    i_queue_id int4,
    i_consumer text)
returns boolean as $$
begin
    if i_queue_id is null
        or i_consumer is null
        or to_regclass('pgque.partition_consumer') is null
        or to_regclass('pgque.partition_slot') is null
    then
        return false;
    end if;

    return exists (
        select 1
        from pgque.partition_consumer as pc
        join pgque.partition_slot as ps
            on ps.queue_id = pc.queue_id
            and ps.co_name = pc.co_name
        where pc.queue_id = i_queue_id
          and pc.co_name || '#' || ps.slot::text || '/' || pc.n::text = i_consumer
    );
end;
$$ language plpgsql stable security definer set search_path = pgque, pg_catalog, pg_temp;
revoke execute on function pgque._is_partition_slot_consumer(int4, text)
    from public, pgque_reader, pgque_writer, pgque_admin;

-- pgque.receive() -- wraps next_batch + get_batch_events
create or replace function pgque.receive(
    i_queue text, i_consumer text, i_max_return int default 100)
returns setof pgque.message as $$
declare
    v_queue_id int4;
    v_batch_id bigint;
    ev record;
    cnt int := 0;
begin
    if i_max_return < 1 then
        raise exception 'pgque.receive: max_return must be >= 1, got %', i_max_return;
    end if;

    /*
     * The plain receive path applies neither the lease fence nor the hash
     * filter. Refuse cataloged slots while preserving ordinary `#` consumers
     * that predate the reserved namespace.
     */
    if position('#' in i_consumer) > 0 then
        select q.queue_id
        into v_queue_id
        from pgque.queue as q
        where q.queue_name = i_queue;

        if pgque._is_partition_slot_consumer(v_queue_id, i_consumer) then
            raise exception 'consumer % is a partition slot consumer; use pgque.receive_partitioned()', i_consumer;
        end if;
    end if;

    -- Get next batch (may return NULL if no tick window is ready)
    v_batch_id := pgque.next_batch(i_queue, i_consumer);
    if v_batch_id is null then
        return;
    end if;

    perform pgque._assert_unpaged(v_batch_id);

    -- Yield messages from the batch
    for ev in
        select ev_id, ev_type, ev_data, ev_retry, ev_time,
               ev_extra1, ev_extra2, ev_extra3, ev_extra4
        from pgque.get_batch_events(v_batch_id)
    loop
        if cnt = i_max_return then
            raise exception 'pgque.receive: batch exceeds max_return of %', i_max_return
                using
                    errcode = '54000',
                    hint = 'Retry with a larger resource-safe max_return to receive the complete batch. Do not acknowledge after this error.';
        end if;
        return next row(
            ev.ev_id, v_batch_id, ev.ev_type, ev.ev_data,
            ev.ev_retry, ev.ev_time,
            ev.ev_extra1, ev.ev_extra2, ev.ev_extra3, ev.ev_extra4
        )::pgque.message;
        cnt := cnt + 1;
    end loop;

    -- Empty batch: finish immediately to advance the consumer cursor.
    if cnt = 0 then
        perform pgque.finish_batch(v_batch_id);
    end if;

    return;
end;
$$ language plpgsql security definer set search_path = pgque, pg_catalog, pg_temp;

-- pgque.ack() -- finishes the batch, advances consumer position
create or replace function pgque.ack(i_batch_id bigint)
returns integer as $$
declare
    v_queue_id int4;
    v_cname text;
begin
    /*
     * Guard the raw slot consumer (see pgque.receive). A partition slot batch
     * must be finished through the lease-fenced ack_partitioned(); plain ack()
     * lets a fenced zombie double-ack it. Resolve the batch's consumer and
     * reject when the partition catalogs identify it as a slot. An unknown
     * batch id falls through to finish_batch(), preserving not-found behavior.
     */
    select
        s.sub_queue,
        c.co_name
    into
        v_queue_id,
        v_cname
    from pgque.subscription as s
    join pgque.consumer as c on c.co_id = s.sub_consumer
    where s.sub_batch = i_batch_id;
    if found
        and position('#' in v_cname) > 0
        and pgque._is_partition_slot_consumer(v_queue_id, v_cname)
    then
        raise exception 'batch % belongs to partition slot consumer %; use pgque.ack_partitioned()', i_batch_id, v_cname;
    end if;

    return pgque.finish_batch(i_batch_id);
end;
$$ language plpgsql security definer set search_path = pgque, pg_catalog, pg_temp;

/*
 * pgque._nack_batch_event() -- shared retry/DLQ core for a single event of an
 * open batch. Called by pgque.nack() (after the raw-slot guard) and by
 * pgque.nack_partitioned() (after the lease fence). Internal only; the caller
 * owns whatever consumer-name / lease authorization applies.
 *
 * Re-queries the canonical event row from the active batch by msg_id rather
 * than trusting caller-supplied pgque.message fields -- otherwise a caller
 * with an active batch could forge DLQ rows with arbitrary ev_id/type/data.
 * The DLQ insert is idempotent (ON CONFLICT in event_dead()), so repeated
 * calls for one terminal message produce exactly one dead_letter row.
 */
create or replace function pgque._nack_batch_event(
    i_batch_id bigint,
    i_msg pgque.message,
    i_retry_after interval,
    i_reason text)
returns integer as $$
declare
    v_max_retries   int4;
    v_queue_id      int4;
    v_cname         text;
    v_expected_slot int4;
    v_partition_n   int4;
    v_ev            record;
begin
    -- Lookup: subscription -> queue config + consumer name
    select coalesce(q.queue_max_retries, 5), s.sub_queue, c.co_name
    into v_max_retries, v_queue_id, v_cname
    from pgque.subscription s
    join pgque.queue q on q.queue_id = s.sub_queue
    join pgque.consumer c on c.co_id = s.sub_consumer
    where s.sub_batch = i_batch_id;

    if not found then
        raise exception 'batch not found: %', i_batch_id;
    end if;

    /* Re-query the canonical event from the active batch, ignoring
       caller-supplied payload/type/extras. */
    select ev_id, ev_time, ev_txid, ev_retry, ev_type, ev_data,
           ev_extra1, ev_extra2, ev_extra3, ev_extra4
    into v_ev
    from pgque.get_batch_events(i_batch_id)
    where ev_id = i_msg.msg_id;

    if not found then
        raise exception 'msg_id % not found in batch %', i_msg.msg_id, i_batch_id;
    end if;

    /* For cataloged partition slot batches, verify canonical ev_extra1 hashes
       to this slot so a cross-slot nack cannot orphan a retry row forever. */
    if position('#' in v_cname) > 0
        and to_regclass('pgque.partition_consumer') is not null
        and to_regclass('pgque.partition_slot') is not null
    then
        select ps.slot, pc.n
        into v_expected_slot, v_partition_n
        from pgque.partition_consumer as pc
        join pgque.partition_slot as ps
            on ps.queue_id = pc.queue_id
            and ps.co_name = pc.co_name
        where pc.queue_id = v_queue_id
          and pc.co_name || '#' || ps.slot::text || '/' || pc.n::text = v_cname;
        if found then
            if (case when v_ev.ev_extra1 is null then 0
                else (pg_catalog.hashtextextended(v_ev.ev_extra1, 0) % v_partition_n + v_partition_n) % v_partition_n
                end) <> v_expected_slot
            then
                raise exception 'msg_id % does not belong to slot %/% of batch %',
                    i_msg.msg_id, v_expected_slot, v_partition_n, i_batch_id
                    using errcode = '22023';
            end if;
        end if;
    end if;

    if coalesce(v_ev.ev_retry, 0) >= v_max_retries then
        /* Move to DLQ with canonical event data; event_dead() is idempotent
           via ON CONFLICT DO NOTHING. ev_txid is bigint in get_batch_events
           (legacy PgQ signature) -- the text round-trip widens it to xid8
           without loss, per codebase convention. */
        perform pgque.event_dead(i_batch_id, v_ev.ev_id,
            coalesce(i_reason, 'max retries exceeded'),
            v_ev.ev_time, v_ev.ev_txid::text::xid8, v_ev.ev_retry,
            v_ev.ev_type, v_ev.ev_data,
            v_ev.ev_extra1, v_ev.ev_extra2, v_ev.ev_extra3, v_ev.ev_extra4);
    else
        -- Retry after delay
        perform pgque.event_retry(i_batch_id, v_ev.ev_id,
            extract(epoch from i_retry_after)::integer);
    end if;
    return 1;
end;
$$ language plpgsql security definer set search_path = pgque, pg_catalog, pg_temp;

-- pgque.nack() -- retry or route to DLQ based on retry_count vs max_retries
create or replace function pgque.nack(
    i_batch_id bigint,
    i_msg pgque.message,
    i_retry_after interval default '60 seconds',
    i_reason text default null)
returns integer as $$
declare
    v_queue_id int4;
    v_cname text;
begin
    /*
     * Guard the raw slot consumer (see pgque.receive). Slot batches are acked
     * and retried through the lease-fenced partitioned API (ack_partitioned /
     * nack_partitioned), not plain nack(). An unknown batch id falls through to
     * the shared core, which raises the same 'batch not found' as before.
     */
    select
        s.sub_queue,
        c.co_name
    into
        v_queue_id,
        v_cname
    from pgque.subscription as s
    join pgque.consumer as c on c.co_id = s.sub_consumer
    where s.sub_batch = i_batch_id;
    if found
        and position('#' in v_cname) > 0
        and pgque._is_partition_slot_consumer(v_queue_id, v_cname)
    then
        raise exception 'batch % belongs to partition slot consumer %; retry slot batches via pgque.nack_partitioned()', i_batch_id, v_cname;
    end if;

    perform pgque._assert_unpaged(i_batch_id);
    return pgque._nack_batch_event(i_batch_id, i_msg, i_retry_after, i_reason);
end;
$$ language plpgsql security definer set search_path = pgque, pg_catalog, pg_temp;

-- ---------------------------------------------------------------------------
-- Grants
-- ---------------------------------------------------------------------------
-- receive/ack/nack are consumer-side: they open/close batches and route
-- failed events to retry/DLQ. They go to pgque_reader, not pgque_writer.
-- Apps that both produce and consume must hold both roles. See
-- sql/pgque-additions/roles.sql for the producer/consumer split rationale
-- (refs #102, #106; producer→consumer half. Consumer→consumer ownership
-- is tracked separately in #164.)
--
-- Upgrade path: pre-#163 installs granted these to pgque_writer. Postgres
-- preserves function-level grants across `create or replace function`, so
-- explicitly revoke before re-granting on the new role.
revoke execute on function pgque.receive(text, text, int)                    from pgque_writer;
revoke execute on function pgque.ack(bigint)                                 from pgque_writer;
revoke execute on function pgque.nack(bigint, pgque.message, interval, text) from pgque_writer;
grant execute on function pgque.receive(text, text, int)                      to pgque_reader;
grant execute on function pgque.ack(bigint)                                   to pgque_reader;
grant execute on function pgque.nack(bigint, pgque.message, interval, text)   to pgque_reader;

-- Shared retry/DLQ core: SECURITY DEFINER callee only (nack / nack_partitioned).
revoke execute on function pgque._nack_batch_event(bigint, pgque.message, interval, text) from public, pgque_reader, pgque_writer, pgque_admin;

-- pgque-api/cooperative_consumers.sql
-- pgque-api/cooperative_consumers.sql -- Experimental cooperative consumers API layer
-- Copyright 2026 Nikolay Samokhvalov. Apache-2.0 license.
--
-- Cooperative-aware overrides extend PgQ-derived primitives.
-- New cooperative APIs are clean-room; no code copied from pgq-coop.

-- Cooperative consumer state marker. Existing rows remain normal on upgrade.
alter table pgque.subscription
  add column if not exists sub_role text not null default 'normal';

do $$
begin
    if not exists (
        select 1
        from pg_catalog.pg_constraint
        where
            conrelid = 'pgque.subscription'::regclass
            and conname = 'subscription_sub_role_check'
    ) then
        alter table pgque.subscription
            add constraint subscription_sub_role_check
            check (sub_role in ('normal', 'coop_main', 'coop_member'));
    end if;
end $$;

create or replace function pgque.unregister_consumer(
    x_queue_name text,
    x_consumer_name text)
returns integer as $$
-- ----------------------------------------------------------------------
-- Function: pgque.unregister_consumer(2)
--
--      Unsubscribe consumer from the queue.
--      Also consumer's retry events are deleted.
--
-- Parameters:
--      x_queue_name        - Name of the queue
--      x_consumer_name     - Name of the consumer
--
-- Returns:
--      number of (sub)consumers unregistered
-- Calls:
--      None (direct DML only)
-- Tables directly manipulated:
--      delete - pgque.retry_queue
--      delete - pgque.subscription
--      update - pgque.subscription (last coop_member removed: demote coop_main back to 'normal')
--      delete - pgque.consumer (when no subscriptions remain for the consumer)
-- ----------------------------------------------------------------------
declare
    x_queue_id integer;
    x_sub_id integer;
    _sub_id_cnt integer;
    _consumer_id integer;
    _sub_role text;
begin
    /* Peek without locking so coop_member follows the global lock order used by
       register_consumer_at, register_subconsumer, _next_batch_coop, and
       unregister_subconsumer:
         consumer(main) -> subscription(coop_main) -> consumer(target) -> subscription(target). */
    select q.queue_id, c.co_id, s.sub_id, s.sub_role
    into x_queue_id, _consumer_id, x_sub_id, _sub_role
    from pgque.subscription as s
    inner join pgque.queue as q on q.queue_id = s.sub_queue
    inner join pgque.consumer as c on c.co_id = s.sub_consumer
    where q.queue_name = x_queue_name
      and c.co_name = x_consumer_name;
    if not found then
        return 0;
    end if;

    if _sub_role = 'coop_member' then
        perform 1
        from pgque.subscription as m
        where m.sub_queue = x_queue_id
          and m.sub_id = x_sub_id
          and m.sub_role = 'coop_main'
        for update;
    end if;

    perform 1
    from pgque.consumer
    where co_id = _consumer_id
    for update;
    if not found then
        return 0;
    end if;

    select s.sub_id, s.sub_role
    into x_sub_id, _sub_role
    from pgque.subscription as s
    where s.sub_queue = x_queue_id
      and s.sub_consumer = _consumer_id
    for update;
    if not found then
        return 0;
    end if;

    perform pgque._assert_unpaged(s.sub_batch)
    from pgque.subscription as s
    where s.sub_id = x_sub_id and s.sub_consumer = _consumer_id;

    -- consumer + subconsumer count
    select count(*)
    into _sub_id_cnt
    from pgque.subscription
    where sub_id = x_sub_id;

    -- delete only one cooperative subconsumer
    if _sub_id_cnt > 1 and _sub_role = 'coop_member' then
        perform 1
        from pgque.subscription
        where
            sub_id = x_sub_id
            and sub_consumer = _consumer_id
            and sub_batch is not null;
        if found then
            raise exception 'cannot unregister active cooperative subconsumer without forced batch handling';
        end if;

        delete from pgque.subscription
        where
            sub_id = x_sub_id
            and sub_consumer = _consumer_id;

        perform 1
        from pgque.subscription
        where sub_consumer = _consumer_id;
        if not found then
            delete from pgque.consumer
            where co_id = _consumer_id;
        end if;

        if not exists (
            select 1
            from pgque.subscription
            where
                sub_id = x_sub_id
                and sub_role = 'coop_member'
        ) then
            update pgque.subscription
            set
                sub_role = 'normal',
                sub_active = now()
            where
                sub_id = x_sub_id
                and sub_role = 'coop_main';
        end if;

        return 1;
    else
        -- Refuse implicit cooperative teardown through the legacy main
        -- consumer API. Members must be unregistered explicitly so one
        -- caller cannot wipe sibling subconsumers by guessing the main name.
        if _sub_role = 'coop_main' then
            perform 1
            from pgque.subscription
            where
                sub_id = x_sub_id
                and sub_role = 'coop_member';
            if found then
                raise exception 'cannot unregister cooperative main consumer with registered subconsumers';
            end if;
        end if;

        -- delete main consumer (or a legacy single-row subscription)
        perform 1
        from pgque.subscription
        where
            sub_id = x_sub_id
            and sub_role = 'coop_member'
            and sub_batch is not null;
        if found then
            raise exception 'cannot unregister cooperative consumer with active subconsumer batches';
        end if;

        -- retry events
        delete from pgque.retry_queue
        where ev_owner = x_sub_id;

        /*
         * Delete the single normal/coop_main subscription. Member rows were
         * already rejected above (cooperative teardown must go through
         * unregister_subconsumer), so this only ever removes one row.
         */
        delete from pgque.subscription
        where sub_id = x_sub_id;

        perform 1
        from pgque.subscription
        where sub_consumer = _consumer_id;
        if not found then
            delete from pgque.consumer
            where co_id = _consumer_id;
        end if;

        return _sub_id_cnt;
    end if;

end;
$$ language plpgsql security definer set search_path = pgque, pg_catalog, pg_temp;

create or replace function pgque._next_batch_custom(
    in i_queue_name text,
    in i_consumer_name text,
    in i_min_lag interval,
    in i_min_count int4,
    in i_min_interval interval,
    in i_paged boolean,
    out batch_id int8,
    out cur_tick_id int8,
    out prev_tick_id int8,
    out cur_tick_time timestamptz,
    out prev_tick_time timestamptz,
    out cur_tick_event_seq int8,
    out prev_tick_event_seq int8)
as $$
-- ----------------------------------------------------------------------
-- Function: pgque._next_batch_custom(6)
--
--      Makes next block of events active.  Block size can be tuned
--      with i_min_count, i_min_interval parameters.  Events age can
--      be tuned with i_min_lag.
--
--      If it returns NULL, there is no events available in queue.
--      Consumer should sleep then.
--
--      The values from event_id sequence may give hint how big the
--      batch may be.  But they are inexact, they do not give exact size.
--      Client *MUST NOT* use them to detect whether the batch contains any
--      events at all - the values are unfit for that purpose.
--
-- Note:
--      i_min_lag together with i_min_interval/i_min_count is inefficient.
--
-- Parameters:
--      i_queue_name        - Name of the queue
--      i_consumer_name     - Name of the consumer
--      i_min_lag           - Consumer wants events older than that
--      i_min_count         - Consumer wants batch to contain at least this many events
--      i_min_interval      - Consumer wants batch to cover at least this much time
--
-- Returns:
--      batch_id            - Batch ID or NULL if there are no more events available.
--      cur_tick_id         - End tick id.
--      cur_tick_time       - End tick time.
--      cur_tick_event_seq  - Value from event id sequence at the time tick was issued.
--      prev_tick_id        - Start tick id.
--      prev_tick_time      - Start tick time.
--      prev_tick_event_seq - value from event id sequence at the time tick was issued.
--
-- pgque override note:
--      The public 5-arg form is the legacy non-cooperative API. Cooperative consumers
--      must use the 7-arg pgque.next_batch_custom(queue, consumer, subconsumer,
--      …, dead_interval) below. If the named (queue, consumer) resolves to a
--      coop_main row that has at least one coop_member, this function raises
--      with a directive to use the cooperative form. Coop_main rows without
--      members behave as normal consumers and pass through.
--      i_paged is reserved for the private paged-delivery allocator path.
--
-- Calls:
--      pgque.find_tick_helper
-- Tables directly manipulated:
--      update - pgque.subscription
-- Tables read:
--      pgque.subscription (coop_main rejection EXISTS check), pgque.tick
-- ----------------------------------------------------------------------
declare
    errmsg text;
    queue_id integer;
    cur_sub_id integer;
    cons_id integer;
    sub_role text;
begin
    select
        s.sub_queue,
        s.sub_consumer,
        s.sub_id,
        s.sub_batch,
        s.sub_role,
        t1.tick_id,
        t1.tick_time,
        t1.tick_event_seq,
        t2.tick_id,
        t2.tick_time,
        t2.tick_event_seq
    into
        queue_id,
        cons_id,
        cur_sub_id,
        batch_id,
        sub_role,
        prev_tick_id,
        prev_tick_time,
        prev_tick_event_seq,
        cur_tick_id,
        cur_tick_time,
        cur_tick_event_seq
    from
        pgque.subscription as s
        inner join pgque.queue as q
            on q.queue_id = s.sub_queue
        inner join pgque.consumer as c
            on c.co_id = s.sub_consumer
        left join pgque.tick as t1
            on t1.tick_queue = s.sub_queue
            and t1.tick_id = s.sub_last_tick
        left join pgque.tick as t2
            on t2.tick_queue = s.sub_queue
            and t2.tick_id = s.sub_next_tick
    where
        q.queue_name = i_queue_name
        and c.co_name = i_consumer_name
    for update of s;
    if not found then
        errmsg := 'Not subscriber to queue: '
            || coalesce(i_queue_name, 'NULL')
            || '/'
            || coalesce(i_consumer_name, 'NULL');
        raise exception '%', errmsg;
    end if;

    if sub_role = 'coop_main' and exists (
        select 1
        from pgque.subscription as sx
        where
            sx.sub_queue = queue_id
            and sx.sub_id = cur_sub_id
            and sx.sub_role = 'coop_member'
    ) then
        raise exception 'consumer % on queue % is a cooperative main consumer; use cooperative receive/next_batch with a subconsumer', i_consumer_name, i_queue_name;
    end if;

    /*
     * coop_member rows carry sub_last_tick = NULL by design (the main row
     * owns the cursor), so the LEFT JOIN to pgque.tick above always yields
     * prev_tick_id IS NULL for members. Reject explicitly here so callers
     * see a directive to use the cooperative form instead of the misleading
     * 'PgQ corruption' fallback raised by the prev_tick_id sanity check.
     */
    if sub_role = 'coop_member' then
        raise exception 'consumer % on queue % is a cooperative subconsumer; use receive_coop / next_batch (cooperative form) instead of the legacy 5-arg next_batch_custom', i_consumer_name, i_queue_name;
    end if;

    -- sanity check
    if prev_tick_id is null then
        raise exception 'PgQ corruption: Consumer % on queue % does not see tick %', i_consumer_name, i_queue_name, prev_tick_id;
    end if;

    -- has already active batch
    if batch_id is not null then
        if not i_paged then
            perform pgque._assert_unpaged(batch_id);
        end if;
        return;
    end if;

    if i_min_interval is null and i_min_count is null then
        -- find next tick
        select
            tick_id,
            tick_time,
            tick_event_seq
        into
            cur_tick_id,
            cur_tick_time,
            cur_tick_event_seq
        from pgque.tick
        where
            tick_id > prev_tick_id
            and tick_queue = queue_id
        order by
            tick_queue asc,
            tick_id asc
        limit 1;
    else
        -- find custom tick
        select
            next_tick_id,
            next_tick_time,
            next_tick_seq
        into
            cur_tick_id,
            cur_tick_time,
            cur_tick_event_seq
        from pgque.find_tick_helper(
            queue_id,
            prev_tick_id,
            prev_tick_time,
            prev_tick_event_seq,
            i_min_count,
            i_min_interval
        );
    end if;

    if i_min_lag is not null then
        -- enforce min lag
        if now() - cur_tick_time < i_min_lag then
            cur_tick_id := null;
            cur_tick_time := null;
            cur_tick_event_seq := null;
        end if;
    end if;

    if cur_tick_id is null then
        -- nothing to do
        prev_tick_id := null;
        prev_tick_time := null;
        prev_tick_event_seq := null;
        return;
    end if;

    -- get next batch
    batch_id := nextval('pgque.batch_id_seq');
    -- Defense in depth: filter on sub_role = 'normal' so a stray coop_main
    -- row (e.g. memberless one that bypassed the rejection above) cannot be
    -- stamped with sub_batch. With FOR UPDATE held since the initial SELECT,
    -- sub_role cannot change here, so the filter is a guard against future
    -- regressions rather than a fix for a reachable bug today. The column
    -- name is qualified because the function declares a local PL/pgSQL
    -- variable also named sub_role.
    update pgque.subscription
    set
        sub_batch = batch_id,
        sub_next_tick = cur_tick_id,
        sub_active = now()
    where
        sub_queue = queue_id
        and sub_consumer = cons_id
        and pgque.subscription.sub_role = 'normal';
    return;
end;
$$ language plpgsql security definer set search_path = pgque, pg_catalog, pg_temp;

create or replace function pgque.next_batch_custom(
    in i_queue_name text,
    in i_consumer_name text,
    in i_min_lag interval,
    in i_min_count int4,
    in i_min_interval interval,
    out batch_id int8,
    out cur_tick_id int8,
    out prev_tick_id int8,
    out cur_tick_time timestamptz,
    out prev_tick_time timestamptz,
    out cur_tick_event_seq int8,
    out prev_tick_event_seq int8)
as $$
    select *
    from pgque._next_batch_custom(
        i_queue_name,
        i_consumer_name,
        i_min_lag,
        i_min_count,
        i_min_interval,
        false
    );
$$ language sql security definer set search_path = pgque, pg_catalog, pg_temp;

revoke execute on function pgque._next_batch_custom(
    text, text, interval, int4, interval, boolean)
    from public, pgque_reader, pgque_writer, pgque_admin;

create or replace function pgque.finish_batch(
    x_batch_id bigint)
returns integer as $$
-- ----------------------------------------------------------------------
-- Function: pgque.finish_batch(1)
--
--      Closes a batch.  No more operations can be done with events
--      of this batch.
--
-- Parameters:
--      x_batch_id      - id of batch.
--
-- Returns:
--      1 if batch was found, 0 otherwise.
-- Calls:
--      pgque._clear_member_cursor (coop_member branch)
-- Tables directly manipulated:
--      update - pgque.subscription
-- ----------------------------------------------------------------------
declare
    v_sub record;
begin
    select *
    into v_sub
    from pgque.subscription
    where sub_batch = x_batch_id
    for update;
    if not found then
        raise warning 'finish_batch: batch % not found', x_batch_id;
        return 0;
    end if;

    perform pgque._assert_unpaged(x_batch_id);

    if v_sub.sub_role = 'coop_main' then
        raise exception 'cannot finish cooperative main consumer batch % as normal active consumer', x_batch_id;
    elsif v_sub.sub_role = 'coop_member' then
        perform pgque._clear_member_cursor(v_sub.sub_queue, v_sub.sub_consumer);
    else
        update pgque.subscription
        set
            sub_active = now(),
            sub_last_tick = sub_next_tick,
            sub_next_tick = null,
            sub_batch = null
        where
            sub_queue = v_sub.sub_queue
            and sub_consumer = v_sub.sub_consumer;
    end if;

    return 1;
end;
$$ language plpgsql security definer set search_path = pgque, pg_catalog, pg_temp;

-- pgque cooperative consumers (experimental in PgQue 0.2)
create or replace function pgque._validate_coop_names(
    i_queue text,
    i_consumer text,
    i_subconsumer text)
returns void as $$
begin
    if i_queue is null or i_queue = '' then
        raise exception 'queue name must not be empty';
    end if;
    if i_consumer is null or i_consumer = '' then
        raise exception 'consumer name must not be empty';
    end if;
    if i_subconsumer is null or i_subconsumer = '' then
        raise exception 'subconsumer name must not be empty';
    end if;
    if position('.' in i_consumer) > 0 then
        raise exception 'cooperative consumer name must not contain dot: %', i_consumer;
    end if;
    if position('.' in i_subconsumer) > 0 then
        raise exception 'cooperative subconsumer name must not contain dot: %', i_subconsumer;
    end if;
end;
$$ language plpgsql security definer set search_path = pgque, pg_catalog, pg_temp;

-- Reset a coop_member subscription's batch token + tick window. Member rows
-- never advance sub_last_tick on their own — the main consumer owns the
-- cursor — so clearing both ticks releases the member without losing position.
create or replace function pgque._clear_member_cursor(
    p_queue_id int4,
    p_consumer_id int4)
returns void as $$
begin
    update pgque.subscription
    set
        sub_active = now(),
        sub_last_tick = null,
        sub_next_tick = null,
        sub_batch = null
    where
        sub_queue = p_queue_id
        and sub_consumer = p_consumer_id;
end;
$$ language plpgsql security definer set search_path = pgque, pg_catalog, pg_temp;

drop function if exists pgque.subscribe_subconsumer(text, text, text);
drop function if exists pgque.register_subconsumer(text, text, text);

create or replace function pgque.register_subconsumer(
    i_queue text,
    i_consumer text,
    i_subconsumer text,
    i_convert_normal boolean default false)
returns integer as $$
declare
    v_queue_id int4;
    v_main_consumer_id int4;
    v_member_consumer_id int4;
    v_main record;
    v_member record;
    v_member_name text;
    v_last_tick bigint;
    v_created integer := 0;
begin
    perform pgque._validate_coop_names(i_queue, i_consumer, i_subconsumer);
    v_member_name := i_consumer || '.' || i_subconsumer;

    select queue_id
    into v_queue_id
    from pgque.queue
    where queue_name = i_queue;
    if not found then
        raise exception 'Event queue not created yet';
    end if;

    if position('#' in i_consumer) > 0
        and pgque._is_partition_slot_consumer(v_queue_id, i_consumer)
    then
        raise exception 'consumer % on queue % is a partition slot consumer; cooperative subconsumers cannot attach to a partition slot',
            i_consumer, i_queue;
    end if;

    /*
     * NO KEY UPDATE serializes registrations without conflicting with the
     * KEY SHARE lock used by subscription's consumer FK. The upsert/re-read
     * path also serializes concurrent creation when there is no row to lock.
     */
    select co_id
    into v_main_consumer_id
    from pgque.consumer
    where co_name = i_consumer
    for no key update;
    if not found then
        insert into pgque.consumer (co_name)
        values (i_consumer)
        on conflict (co_name) do nothing;
        select co_id
        into v_main_consumer_id
        from pgque.consumer
        where co_name = i_consumer
        for no key update;
        if not found then
            raise exception 'pgque.register_subconsumer: failed to create consumer %', i_consumer;
        end if;
    end if;

    select *
    into v_main
    from pgque.subscription
    where
        sub_queue = v_queue_id
        and sub_consumer = v_main_consumer_id
    for update;
    if not found then
        select tick_id
        into v_last_tick
        from pgque.tick
        where tick_queue = v_queue_id
        order by
            tick_queue desc,
            tick_id desc
        limit 1;
        if not found then
            raise exception 'No ticks for this queue.  Please run ticker on database.';
        end if;

        insert into pgque.subscription (
            sub_queue,
            sub_consumer,
            sub_last_tick,
            sub_role
        )
        values (
            v_queue_id,
            v_main_consumer_id,
            v_last_tick,
            'coop_main'
        )
        returning * into v_main;
        v_created := 1;
    elsif v_main.sub_role = 'normal' then
        if not i_convert_normal then
            raise exception 'consumer % on queue % is already a normal consumer; explicit conversion is required', i_consumer, i_queue;
        end if;
        if v_main.sub_batch is not null then
            raise exception 'cannot convert active normal consumer % on queue % to cooperative main', i_consumer, i_queue;
        end if;

        update pgque.subscription
        set
            sub_role = 'coop_main',
            sub_active = now()
        where
            sub_queue = v_queue_id
            and sub_consumer = v_main_consumer_id
        returning * into v_main;
    elsif v_main.sub_role <> 'coop_main' then
        raise exception 'consumer % on queue % is not a cooperative main consumer', i_consumer, i_queue;
    end if;

    -- Use the same acquisition protocol for the cooperative member row.
    select co_id
    into v_member_consumer_id
    from pgque.consumer
    where co_name = v_member_name
    for no key update;
    if not found then
        insert into pgque.consumer (co_name)
        values (v_member_name)
        on conflict (co_name) do nothing;
        select co_id
        into v_member_consumer_id
        from pgque.consumer
        where co_name = v_member_name
        for no key update;
        if not found then
            raise exception 'pgque.register_subconsumer: failed to create consumer %', v_member_name;
        end if;
    end if;

    select *
    into v_member
    from pgque.subscription
    where
        sub_queue = v_queue_id
        and sub_consumer = v_member_consumer_id
    for update;
    if found then
        if v_member.sub_role <> 'coop_member' or v_member.sub_id <> v_main.sub_id then
            raise exception 'consumer name % on queue % is already registered incompatibly', v_member_name, i_queue;
        end if;

        update pgque.subscription
        set sub_active = now()
        where
            sub_queue = v_queue_id
            and sub_consumer = v_member_consumer_id;
        return v_created;
    end if;

    insert into pgque.subscription (
        sub_id,
        sub_queue,
        sub_consumer,
        sub_last_tick,
        sub_active,
        sub_batch,
        sub_next_tick,
        sub_role
    )
    values (
        v_main.sub_id,
        v_queue_id,
        v_member_consumer_id,
        null,
        now(),
        null,
        null,
        'coop_member'
    );
    return 1;
end;
$$ language plpgsql security definer set search_path = pgque, pg_catalog, pg_temp;

create or replace function pgque.subscribe_subconsumer(
    i_queue text,
    i_consumer text,
    i_subconsumer text,
    i_convert_normal boolean default false)
returns integer as $$
begin
    return pgque.register_subconsumer(i_queue, i_consumer, i_subconsumer, i_convert_normal);
end;
$$ language plpgsql security definer set search_path = pgque, pg_catalog, pg_temp;

create or replace function pgque.touch_subconsumer(
    i_queue text,
    i_consumer text,
    i_subconsumer text)
returns integer as $$
declare
    v_member_name text;
    v_cnt integer;
begin
    perform pgque._validate_coop_names(i_queue, i_consumer, i_subconsumer);
    v_member_name := i_consumer || '.' || i_subconsumer;

    update pgque.subscription as s
    set sub_active = clock_timestamp()
    from
        pgque.queue as q
        cross join pgque.consumer as c
    where
        q.queue_name = i_queue
        and c.co_name = v_member_name
        and s.sub_queue = q.queue_id
        and s.sub_consumer = c.co_id
        and s.sub_role = 'coop_member';
    get diagnostics v_cnt = row_count;
    return v_cnt;
end;
$$ language plpgsql security definer set search_path = pgque, pg_catalog, pg_temp;

create or replace function pgque._next_batch_coop(
    in i_queue text,
    in i_consumer text,
    in i_subconsumer text,
    in i_min_lag interval,
    in i_min_count int4,
    in i_min_interval interval,
    in i_dead_interval interval,
    in i_paged boolean,
    out batch_id bigint,
    out prev_tick_id bigint,
    out next_tick_id bigint)
as $$
declare
    v_queue_id int4;
    v_main_consumer_id int4;
    v_member_consumer_id int4;
    v_member_name text;
    v_main record;
    v_member record;
    v_victim record;
    v_prev_tick_time timestamptz;
    v_prev_tick_event_seq bigint;
    v_next_tick_time timestamptz;
    v_next_tick_event_seq bigint;
begin
    if i_paged then
        perform pgque._validate_coop_names(i_queue, i_consumer, i_subconsumer);
    else
        perform pgque.register_subconsumer(i_queue, i_consumer, i_subconsumer);
    end if;
    v_member_name := i_consumer || '.' || i_subconsumer;

    select
        q.queue_id,
        c.co_id
    into
        v_queue_id,
        v_main_consumer_id
    from
        pgque.queue as q
        cross join pgque.consumer as c
    where
        q.queue_name = i_queue
        and c.co_name = i_consumer;

    select *
    into v_main
    from pgque.subscription
    where
        sub_queue = v_queue_id
        and sub_consumer = v_main_consumer_id
        and sub_role = 'coop_main'
    for update;
    if not found then
        raise exception 'cooperative main consumer not found: %/%', i_queue, i_consumer;
    end if;

    select co_id
    into v_member_consumer_id
    from pgque.consumer
    where co_name = v_member_name;

    select *
    into v_member
    from pgque.subscription
    where
        sub_queue = v_queue_id
        and sub_consumer = v_member_consumer_id
        and sub_id = v_main.sub_id
        and sub_role = 'coop_member'
    for update;
    if not found then
        raise exception 'cooperative subconsumer not found: %/%/%', i_queue, i_consumer, i_subconsumer;
    end if;

    if v_member.sub_batch is not null then
        if not i_paged then
            perform pgque._assert_unpaged(v_member.sub_batch);
        end if;
        if not i_paged then
            update pgque.subscription
            set sub_active = now()
            where
                sub_queue = v_member.sub_queue
                and sub_consumer = v_member.sub_consumer;
        end if;
        batch_id := v_member.sub_batch;
        prev_tick_id := v_member.sub_last_tick;
        next_tick_id := v_member.sub_next_tick;
        return;
    end if;

    if i_dead_interval is not null then
        select candidate.*
        into v_victim
        from pgque.subscription as candidate
        left join pgque.page_state as page
            on page.active_batch_id = candidate.sub_batch
        where candidate.sub_queue = v_main.sub_queue
            and candidate.sub_id = v_main.sub_id
            and candidate.sub_role = 'coop_member'
            and candidate.sub_consumer <> v_member.sub_consumer
            and candidate.sub_batch is not null
            -- A receiver can wait past the dead threshold in this transaction.
            and candidate.sub_active < clock_timestamp() - i_dead_interval
            and (
                page.active_batch_id is null
                or (
                    i_paged
                    and (
                        page.pending_token is null
                        or page.pending_lease_until <= clock_timestamp()
                    )
                )
            )
        order by candidate.sub_active asc, candidate.sub_consumer asc
        for update of candidate skip locked
        limit 1;
        if found then
            -- The joined page predicate used the statement snapshot. Recheck
            -- after locking the victim so a concurrent renewal cannot be stolen.
            perform 1 from pgque.page_state
            where active_batch_id = v_victim.sub_batch
                and (not i_paged or (
                    pending_token is not null
                    and pending_lease_until > clock_timestamp()));
            if found then
                raise exception 'cooperative victim renewed; retry transaction'
                    using errcode = '40001';
            end if;
            batch_id := nextval('pgque.batch_id_seq');
            update pgque.subscription
            set
                sub_active = now(),
                sub_last_tick = v_victim.sub_last_tick,
                sub_next_tick = v_victim.sub_next_tick,
                sub_batch = batch_id
            where
                sub_queue = v_member.sub_queue
                and sub_consumer = v_member.sub_consumer;
            if i_paged and exists (
                select 1 from pgque.page_state
                where active_batch_id = v_victim.sub_batch
            ) then
                perform pgque._transfer_paged_active(
                    v_victim.sub_queue, v_victim.sub_consumer,
                    v_member.sub_consumer, batch_id);
            end if;
            perform pgque._clear_member_cursor(v_victim.sub_queue, v_victim.sub_consumer);
            prev_tick_id := v_victim.sub_last_tick;
            next_tick_id := v_victim.sub_next_tick;
            return;
        end if;
    end if;

    if v_main.sub_batch is not null then
        raise exception 'cooperative main consumer %/% has an unexpected active batch %', i_queue, i_consumer, v_main.sub_batch;
    end if;
    if v_main.sub_last_tick is null then
        raise exception 'PgQ corruption: cooperative main consumer % on queue % has no cursor', i_consumer, i_queue;
    end if;

    select
        tick_time,
        tick_event_seq
    into
        v_prev_tick_time,
        v_prev_tick_event_seq
    from pgque.tick
    where
        tick_queue = v_queue_id
        and tick_id = v_main.sub_last_tick;
    if not found then
        raise exception 'PgQ corruption: cooperative main consumer % on queue % does not see tick %', i_consumer, i_queue, v_main.sub_last_tick;
    end if;

    if i_min_interval is null and i_min_count is null then
        select
            tick_id,
            tick_time,
            tick_event_seq
        into
            next_tick_id,
            v_next_tick_time,
            v_next_tick_event_seq
        from pgque.tick
        where
            tick_id > v_main.sub_last_tick
            and tick_queue = v_queue_id
        order by
            tick_queue asc,
            tick_id asc
        limit 1;
    else
        select
            h.next_tick_id,
            h.next_tick_time,
            h.next_tick_seq
        into
            next_tick_id,
            v_next_tick_time,
            v_next_tick_event_seq
        from pgque.find_tick_helper(
            v_queue_id,
            v_main.sub_last_tick,
            v_prev_tick_time,
            v_prev_tick_event_seq,
            i_min_count,
            i_min_interval
        ) as h;
    end if;

    if i_min_lag is not null and next_tick_id is not null then
        if now() - v_next_tick_time < i_min_lag then
            next_tick_id := null;
        end if;
    end if;

    if next_tick_id is null then
        /*
         * Empty tick window: no batch allocated, no cursor advance.
         * sub_active is intentionally NOT refreshed here. The dead-interval
         * takeover query above requires sub_batch is not null, so an idle
         * member with stale sub_active cannot be victimized — refreshing
         * would just hide a worker that has stopped polling. Active members
         * (sub_batch is not null) refresh sub_active on the active-batch
         * return path; touch_subconsumer is the explicit heartbeat for idle
         * members that need to keep their identity warm.
         */
        prev_tick_id := null;
        return;
    end if;

    prev_tick_id := v_main.sub_last_tick;
    batch_id := nextval('pgque.batch_id_seq');

    update pgque.subscription
    set
        sub_active = now(),
        sub_last_tick = next_tick_id,
        sub_next_tick = null,
        sub_batch = null
    where
        sub_queue = v_main.sub_queue
        and sub_consumer = v_main.sub_consumer;

    update pgque.subscription
    set
        sub_active = now(),
        sub_last_tick = prev_tick_id,
        sub_next_tick = next_tick_id,
        sub_batch = batch_id
    where
        sub_queue = v_member.sub_queue
        and sub_consumer = v_member.sub_consumer;

    return;
end;
$$ language plpgsql security definer set search_path = pgque, pg_catalog, pg_temp;

create or replace function pgque.next_batch_custom(
    in i_queue text,
    in i_consumer text,
    in i_subconsumer text,
    in i_min_lag interval,
    in i_min_count int4,
    in i_min_interval interval,
    in i_dead_interval interval default null,
    out batch_id bigint,
    out prev_tick_id bigint,
    out next_tick_id bigint)
as $$
    select *
    from pgque._next_batch_coop(
        i_queue, i_consumer, i_subconsumer,
        i_min_lag, i_min_count, i_min_interval, i_dead_interval, false);
$$ language sql security definer set search_path = pgque, pg_catalog, pg_temp;

revoke execute on function pgque._next_batch_coop(
    text, text, text, interval, int4, interval, interval, boolean)
    from public, pgque_reader, pgque_writer, pgque_admin;

create or replace function pgque.next_batch(
    in i_queue text,
    in i_consumer text,
    in i_subconsumer text,
    in i_dead_interval interval default null)
returns bigint as $$
declare
    v_batch_id bigint;
begin
    select batch_id
    into v_batch_id
    from pgque.next_batch_custom(
            i_queue,
            i_consumer,
            i_subconsumer,
            null,
            null,
            null,
            i_dead_interval
        );
    return v_batch_id;
end;
$$ language plpgsql security definer set search_path = pgque, pg_catalog, pg_temp;

create or replace function pgque.unregister_subconsumer(
    i_queue text,
    i_consumer text,
    i_subconsumer text,
    i_batch_handling integer default 0)
returns integer as $$
declare
    v_queue_id int4;
    v_main_consumer_id int4;
    v_member_consumer_id int4;
    v_member_name text;
    v_main record;
    v_member record;
    v_ev record;
    v_max_retries int4;
    v_remaining integer;
begin
    perform pgque._validate_coop_names(i_queue, i_consumer, i_subconsumer);
    if i_batch_handling not in (0, 1) then
        raise exception 'unsupported batch_handling value: %', i_batch_handling;
    end if;
    v_member_name := i_consumer || '.' || i_subconsumer;

    select
        q.queue_id,
        c.co_id,
        coalesce(q.queue_max_retries, 5)
    into
        v_queue_id,
        v_main_consumer_id,
        v_max_retries
    from
        pgque.queue as q
        cross join pgque.consumer as c
    where
        q.queue_name = i_queue
        and c.co_name = i_consumer;
    if not found then
        return 0;
    end if;

    select *
    into v_main
    from pgque.subscription
    where
        sub_queue = v_queue_id
        and sub_consumer = v_main_consumer_id
        and sub_role = 'coop_main'
    for update;
    if not found then
        return 0;
    end if;

    select co_id
    into v_member_consumer_id
    from pgque.consumer
    where co_name = v_member_name;
    if not found then
        return 0;
    end if;

    select *
    into v_member
    from pgque.subscription
    where
        sub_queue = v_queue_id
        and sub_consumer = v_member_consumer_id
        and sub_id = v_main.sub_id
        and sub_role = 'coop_member'
    for update;
    if not found then
        return 0;
    end if;

    perform pgque._assert_unpaged(v_member.sub_batch);

    if v_member.sub_batch is not null then
        if i_batch_handling = 0 then
            raise exception 'cannot unregister active cooperative subconsumer %/%/% without batch_handling = 1', i_queue, i_consumer, i_subconsumer;
        end if;

        for v_ev in
            select
                ev_id,
                ev_time,
                ev_txid,
                ev_retry,
                ev_type,
                ev_data,
                ev_extra1,
                ev_extra2,
                ev_extra3,
                ev_extra4
            from pgque.get_batch_events(v_member.sub_batch)
        loop
            if coalesce(v_ev.ev_retry, 0) >= v_max_retries then
                /*
                 * ev_txid is bigint in get_batch_events (legacy PgQ
                 * signature); the text round-trip is the codebase
                 * convention to widen to xid8 without precision loss
                 * (see pgque.nack() for the same pattern).
                 */
                perform pgque.event_dead(
                    v_member.sub_batch,
                    v_ev.ev_id,
                    'subconsumer unregistered',
                    v_ev.ev_time,
                    v_ev.ev_txid::text::xid8,
                    v_ev.ev_retry,
                    v_ev.ev_type,
                    v_ev.ev_data,
                    v_ev.ev_extra1,
                    v_ev.ev_extra2,
                    v_ev.ev_extra3,
                    v_ev.ev_extra4
                );
            else
                /*
                 * 60 second retry delay matches pgque.nack()'s default
                 * (i_retry_after default '60 seconds'). Per-queue retry
                 * intervals are not configurable today; if that changes,
                 * read it alongside queue_max_retries above and pass it
                 * here.
                 */
                perform pgque.event_retry(v_member.sub_batch, v_ev.ev_id, 60);
            end if;
        end loop;

        perform pgque._clear_member_cursor(v_member.sub_queue, v_member.sub_consumer);
    end if;

    delete from pgque.subscription
    where
        sub_queue = v_queue_id
        and sub_consumer = v_member_consumer_id;

    perform 1
    from pgque.subscription
    where sub_consumer = v_member_consumer_id;
    if not found then
        delete from pgque.consumer
        where co_id = v_member_consumer_id;
    end if;

    select count(*)
    into v_remaining
    from pgque.subscription
    where
        sub_queue = v_queue_id
        and sub_id = v_main.sub_id
        and sub_role = 'coop_member';
    if v_remaining = 0 then
        update pgque.subscription
        set
            sub_role = 'normal',
            sub_active = now()
        where
            sub_queue = v_queue_id
            and sub_consumer = v_main_consumer_id
            and sub_role = 'coop_main';
    end if;

    return 1;
end;
$$ language plpgsql security definer set search_path = pgque, pg_catalog, pg_temp;

create or replace function pgque.unsubscribe_subconsumer(
    i_queue text,
    i_consumer text,
    i_subconsumer text,
    i_batch_handling integer default 0)
returns integer as $$
begin
    return pgque.unregister_subconsumer(i_queue, i_consumer, i_subconsumer, i_batch_handling);
end;
$$ language plpgsql security definer set search_path = pgque, pg_catalog, pg_temp;

create or replace function pgque.receive_coop(
    i_queue text,
    i_consumer text,
    i_subconsumer text,
    i_max_return int default 100,
    i_dead_interval interval default null)
returns setof pgque.message as $$
declare
    v_batch_id bigint;
    ev record;
    cnt int := 0;
begin
    if i_max_return < 1 then
        raise exception 'pgque.receive_coop: max_return must be >= 1, got %', i_max_return;
    end if;

    v_batch_id := pgque.next_batch(i_queue, i_consumer, i_subconsumer, i_dead_interval);
    if v_batch_id is null then
        return;
    end if;

    for ev in
        select
            ev_id,
            ev_type,
            ev_data,
            ev_retry,
            ev_time,
            ev_extra1,
            ev_extra2,
            ev_extra3,
            ev_extra4
        from pgque.get_batch_events(v_batch_id)
    loop
        if cnt = i_max_return then
            raise exception 'pgque.receive_coop: batch exceeds max_return of %', i_max_return
                using
                    errcode = '54000',
                    hint = 'Retry with a larger resource-safe max_return to receive the complete batch. Do not acknowledge after this error.';
        end if;
        return next row(
            ev.ev_id,
            v_batch_id,
            ev.ev_type,
            ev.ev_data,
            ev.ev_retry,
            ev.ev_time,
            ev.ev_extra1,
            ev.ev_extra2,
            ev.ev_extra3,
            ev.ev_extra4
        )::pgque.message;
        cnt := cnt + 1;
    end loop;

    -- Empty batch: release the member token so the subconsumer is not wedged
    -- on a tick window with no visible events. finish_batch on a coop_member
    -- clears sub_batch + sub_last_tick + sub_next_tick (it does not advance
    -- the main cursor, which already moved when the batch was allocated).
    if cnt = 0 then
        perform pgque.finish_batch(v_batch_id);
    end if;

    return;
end;
$$ language plpgsql security definer set search_path = pgque, pg_catalog, pg_temp;

-- ---------------------------------------------------------------------------
-- Experimental API comments + grants
-- ---------------------------------------------------------------------------
-- Cooperative consumer functions are consumer-side and go to pgque_reader.
-- See sql/pgque-additions/roles.sql for the producer/consumer split.

comment on function pgque.register_subconsumer(text, text, text, boolean) is
    'Experimental in PgQue 0.2. Function names, edge-case behavior, and client API shape may change before this feature is marked stable. Do not use this as the only processing path for critical workloads without idempotent handlers and stale-worker takeover tests.';
comment on function pgque.unregister_subconsumer(text, text, text, integer) is
    'Experimental in PgQue 0.2. Function names, edge-case behavior, and client API shape may change before this feature is marked stable. Do not use this as the only processing path for critical workloads without idempotent handlers and stale-worker takeover tests.';
comment on function pgque.subscribe_subconsumer(text, text, text, boolean) is
    'Experimental in PgQue 0.2. Function names, edge-case behavior, and client API shape may change before this feature is marked stable. Do not use this as the only processing path for critical workloads without idempotent handlers and stale-worker takeover tests.';
comment on function pgque.unsubscribe_subconsumer(text, text, text, integer) is
    'Experimental in PgQue 0.2. Function names, edge-case behavior, and client API shape may change before this feature is marked stable. Do not use this as the only processing path for critical workloads without idempotent handlers and stale-worker takeover tests.';
comment on function pgque.next_batch(text, text, text, interval) is
    'Experimental in PgQue 0.2. Function names, edge-case behavior, and client API shape may change before this feature is marked stable. Do not use this as the only processing path for critical workloads without idempotent handlers and stale-worker takeover tests.';
comment on function pgque.next_batch_custom(text, text, text, interval, int4, interval, interval) is
    'Experimental in PgQue 0.2. Function names, edge-case behavior, and client API shape may change before this feature is marked stable. Do not use this as the only processing path for critical workloads without idempotent handlers and stale-worker takeover tests.';
comment on function pgque.receive_coop(text, text, text, int, interval) is
    'Experimental in PgQue 0.2. Function names, edge-case behavior, and client API shape may change before this feature is marked stable. Do not use this as the only processing path for critical workloads without idempotent handlers and stale-worker takeover tests.';
comment on function pgque.touch_subconsumer(text, text, text) is
    'Experimental in PgQue 0.2. Function names, edge-case behavior, and client API shape may change before this feature is marked stable. Do not use this as the only processing path for critical workloads without idempotent handlers and stale-worker takeover tests.';

grant execute on function pgque.register_subconsumer(text, text, text, boolean) to pgque_reader;
grant execute on function pgque.unregister_subconsumer(text, text, text, integer) to pgque_reader;
grant execute on function pgque.subscribe_subconsumer(text, text, text, boolean) to pgque_reader;
grant execute on function pgque.unsubscribe_subconsumer(text, text, text, integer) to pgque_reader;
grant execute on function pgque.next_batch(text, text, text, interval) to pgque_reader;
grant execute on function pgque.next_batch_custom(text, text, text, interval, int4, interval, interval) to pgque_reader;
grant execute on function pgque.receive_coop(text, text, text, int, interval) to pgque_reader;
grant execute on function pgque.touch_subconsumer(text, text, text) to pgque_reader;

revoke execute on function pgque._next_batch_custom(
    text, text, interval, int4, interval, boolean)
from public, pgque_reader, pgque_writer, pgque_admin;
revoke execute on function pgque._validate_coop_names(text, text, text)
from public, pgque_reader, pgque_writer, pgque_admin;
revoke execute on function pgque._clear_member_cursor(int4, int4)
from public, pgque_reader, pgque_writer, pgque_admin;
revoke execute on function pgque._next_batch_coop(
    text, text, text, interval, int4, interval, interval, boolean)
from public, pgque_reader, pgque_writer, pgque_admin;

-- pgque-api/send.sql
-- pgque-api/send.sql -- Modern send/subscribe API layer
-- Copyright 2026 Nikolay Samokhvalov. Apache-2.0 license.
-- Includes code derived from PgQ (ISC license, Marko Kreen / Skype Technologies OU).
--
-- Implements default v0.1 API surface:
--   pgque.message type
--   pgque.send(queue, payload)                -- text + jsonb overloads
--   pgque.send(queue, type, payload)          -- text + jsonb overloads
--   pgque.send_batch(queue, type, payloads[]) -- text[] + jsonb[] overloads
--   pgque.subscribe(queue, consumer)
--   pgque.unsubscribe(queue, consumer)

/*
 * Overload resolution: an untyped string literal resolves to the text
 * overload (unknown -> text needs no cast, unknown -> jsonb does), so the
 * text path is the default; opt into jsonb with an explicit ::jsonb cast.
 *
 *   select pgque.send('orders', '{"k":1}');        -- send(text, text)
 *   select pgque.send('orders', '{"k":1}'::jsonb); -- send(text, jsonb)
 *
 * text stores bytes verbatim (no parse/canonicalization) but cannot hold NUL,
 * so true binary (protobuf, msgpack, bytea dumps) must be caller-encoded.
 * jsonb validates and canonicalizes at parse time. Storage (ev_data text) is
 * identical either way.
 */

-- pgque.message type (idempotent creation)
do $$
begin
    if to_regtype('pgque.message') is null then
        create type pgque.message as (
            msg_id      bigint,       -- ev_id
            batch_id    bigint,       -- batch containing this message
            type        text,         -- ev_type
            payload     text,         -- ev_data (caller casts to jsonb if needed)
            retry_count int4,         -- ev_retry (NULL for first delivery)
            created_at  timestamptz,  -- ev_time
            extra1      text,         -- ev_extra1
            extra2      text,         -- ev_extra2
            extra3      text,         -- ev_extra3
            extra4      text          -- ev_extra4
        );
    end if;
end $$;

/*
 * Recreating a wrapper whose argument names changed (v0.1.0 i_* -> v0.2 names)
 * needs drop-then-create -- create or replace rejects a name change. Drop only
 * the renamed wrappers (a blanket drop would break dependents and churn OIDs)
 * and capture each owner so a superuser-run upgrade keeps the original owner.
 */
create temporary table if not exists pgque_v01_wrapper_owners (
    sig text primary key,
    owner_name name not null
);

do $$
declare
    v_sig text;
    proc regprocedure;
    args text;
    v_owner_name name;
begin
    foreach v_sig in array array[
        'pgque.send(text,jsonb)',
        'pgque.send(text,text)',
        'pgque.send(text,text,jsonb)',
        'pgque.send(text,text,text)',
        'pgque.send_batch(text,text,jsonb[])',
        'pgque.send_batch(text,text,text[])',
        'pgque.subscribe(text,text)',
        'pgque.unsubscribe(text,text)'
    ] loop
        proc := to_regprocedure(v_sig);
        if proc is null then
            continue;
        end if;

        args := pg_get_function_arguments(proc);
        if args like 'i\_%' escape '\' then
            select r.rolname
            into v_owner_name
            from pg_proc as p
            join pg_roles as r on r.oid = p.proowner
            where p.oid = proc::oid;

            insert into pg_temp.pgque_v01_wrapper_owners (sig, owner_name)
            values (v_sig, v_owner_name)
            on conflict (sig) do update
                set owner_name = excluded.owner_name;

            execute format('drop function %s', proc);
        end if;
    end loop;
end $$;

-- pgque.send(queue, payload jsonb) -- send with default type, JSON payload
create or replace function pgque.send(queue_name text, payload jsonb)
returns bigint as $$
begin
    return pgque.insert_event(queue_name, 'default', payload::text);
end;
$$ language plpgsql security definer set search_path = pgque, pg_catalog, pg_temp;
revoke execute on function pgque.send(text, jsonb) from public;

-- pgque.send(queue, payload text) -- fast path, opaque textual payload.
create or replace function pgque.send(queue_name text, payload text)
returns bigint as $$
begin
    return pgque.insert_event(queue_name, 'default', payload);
end;
$$ language plpgsql security definer set search_path = pgque, pg_catalog, pg_temp;
revoke execute on function pgque.send(text, text) from public;

-- pgque.send(queue, type, payload jsonb) -- send with explicit type, JSON payload
create or replace function pgque.send(queue_name text, type_name text, payload jsonb)
returns bigint as $$
begin
    return pgque.insert_event(queue_name, type_name, payload::text);
end;
$$ language plpgsql security definer set search_path = pgque, pg_catalog, pg_temp;
revoke execute on function pgque.send(text, text, jsonb) from public;

-- pgque.send(queue, type, payload text) -- fast path with explicit type
create or replace function pgque.send(queue_name text, type_name text, payload text)
returns bigint as $$
begin
    return pgque.insert_event(queue_name, type_name, payload);
end;
$$ language plpgsql security definer set search_path = pgque, pg_catalog, pg_temp;
revoke execute on function pgque.send(text, text, text) from public;

-- pgque.insert_event_bulk(queue, type, payloads text[]) -- internal set-based primitive
/* One-pass bulk insert (not insert_event_raw per row); keep its queue lookup
   and queue_disable_insert replica-bypass in sync with insert_event_raw(). */
create or replace function pgque.insert_event_bulk(
    queue_name text, ev_type text, ev_data_list text[])
returns bigint[] as $$
declare
    -- Local aliases avoid ambiguity with table columns inside SQL statements.
    _queue_name alias for $1;
    _ev_type alias for $2;
    _ev_data_list alias for $3;
    qstate record;
    v_ids bigint[];
begin
    select
        pgque.quote_fqname(q.queue_data_pfx || '_' || q.queue_cur_table::text) as cur_table_name,
        q.queue_event_seq::regclass as queue_event_seq,
        q.queue_disable_insert
    into qstate
    from pgque.queue q
    where q.queue_name = _queue_name;

    if not found then
        raise exception 'queue not found: %', _queue_name;
    end if;

    if qstate.queue_disable_insert then
        /* Match insert_event_raw(): a disabled queue still accepts inserts
           under session_replication_role = 'replica' (replication paths). */
        if current_setting('session_replication_role') <> 'replica' then
            raise exception 'Insert into queue disallowed';
        end if;
    end if;

    execute format($sql$
        with input as materialized (
            select
                u.ord,
                u.payload as ev_data
            from unnest($2::text[]) with ordinality as u(payload, ord)
        ), numbered as materialized (
            select
                ord,
                nextval($1) as ev_id,
                ev_data
            from input
            order by ord
        ), ins as (
            insert into %s (
                ev_id, ev_time, ev_owner, ev_retry,
                ev_type, ev_data, ev_extra1, ev_extra2, ev_extra3, ev_extra4
            )
            select
                ev_id, $3, null, null,
                $4, ev_data, null, null, null, null
            from numbered
            /* Return order comes from array_agg(order by ord) below; this
               just keeps physical insertion roughly aligned with input. */
            order by ord
            returning ev_id
        )
        select coalesce(array_agg(numbered.ev_id order by numbered.ord), '{}'::bigint[])
        from numbered
        join ins using (ev_id)
    $sql$, qstate.cur_table_name)
    into v_ids
    using qstate.queue_event_seq, _ev_data_list, now(), _ev_type;

    return v_ids;
end;
$$ language plpgsql security definer set search_path = pgque, pg_catalog, pg_temp;

-- pgque.send_batch(queue, payloads jsonb[]) -- default-type batch send
create or replace function pgque.send_batch(queue_name text, payloads jsonb[])
returns bigint[] as $$
begin
    return pgque.send_batch(queue_name, 'default', payloads);
end;
$$ language plpgsql security definer set search_path = pgque, pg_catalog, pg_temp;
revoke execute on function pgque.send_batch(text, jsonb[]) from public;

-- pgque.send_batch(queue, type, payloads jsonb[]) -- set-based batch send
create or replace function pgque.send_batch(
    queue_name text, type_name text, payloads jsonb[])
returns bigint[] as $$
begin
    if payloads is null then
        raise exception 'payloads must not be null';
    end if;
    if cardinality(payloads) = 0 then
        return '{}'::bigint[];
    end if;

    return pgque.insert_event_bulk(queue_name, type_name, payloads::text[]);
end;
$$ language plpgsql security definer set search_path = pgque, pg_catalog, pg_temp;
revoke execute on function pgque.send_batch(text, text, jsonb[]) from public;

-- pgque.send_batch(queue, payloads text[]) -- default-type fast-path batch send
create or replace function pgque.send_batch(queue_name text, payloads text[])
returns bigint[] as $$
begin
    return pgque.send_batch(queue_name, 'default', payloads);
end;
$$ language plpgsql security definer set search_path = pgque, pg_catalog, pg_temp;
revoke execute on function pgque.send_batch(text, text[]) from public;

-- pgque.send_batch(queue, type, payloads text[]) -- set-based fast-path batch send
create or replace function pgque.send_batch(
    queue_name text, type_name text, payloads text[])
returns bigint[] as $$
begin
    if payloads is null then
        raise exception 'payloads must not be null';
    end if;
    if cardinality(payloads) = 0 then
        return '{}'::bigint[];
    end if;

    return pgque.insert_event_bulk(queue_name, type_name, payloads);
end;
$$ language plpgsql security definer set search_path = pgque, pg_catalog, pg_temp;
revoke execute on function pgque.send_batch(text, text, text[]) from public;

-- pgque.subscribe(queue, consumer) -- wrapper for register_consumer
create or replace function pgque.subscribe(queue text, consumer text)
returns integer as $$
begin
    /*
     * Reserve '#' for partition slot consumers ("<consumer>#<slot>/<n>", see
     * pgque.subscribe_slot). The plain receive/ack/nack guards treat any '#'
     * name as a slot consumer and refuse it, so registering a plain consumer
     * whose name contains '#' would permanently lock it out of those calls.
     * Reject the reserved character here instead of at first use.
     */
    if position('#' in consumer) > 0 then
        raise exception 'consumer name must not contain the reserved character #: %', consumer;
    end if;

    return pgque.register_consumer(queue, consumer);
end;
$$ language plpgsql security definer set search_path = pgque, pg_catalog, pg_temp;
revoke execute on function pgque.subscribe(text, text) from public;

-- pgque.unsubscribe(queue, consumer) -- wrapper for unregister_consumer
create or replace function pgque.unsubscribe(queue text, consumer text)
returns integer as $$
declare
    v_queue_id int4;
begin
    if position('#' in consumer) > 0 then
        select q.queue_id into v_queue_id
        from pgque.queue as q
        where q.queue_name = queue;
        if found and pgque._is_partition_slot_consumer(v_queue_id, consumer) then
            raise exception 'consumer % on queue % is a partition slot consumer; use pgque.unsubscribe_slot() or pgque.unsubscribe_partitioned()',
                consumer, queue;
        end if;
    end if;

    return pgque.unregister_consumer(queue, consumer);
end;
$$ language plpgsql security definer set search_path = pgque, pg_catalog, pg_temp;
revoke execute on function pgque.unsubscribe(text, text) from public;

-- Restore owners for wrappers that had to be dropped during v0.1.0 upgrade.
do $$
declare
    rec record;
    proc regprocedure;
begin
    if to_regclass('pg_temp.pgque_v01_wrapper_owners') is null then
        return;
    end if;

    for rec in select sig, owner_name from pg_temp.pgque_v01_wrapper_owners
    loop
        proc := to_regprocedure(rec.sig);
        if proc is not null then
            execute format('alter function %s owner to %I', proc, rec.owner_name);

            /* A restored non-superuser wrapper still calls the locked-down
               bulk primitive, so grant its owner execute -- deliberately
               persistent across idempotent reinstalls. */
            if rec.sig in (
                'pgque.send_batch(text,text,jsonb[])',
                'pgque.send_batch(text,text,text[])'
            ) then
                execute format(
                    'grant execute on function pgque.insert_event_bulk(text, text, text[]) to %I',
                    rec.owner_name
                );
            end if;
        end if;
    end loop;
end $$;

drop table if exists pg_temp.pgque_v01_wrapper_owners;

/* send* -> pgque_writer (producer); subscribe/unsubscribe -> pgque_reader
   (consumer). See sql/pgque-additions/roles.sql for the split rationale. */
grant execute on function pgque.send(text, jsonb)               to pgque_writer;
grant execute on function pgque.send(text, text)                to pgque_writer;
grant execute on function pgque.send(text, text, jsonb)         to pgque_writer;
grant execute on function pgque.send(text, text, text)          to pgque_writer;
grant execute on function pgque.send_batch(text, jsonb[])       to pgque_writer;
grant execute on function pgque.send_batch(text, text[])        to pgque_writer;
grant execute on function pgque.send_batch(text, text, jsonb[]) to pgque_writer;
grant execute on function pgque.send_batch(text, text, text[])  to pgque_writer;
/* Revoke before re-granting on pgque_reader: create or replace preserves
   function-level grants, so an in-place upgrade must clear the old writer
   grant explicitly. */
revoke execute on function pgque.subscribe(text, text)         from pgque_writer;
revoke execute on function pgque.unsubscribe(text, text)       from pgque_writer;
grant execute on function pgque.subscribe(text, text)           to pgque_reader;
grant execute on function pgque.unsubscribe(text, text)         to pgque_reader;

/* Internal primitive for the SECURITY DEFINER send_batch wrappers only. Not
   granted to pgque_admin (it inherits pgque_writer): writers enter through the
   audited send_batch() wrappers, not this low-level primitive. */
revoke execute on function pgque.insert_event_bulk(text, text, text[])
    from public, pgque_reader, pgque_writer, pgque_admin;

/* Re-apply deny-by-default: roles.sql's blanket revoke runs before the
   pgque-api/ files, so functions created here would otherwise keep
   PostgreSQL's default PUBLIC EXECUTE. */
revoke execute on all functions in schema pgque from public;


-- pgque-api/partition_keys.sql
-- pgque-api/partition_keys.sql -- Partition keys (Phase 1A)
-- Copyright 2026 Nikolay Samokhvalov. Apache-2.0 license.
-- Includes code derived from PgQ (ISC license, Marko Kreen / Skype Technologies OU).
--
-- Partition keys (blueprints/partition-keys/SPEC.md, Phase 1A):
--   pgque.send(queue, type, payload, partition_key)  -- jsonb + text overloads
--   pgque.subscribe_partitioned(queue, consumer, n)
--   pgque.subscribe_slot(queue, consumer, slot, n)
--   pgque.unsubscribe_slot(queue, consumer, slot)
--   pgque.unsubscribe_partitioned(queue, consumer)
--   pgque.claim_slot(queue, consumer, slot, worker, ttl)
--   pgque.release_slot(queue, consumer, slot, worker)
--   pgque.receive_partitioned(queue, consumer, slot, n, worker, max)
--   pgque.ack_partitioned(queue, consumer, slot, n, worker, batch_id)
--   view pgque.partition_slot_status
--
-- Producer idempotency (Phase 1B) is the separate, orthogonal
-- sql/pgque-api/send_idem.sql; it composes with this feature via
-- send_idem(..., partition_key) but neither requires the other.
--
/*
 * Design notes:
 *
 * * The mechanism is N independent slot consumers. Slot k of consumer C with
 *   fixed slot count N is the engine consumer "C#k/N": its own subscription,
 *   its own cursor. Every slot scans the full stream and filters server-side
 *   to its hash class -- read amplification is ~N x steady (SPEC R2), and a
 *   stalled slot pins rotation for the whole queue (SPEC R7): monitor
 *   pgque.partition_slot_status and alert on lag.
 *
 * * OWNERSHIP INVARIANT (SPEC section 6): receive_partitioned reaches the
 *   admin-only pgque.get_batch_cursor(4) i_extra_where hook because it is a
 *   SECURITY DEFINER function owned by the SAME role that ran sql/pgque.sql
 *   (a function owner may execute its own functions regardless of grants).
 *   This file MUST be installed by the pgque install owner. It does not
 *   depend on that owner holding pgque_admin.
 *
 * * Partition keys ride ev_extra1, so this works for send()-sourced queues
 *   only (triggers use ev_extra1 for the table name -- SPEC D1/R5). Events
 *   with a NULL partition key (e.g. sent through the keyless send()
 *   overloads) route to slot 0, so no event is ever silently dropped by the
 *   hash filter.
 *
 * * Slot ownership is a batch-granularity LEASE (worker id + TTL + epoch
 *   fencing token) stored in pgque.partition_slot. It is plain transactional
 *   DML -- no session state -- so it works under transaction-mode pooling
 *   (PgBouncer/Supavisor): any pooled connection can hold or renew a lease.
 *   receive_partitioned and ack_partitioned renew the lease and fence any
 *   worker that does not hold it. Crash recovery is lease expiry:
 *   a dead worker never releases, so after the TTL remainder another worker
 *   takes over. Takeover bumps the epoch, fencing the zombie -- its next
 *   receive/ack raises rather than double-acking (SPEC section 15).
 */

-- ---------------------------------------------------------------------------
-- Tables
-- ---------------------------------------------------------------------------

/*
 * Pinned slot count per (queue, consumer) -- SPEC D3. Written only inside
 * SECURITY DEFINER functions; revoked from app roles below (the dead_letter
 * pattern). A changed n is rejected, never silently applied.
 */
create table if not exists pgque.partition_consumer (
    queue_id    int4    not null references pgque.queue (queue_id) on delete cascade,
    co_name     text    not null,
    n           int4    not null,
    constraint partition_consumer_n_check check (n between 1 and 256),
    primary key (queue_id, co_name)
);

/*
 * Pre-flight guard for the constraint re-add below: a consumer created
 * before the n cap existed would otherwise abort the install with a bare
 * check-violation error. Name the row and the fix instead.
 */
create or replace function pgque._partition_n_cap_guard()
returns void as $$
declare
    v_bad record;
begin
    select q.queue_name, pc.co_name, pc.n into v_bad
    from pgque.partition_consumer as pc
    join pgque.queue as q on q.queue_id = pc.queue_id
    where pc.n not between 1 and 256
    order by q.queue_name, pc.co_name
    limit 1;
    if found then
        raise exception 'cannot apply the 256-slot cap: partitioned consumer % on queue % has n=%; first drain pending work or explicitly accept its loss; then remove every old slot with pgque.unsubscribe_slot(); re-run the install; only then recreate the consumer with pgque.subscribe_partitioned() and n <= 256',
            v_bad.co_name, v_bad.queue_name, v_bad.n;
    end if;
end;
$$ language plpgsql security definer set search_path = pgque, pg_catalog, pg_temp;

revoke execute on function pgque._partition_n_cap_guard() from public, pgque_reader, pgque_writer, pgque_admin;

/* Keep the constraint definition synchronized on idempotent installs. */
do $$
begin
    perform pgque._partition_n_cap_guard();
end $$;
alter table pgque.partition_consumer
    drop constraint if exists partition_consumer_n_check;
alter table pgque.partition_consumer
    add constraint partition_consumer_n_check check (n between 1 and 256);

/*
 * Per-slot lease -- SPEC D7/D8/section 15. A slot is owned by a worker id
 * for a TTL window; epoch is the monotonic fencing token, bumped on every
 * takeover of an expired lease. Written only inside SECURITY DEFINER
 * functions (same pattern as partition_consumer); revoked from app roles.
 * One row per subscribed slot, created by subscribe_partitioned or repaired
 * individually by subscribe_slot (forward-only: the missed window is lost).
 */
create table if not exists pgque.partition_slot (
    queue_id    int4 not null,
    co_name     text not null,
    slot        int4 not null,
    lease_owner text,
    lease_until timestamptz,
    lease_ttl   interval,
    epoch       bigint not null default 0,
    primary key (queue_id, co_name, slot),
    foreign key (queue_id, co_name) references pgque.partition_consumer (queue_id, co_name) on delete cascade
) with (fillfactor = 80);

alter table pgque.partition_slot set (fillfactor = 80);

/*
 * Only the old advisory-lock view needs replacement. Keep the lease view
 * and its dependents on reinstall; new status columns are appended below.
 * The older advisory-lock functions are replaced entirely by the lease model.
 */
do $$
begin
    if exists (
        select 1 from pg_catalog.pg_attribute
        where attrelid = pg_catalog.to_regclass('pgque.partition_slot_status')
          and attname = 'owner_pid' and not attisdropped
    ) then
        drop view pgque.partition_slot_status;
    end if;
end $$;
drop function if exists pgque.slot_lock_key(text, text, int);
drop function if exists pgque.claim_slot(text, text, int);
drop function if exists pgque.release_slot(text, text, int);
drop function if exists pgque.receive_partitioned(text, text, int, int, int);
drop function if exists pgque.ack_partitioned(text, text, int, int);
drop function if exists pgque.ack_partitioned(text, text, int, int, text);
drop function if exists pgque._partition_n(text, text, int, int);
drop function if exists pgque._touch_lease(int4, text, text, int, text);

/* PostgreSQL cannot rename function inputs in place. Recreate only exact
 * alpha contracts; modern reinstalls keep OIDs, grants and dependencies. */
do $$
declare
    v_actual_names text[];
    v_dependents text;
    v_function record;
    v_oid oid;
begin
    for v_function in
        select *
        from (values
            ('pgque.send(text,text,jsonb,text)',
                array['i_queue', 'i_type', 'i_payload', 'i_partition_key']),
            ('pgque.send(text,text,text,text)',
                array['i_queue', 'i_type', 'i_payload', 'i_partition_key']),
            ('pgque.subscribe_partitioned(text,text,integer)',
                array['i_queue', 'i_consumer', 'i_n']),
            ('pgque.subscribe_slot(text,text,integer,integer)',
                array['i_queue', 'i_consumer', 'i_slot', 'i_n']),
            ('pgque.unsubscribe_slot(text,text,integer)',
                array['i_queue', 'i_consumer', 'i_slot']),
            ('pgque.unsubscribe_partitioned(text,text)',
                array['i_queue', 'i_consumer']),
            ('pgque.claim_slot(text,text,integer,text,interval)',
                array['i_queue', 'i_consumer', 'i_slot', 'i_worker', 'i_ttl']),
            ('pgque.release_slot(text,text,integer,text)',
                array['i_queue', 'i_consumer', 'i_slot', 'i_worker']),
            ('pgque.receive_partitioned(text,text,integer,integer,text,integer)',
                array['i_queue', 'i_consumer', 'i_slot', 'i_n', 'i_worker', 'i_max']),
            ('pgque.nack_partitioned(text,text,integer,integer,text,pgque.message,interval,text)',
                array['i_queue', 'i_consumer', 'i_slot', 'i_n', 'i_worker', 'i_msg', 'i_retry_after', 'i_reason'])
        ) as alpha(signature, old_names)
    loop
        v_oid := to_regprocedure(v_function.signature)::oid;
        if v_oid is not null then
            select p.proargnames[1:p.pronargs] into v_actual_names
            from pg_proc as p
            where p.oid = v_oid;
            if v_actual_names = v_function.old_names then
                select string_agg(
                    distinct pg_catalog.pg_describe_object(
                        d.classid, d.objid, d.objsubid), ', ')
                into v_dependents
                from pg_catalog.pg_depend as d
                where d.refclassid = 'pg_catalog.pg_proc'::regclass
                  and d.refobjid = v_oid
                  and d.deptype in ('n', 'a');
                if v_dependents is not null then
                    raise exception 'cannot stabilize named arguments for % because dependent objects exist: %. Drop these dependents, run the transactional upgrade, then recreate them',
                        v_function.signature, v_dependents;
                end if;
                execute 'drop function ' || v_function.signature;
            end if;
        end if;
    end loop;
end $$;

-- ---------------------------------------------------------------------------
-- Internal helpers
-- ---------------------------------------------------------------------------

-- Calendar intervals can compare positive yet move a timestamp backward.
-- Call after ownership locks, with one captured clock per computed deadline.
create or replace function pgque._lease_deadline(
    i_now timestamptz, i_lease interval)
returns timestamptz as $$
declare
    v_until timestamptz;
begin
    if i_now is null or not isfinite(i_now)
        or i_lease is null or i_lease <= interval '0' then
        raise exception 'positive lease and finite reference time required' using errcode = '22023';
    end if;
    v_until := i_now + i_lease;
    if not isfinite(v_until) or v_until <= i_now then
        raise exception 'lease must produce a finite future deadline' using errcode = '22023';
    end if;
    return v_until;
exception when datetime_field_overflow then
    raise exception 'lease out of range' using errcode = '22023';
end;
$$ language plpgsql stable security definer set search_path = pgque, pg_catalog, pg_temp;

revoke execute on function pgque._lease_deadline(timestamptz, interval)
from public, pgque_reader, pgque_writer, pgque_admin;

-- Engine consumer name for slot k of consumer C with slot count N: "C#k/N".
create or replace function pgque._slot_name(
    i_consumer text, i_slot int, i_n int)
returns text as $$
select i_consumer || '#' || i_slot::text || '/' || i_n::text;
$$ language sql immutable;

/*
 * Shared guard for the consume path (receive/ack/nack_partitioned). Two
 * ordered checks, then a lease renewal; returns the pinned n.
 *
 * 1. Validate (queue, consumer, slot, n) against the pinned slot count
 *    BEFORE any lease error: a wrong-N caller is rejected clearly, never
 *    silently misrouted.
 * 2. Fence the lease: the caller must already hold it as a non-NULL i_worker. An
 *    expired lease still owned by the SAME worker (no successor took over)
 *    is renewed, not rejected -- no zombie exists. clock_timestamp() keeps
 *    lease math correct inside a long transaction.
 */
create or replace function pgque._slot_guard(
    i_queue text, i_consumer text, i_slot int, i_n int, i_worker text)
returns int4 as $$
declare
    v_n int4;
    v_queue_id int4;
    v_owner text;
    v_ttl interval;
    v_until timestamptz;
    v_now timestamptz;
    v_new_until timestamptz;
begin
    if i_queue is null or i_consumer is null or i_slot is null or i_n is null then
        raise exception 'queue, consumer, slot, and n must not be null';
    end if;

    select pc.n, pc.queue_id into v_n, v_queue_id
    from pgque.partition_consumer as pc
    join pgque.queue as q on q.queue_id = pc.queue_id
    where q.queue_name = i_queue
      and pc.co_name = i_consumer;
    if not found then
        raise exception 'consumer % on queue % is not a partitioned consumer; call pgque.subscribe_partitioned() first',
            i_consumer, i_queue;
    end if;

    if i_n <> v_n then
        raise exception 'wrong slot count for consumer % on queue %: pinned n=%, caller passed n=%',
            i_consumer, i_queue, v_n, i_n;
    end if;
    if i_slot < 0 or i_slot >= v_n then
        raise exception 'slot % out of range for consumer % on queue % (valid: 0..%)',
            i_slot, i_consumer, i_queue, v_n - 1;
    end if;

    select lease_owner, lease_ttl, lease_until
    into v_owner, v_ttl, v_until
    from pgque.partition_slot
    where queue_id = v_queue_id
      and co_name = i_consumer
      and slot = i_slot
    for update;
    if not found then
        raise exception 'slot % of consumer % on queue % is not subscribed; call pgque.subscribe_slot()',
            i_slot, i_consumer, i_queue;
    end if;

    if v_owner is null then
        raise exception 'slot % of consumer % on queue % is not leased; call pgque.claim_slot() first',
            i_slot, i_consumer, i_queue;
    end if;
    if v_owner is distinct from i_worker then
        raise exception 'lease on slot % of consumer % on queue % is held by worker %, not %; fenced',
            i_slot, i_consumer, i_queue, v_owner, i_worker;
    end if;

    /*
     * Renew the lease once at least min(1s, ttl/4) has elapsed, or whenever
     * expired/unset. Avoids heap/WAL churn during tight idle poll loops while
     * still guaranteeing multiple renewals before expiry.
     */
    v_now := clock_timestamp();
    v_new_until := pgque._lease_deadline(v_now, v_ttl);
    if v_until is null
        or v_until <= v_now
        or (v_new_until - v_until) >= least(interval '1 second', v_ttl / 4)
    then
        update pgque.partition_slot
        set lease_until = v_new_until
        where queue_id = v_queue_id
          and co_name = i_consumer
          and slot = i_slot;
    end if;

    return v_n;
end;
$$ language plpgsql security definer set search_path = pgque, pg_catalog, pg_temp;

-- The slot's open engine batch (null when none); raises if unsubscribed.
create or replace function pgque._slot_batch(
    i_queue text, i_consumer text, i_slot int, i_n int)
returns bigint as $$
declare
    v_batch_id bigint;
begin
    select s.sub_batch into v_batch_id
    from pgque.subscription as s
    join pgque.queue as q on q.queue_id = s.sub_queue
    join pgque.consumer as c on c.co_id = s.sub_consumer
    where q.queue_name = i_queue
      and c.co_name = pgque._slot_name(i_consumer, i_slot, i_n);
    if not found then
        raise exception 'slot % of consumer % is not subscribed to queue %',
            i_slot, i_consumer, i_queue;
    end if;
    return v_batch_id;
end;
$$ language plpgsql security definer set search_path = pgque, pg_catalog, pg_temp;

-- ---------------------------------------------------------------------------
-- Producer: keyed send
-- ---------------------------------------------------------------------------

-- pgque.send(queue, type, payload jsonb, partition_key) -- keyed JSON send
create or replace function pgque.send(
    queue_name text, type_name text, payload jsonb, partition_key text)
returns bigint as $$
begin
    return pgque.insert_event(queue_name, type_name, payload::text,
        partition_key, null, null, null);
end;
$$ language plpgsql security definer set search_path = pgque, pg_catalog, pg_temp;
revoke execute on function pgque.send(text, text, jsonb, text) from public;

/*
 * pgque.send(queue, type, payload text, partition_key) -- keyed fast path.
 * Same verbatim-bytes contract as pgque.send(text, text, text): no jsonb
 * round-trip; see sql/pgque-api/send.sql.
 */
create or replace function pgque.send(
    queue_name text, type_name text, payload text, partition_key text)
returns bigint as $$
begin
    return pgque.insert_event(queue_name, type_name, payload,
        partition_key, null, null, null);
end;
$$ language plpgsql security definer set search_path = pgque, pg_catalog, pg_temp;
revoke execute on function pgque.send(text, text, text, text) from public;

-- ---------------------------------------------------------------------------
-- Slot registration (enforced N)
-- ---------------------------------------------------------------------------

/*
 * Atomically materialize every slot for a partitioned consumer at one shared
 * tick. Existing complete setup is idempotent and never repositions cursors;
 * existing partial setup requires an explicit repair decision.
 */
create or replace function pgque.subscribe_partitioned(
    queue_name text, consumer text, n int)
returns void as $$
#variable_conflict use_column
declare
    i_queue alias for $1;
    i_consumer alias for $2;
    i_n alias for $3;
    v_queue_id int4;
    v_n int4;
    v_start_tick bigint;
    v_created boolean;
    v_complete_slots int4;
    v_registered int4;
    v_slot int4;
    v_slot_name text;
begin
    if i_queue is null or i_queue = '' then
        raise exception 'queue name must not be empty';
    end if;
    if i_consumer is null or i_consumer = '' then
        raise exception 'consumer name must not be empty';
    end if;
    if position('#' in i_consumer) > 0 then
        raise exception 'partitioned consumer name must not contain #: %', i_consumer;
    end if;
    if i_n is null or i_n < 1 or i_n > 256 then
        raise exception 'slot count n must be between 1 and 256, got %', i_n;
    end if;

    select queue_id into v_queue_id
    from pgque.queue
    where queue_name = i_queue;
    if not found then
        raise exception 'queue not found: %', i_queue;
    end if;

    /*
     * ON CONFLICT waits for a concurrent creator. The follow-up row lock makes
     * complete-state inspection serialize with other lifecycle calls. If
     * teardown removed the conflicting row, retry creation at a fresh snapshot.
     */
    loop
        insert into pgque.partition_consumer (queue_id, co_name, n)
        values (v_queue_id, i_consumer, i_n)
        on conflict (queue_id, co_name) do nothing
        returning n into v_n;
        v_created := found;
        exit when v_created;

        select pc.n into v_n
        from pgque.partition_consumer as pc
        where pc.queue_id = v_queue_id
          and pc.co_name = i_consumer
        for no key update;
        exit when found;
    end loop;

    if not v_created then
        if v_n <> i_n then
            raise exception 'consumer % on queue % is pinned to n=%; got n=% (tear down with pgque.unsubscribe_partitioned() to change the slot count)',
                i_consumer, i_queue, v_n, i_n;
        end if;

        select count(*) into v_complete_slots
        from generate_series(0, i_n - 1) as gs(slot)
        join pgque.partition_slot as ps
            on ps.queue_id = v_queue_id
            and ps.co_name = i_consumer
            and ps.slot = gs.slot
        join pgque.consumer as c
            on c.co_name = pgque._slot_name(i_consumer, gs.slot, i_n)
        join pgque.subscription as s
            on s.sub_queue = v_queue_id
            and s.sub_consumer = c.co_id;
        if v_complete_slots <> i_n then
            raise exception 'partitioned consumer % on queue % has incomplete setup (% of % slots subscribed); repair with pgque.subscribe_slot() (forward-only: events ticked while a slot was missing stay lost) or recreate it via pgque.unsubscribe_partitioned() before producing',
                i_consumer, i_queue, v_complete_slots, i_n;
        end if;

        return;
    end if;

    select tick_id into v_start_tick
    from pgque.tick
    where tick_queue = v_queue_id
    order by tick_id desc
    limit 1;
    if not found then
        raise exception 'no ticks for queue: %', i_queue;
    end if;

    for v_slot in 0..i_n - 1 loop
        v_slot_name := pgque._slot_name(i_consumer, v_slot, i_n);
        v_registered := pgque.register_consumer_at(
            i_queue, v_slot_name, v_start_tick);
        if v_registered <> 1 then
            raise exception 'consumer name % is already registered on queue %; cannot reuse it for partition slot %/% (a legacy non-partitioned consumer with that name must be removed first with pgque.unsubscribe())',
                v_slot_name, i_queue, v_slot, i_n;
        end if;

        insert into pgque.partition_slot (queue_id, co_name, slot)
        values (v_queue_id, i_consumer, v_slot);
    end loop;
end;
$$ language plpgsql security definer set search_path = pgque, pg_catalog, pg_temp;
revoke execute on function pgque.subscribe_partitioned(text, text, int) from public;

/*
 * Alpha-compatible single-slot registration. Prefer subscribe_partitioned for
 * new consumers; use this only for explicit repair or controlled setup work.
 * Repair closes the gap going forward only: the slot starts at the current
 * tick, and events ticked while it was missing are permanently lost (recreate
 * the consumer via unsubscribe_partitioned before producing to avoid that).
 */
create or replace function pgque.subscribe_slot(
    queue_name text, consumer text, slot int, n int)
returns void as $$
#variable_conflict use_column
declare
    i_queue alias for $1;
    i_consumer alias for $2;
    i_slot alias for $3;
    i_n alias for $4;
    v_queue_id int4;
    v_n int4;
    v_slot_name text;
    v_slot_materialized boolean;
    v_registered int;
begin
    if i_queue is null or i_queue = '' then
        raise exception 'queue name must not be empty';
    end if;
    if i_consumer is null or i_consumer = '' then
        raise exception 'consumer name must not be empty';
    end if;
    if position('#' in i_consumer) > 0 then
        raise exception 'partitioned consumer name must not contain #: %', i_consumer;
    end if;
    if i_n is null or i_n < 1 or i_n > 256 then
        raise exception 'slot count n must be between 1 and 256, got %', i_n;
    end if;
    if i_slot is null or i_slot < 0 or i_slot >= i_n then
        raise exception 'slot % out of range for n=% (valid: 0..%)', i_slot, i_n, i_n - 1;
    end if;

    select queue_id into v_queue_id
    from pgque.queue
    where queue_name = i_queue;
    if not found then
        raise exception 'queue not found: %', i_queue;
    end if;

    /*
     * First call for (queue, consumer) pins n; later calls must match it
     * (SPEC D3). The no-op conflict update locks the existing row and
     * returns the pinned value race-free.
     */
    insert into pgque.partition_consumer as pc (queue_id, co_name, n)
    values (v_queue_id, i_consumer, i_n)
    on conflict (queue_id, co_name) do update set n = pc.n
    returning pc.n into v_n;
    if v_n <> i_n then
        raise exception 'consumer % on queue % is pinned to n=%; got n=% (tear down with pgque.unsubscribe_partitioned() to change the slot count)',
            i_consumer, i_queue, v_n, i_n;
    end if;

    v_slot_name := pgque._slot_name(i_consumer, i_slot, i_n);
    select exists (
        select 1
        from pgque.partition_slot as ps
        where ps.queue_id = v_queue_id
          and ps.co_name = i_consumer
          and ps.slot = i_slot
    ) into v_slot_materialized;

    /*
     * register_consumer returns zero for an existing subscription. That is
     * idempotent only when this slot was already materialized; otherwise the
     * generated name belongs to an ordinary consumer. Raising also rolls back
     * a partition_consumer row inserted above.
     */
    v_registered := pgque.register_consumer(i_queue, v_slot_name);
    if v_registered = 0 and not v_slot_materialized then
        raise exception 'consumer name % is already registered as an ordinary consumer on queue %; cannot reuse it for partition slot %/%',
            v_slot_name, i_queue, i_slot, i_n;
    end if;

    -- Materialize the slot's lease row (unleased). Idempotent re-subscribe.
    insert into pgque.partition_slot (queue_id, co_name, slot)
    values (v_queue_id, i_consumer, i_slot)
    on conflict (queue_id, co_name, slot) do nothing;
end;
$$ language plpgsql security definer set search_path = pgque, pg_catalog, pg_temp;
revoke execute on function pgque.subscribe_slot(text, text, int, int) from public;

/*
 * Drop one slot subscription. NOTE: unregister_consumer cascades the slot's
 * retry rows and its dead_letter audit (SPEC section 8, teardown). When the
 * last slot of (queue, consumer) is dropped, the pinned-N row is removed --
 * which cascades any remaining partition_slot rows via the FK -- so a fresh
 * subscribe_slot may choose a new N.
 */
create or replace function pgque.unsubscribe_slot(
    queue_name text, consumer text, slot int)
returns void as $$
#variable_conflict use_column
declare
    i_queue alias for $1;
    i_consumer alias for $2;
    i_slot alias for $3;
    v_queue_id int4;
    v_n int4;
    v_subscribed int4;
begin
    select pc.n, q.queue_id into v_n, v_queue_id
    from pgque.partition_consumer as pc
    join pgque.queue as q on q.queue_id = pc.queue_id
    where q.queue_name = i_queue
      and pc.co_name = i_consumer
    -- Serialize lifecycle calls without blocking lease-update FK key shares.
    for no key update of pc;
    if not found then
        return;
    end if;

    if i_slot is null or i_slot < 0 or i_slot >= v_n then
        raise exception 'slot % out of range for consumer % on queue % (valid: 0..%)',
            i_slot, i_consumer, i_queue, v_n - 1;
    end if;

    /*
     * Dropping one slot of a complete consumer is the documented repair /
     * controlled path, but it creates the incomplete-setup state that
     * subscribe_partitioned rejects -- never do it silently. Genuine slots
     * are counted catalog-driven (partition_slot row AND subscription): a
     * legacy consumer that merely shares the name shape does not count.
     */
    select count(*) into v_subscribed
    from pgque.partition_slot as ps
    join pgque.consumer as c
        on c.co_name = pgque._slot_name(i_consumer, ps.slot, v_n)
    join pgque.subscription as s
        on s.sub_queue = v_queue_id
        and s.sub_consumer = c.co_id
    where ps.queue_id = v_queue_id
      and ps.co_name = i_consumer;
    if v_n > 1 and v_subscribed = v_n then
        raise warning 'dropping slot % leaves partitioned consumer % on queue % with incomplete setup; repair forward-only with pgque.subscribe_slot() or tear down with pgque.unsubscribe_partitioned()',
            i_slot, i_consumer, i_queue;
    end if;

    -- Lock a genuine slot before its subscription, like receive/page ack.
    -- A name-shaped legacy consumer without this row is not ours to delete.
    perform 1
    from pgque.partition_slot
    where queue_id = v_queue_id
      and co_name = i_consumer
      and slot = i_slot
    for update;
    if found then
        perform pgque.unregister_consumer(i_queue, pgque._slot_name(i_consumer, i_slot, v_n));

        delete from pgque.partition_slot
        where queue_id = v_queue_id
          and co_name = i_consumer
          and slot = i_slot;
    end if;

    /* Same catalog-driven rule for last-slot cleanup: only genuine slots
       keep the pinned-N row alive, never a name-shaped legacy consumer. */
    perform 1
    from pgque.partition_slot as ps
    join pgque.consumer as c
        on c.co_name = pgque._slot_name(i_consumer, ps.slot, v_n)
    join pgque.subscription as s
        on s.sub_queue = v_queue_id
        and s.sub_consumer = c.co_id
    where ps.queue_id = v_queue_id
      and ps.co_name = i_consumer;
    if not found then
        delete from pgque.partition_consumer
        where queue_id = v_queue_id
          and co_name = i_consumer;
    end if;
end;
$$ language plpgsql security definer set search_path = pgque, pg_catalog, pg_temp;
revoke execute on function pgque.unsubscribe_slot(text, text, int) from public;

/*
 * Whole-consumer teardown -- the inverse of subscribe_partitioned. Drops
 * every slot subscription and the pinned-N row in one transaction. Partial
 * setups (some slots already gone) tear down cleanly -- this is the recreate
 * path the incomplete-setup error points to -- and an absent consumer is a
 * no-op with a notice. Only catalog-registered slots (partition_slot rows)
 * are dropped: a legacy consumer that merely shares the name shape is left
 * untouched (remove it with plain pgque.unsubscribe()). NOTE:
 * unregister_consumer cascades each slot's retry rows and dead_letter audit
 * (SPEC section 8, teardown).
 */
create or replace function pgque.unsubscribe_partitioned(
    queue_name text, consumer text)
returns void as $$
#variable_conflict use_column
declare
    i_queue alias for $1;
    i_consumer alias for $2;
    v_queue_id int4;
    v_n int4;
    v_slot int4;
begin
    select pc.n, q.queue_id into v_n, v_queue_id
    from pgque.partition_consumer as pc
    join pgque.queue as q on q.queue_id = pc.queue_id
    where q.queue_name = i_queue
      and pc.co_name = i_consumer
    -- Serialize lifecycle calls without blocking lease-update FK key shares.
    for no key update of pc;
    if not found then
        raise notice 'partitioned consumer % on queue % does not exist; nothing to tear down',
            i_consumer, i_queue;
        return;
    end if;

    -- Lock every slot before any subscription to match receive/page ack.
    perform 1
    from pgque.partition_slot as ps
    where ps.queue_id = v_queue_id
      and ps.co_name = i_consumer
    order by ps.slot
    for update;

    -- unregister_consumer returns 0 for a slot whose subscription is gone.
    for v_slot in
        select ps.slot
        from pgque.partition_slot as ps
        where ps.queue_id = v_queue_id
          and ps.co_name = i_consumer
        order by ps.slot
    loop
        perform pgque.unregister_consumer(
            i_queue, pgque._slot_name(i_consumer, v_slot, v_n));
    end loop;

    -- Cascades the remaining partition_slot lease rows.
    delete from pgque.partition_consumer
    where queue_id = v_queue_id
      and co_name = i_consumer;
end;
$$ language plpgsql security definer set search_path = pgque, pg_catalog, pg_temp;
revoke execute on function pgque.unsubscribe_partitioned(text, text) from public;

-- ---------------------------------------------------------------------------
-- Slot lease -- SPEC D7/D8/section 15
-- ---------------------------------------------------------------------------

/*
 * Claim (or renew) the lease on a slot for a worker id. Returns the epoch
 * fencing token, or null if the slot is locked by another transaction or
 * leased by another live worker (the claim loop moves to the next slot). The lease
 * can still belong to this worker while another transaction renews it; a
 * busy NULL result does not prove loss of the existing lease. The lease
 * lives in pgque.partition_slot -- plain transactional DML, no session state
 * -- so it survives transaction-mode pooling. Uses clock_timestamp() so a
 * pg_sleep inside a transaction correctly ages a short TTL.
 *
 *   owner re-claim  -- renew the window, epoch UNCHANGED.
 *   free / expired  -- takeover: epoch += 1, return the NEW (fencing) epoch.
 *   live, other own -- return null.
 */
create or replace function pgque.claim_slot(
    queue_name text, consumer text, slot int, worker text,
    ttl interval default '30 seconds')
returns bigint as $$
#variable_conflict use_column
declare
    i_queue alias for $1;
    i_consumer alias for $2;
    i_slot alias for $3;
    i_worker alias for $4;
    i_ttl alias for $5;
    v_queue_id int4;
    v_n int4;
    v_owner text;
    v_until timestamptz;
    v_epoch bigint;
begin
    if i_worker is null or i_worker = '' then
        raise exception 'worker id must not be empty';
    end if;
    if i_ttl is null or not isfinite(i_ttl) or i_ttl < interval '1 second' then
        raise exception 'lease ttl must be a finite interval >= 1 second, got %', i_ttl;
    end if;

    select pc.queue_id, pc.n into v_queue_id, v_n
    from pgque.partition_consumer as pc
    join pgque.queue as q on q.queue_id = pc.queue_id
    where q.queue_name = i_queue
      and pc.co_name = i_consumer;
    if not found then
        raise exception 'consumer % on queue % is not a partitioned consumer; call pgque.subscribe_partitioned() first',
            i_consumer, i_queue;
    end if;
    if i_slot is null or i_slot < 0 or i_slot >= v_n then
        raise exception 'slot % out of range for consumer % on queue % (valid: 0..%)',
            i_slot, i_consumer, i_queue, v_n - 1;
    end if;

    select lease_owner, lease_until, epoch into v_owner, v_until, v_epoch
    from pgque.partition_slot
    where queue_id = v_queue_id
      and co_name = i_consumer
      and slot = i_slot
    for update skip locked;
    if not found then
        /* A matching row that could not be locked is busy in another
           transaction. Steer the caller to its next candidate slot. */
        perform 1
        from pgque.partition_slot
        where queue_id = v_queue_id
          and co_name = i_consumer
          and slot = i_slot;
        if found then
            return null;
        end if;

        raise exception 'slot % of consumer % on queue % is not subscribed; call pgque.subscribe_slot()',
            i_slot, i_consumer, i_queue;
    end if;

    if v_owner = i_worker then
        -- Renew: same epoch, no takeover.
        update pgque.partition_slot
        set lease_until = pgque._lease_deadline(clock_timestamp(), i_ttl),
            lease_ttl = i_ttl
        where queue_id = v_queue_id
          and co_name = i_consumer
          and slot = i_slot;
        return v_epoch;
    elsif v_owner is null or v_until <= clock_timestamp() then
        -- Takeover of a free or expired lease: bump the fencing epoch.
        v_epoch := v_epoch + 1;
        update pgque.partition_slot
        set lease_owner = i_worker,
            lease_until = pgque._lease_deadline(clock_timestamp(), i_ttl),
            lease_ttl = i_ttl,
            epoch = v_epoch
        where queue_id = v_queue_id
          and co_name = i_consumer
          and slot = i_slot;
        return v_epoch;
    end if;

    -- Leased by another live worker.
    return null;
end;
$$ language plpgsql security definer set search_path = pgque, pg_catalog, pg_temp;
revoke execute on function pgque.claim_slot(text, text, int, text, interval) from public;

/*
 * Release a lease at a batch boundary. Only the owning worker may release
 * (a non-owner, including NULL, returns false, never raises). The epoch is KEPT so a
 * later takeover still advances the fencing token monotonically. Returns
 * true if this worker held the lease and it was cleared. An owner release
 * raises while the slot has an open batch.
 */
create or replace function pgque.release_slot(
    queue_name text, consumer text, slot int, worker text)
returns boolean as $$
#variable_conflict use_column
declare
    i_queue alias for $1;
    i_consumer alias for $2;
    i_slot alias for $3;
    i_worker alias for $4;
    v_queue_id int4;
    v_n int4;
    v_owner text;
    v_batch_id bigint;
begin
    select ps.queue_id, ps.lease_owner, pc.n into v_queue_id, v_owner, v_n
    from pgque.partition_slot as ps
    join pgque.queue as q on q.queue_id = ps.queue_id
    join pgque.partition_consumer as pc
      on pc.queue_id = ps.queue_id
     and pc.co_name = ps.co_name
    where q.queue_name = i_queue
      and ps.co_name = i_consumer
      and ps.slot = i_slot
    for update of ps;
    if not found then
        raise exception 'slot % of consumer % on queue % is not subscribed; call pgque.subscribe_slot()',
            i_slot, i_consumer, i_queue;
    end if;

    if v_owner is null or v_owner is distinct from i_worker then
        return false;
    end if;

    /* The slot lock serializes this check with partition receive and ack.
       Any open batch, including one between pages, prevents release: a
       successor could otherwise process it while this worker is still busy.
       Crash recovery must go through lease expiry. */
    v_batch_id := pgque._slot_batch(i_queue, i_consumer, i_slot, v_n);
    if v_batch_id is not null then
        raise exception 'cannot release slot % of consumer % on queue % while batch % is open; ack the batch first',
            i_slot, i_consumer, i_queue, v_batch_id;
    end if;

    update pgque.partition_slot
    set lease_owner = null,
        lease_until = null,
        lease_ttl = null
    where queue_id = v_queue_id
      and co_name = i_consumer
      and slot = i_slot;
    return true;
end;
$$ language plpgsql security definer set search_path = pgque, pg_catalog, pg_temp;
revoke execute on function pgque.release_slot(text, text, int, text) from public;

-- ---------------------------------------------------------------------------
-- Slot consume path
-- ---------------------------------------------------------------------------

/*
 * pgque.receive_partitioned() -- receive the slot's hash class of the stream.
 * Wraps next_batch + the admin-only get_batch_cursor(4) i_extra_where hook.
 * Works under SECURITY DEFINER through co-ownership with get_batch_cursor
 * (see the OWNERSHIP INVARIANT in the file header), NOT the receive()/nack()
 * pattern of calling reader-granted internals.
 *
 * The filter predicate is built with format() from the VALIDATED integers n
 * and slot only -- caller strings never reach the trusted-SQL sink. NULL
 * partition keys route to slot 0 (see header).
 *
 * Contract mirrors pgque.receive(): the lease is fenced and renewed first
 * (after N validation); i_max is a fail-closed safety ceiling for the slot's
 * complete current batch; an unacked batch is re-issued idempotently. An
 * empty filtered slice is finished immediately so the slot cursor advances.
 */
create or replace function pgque.receive_partitioned(
    queue_name text, consumer text, slot int, n int, worker text,
    max_return int default 100)
returns setof pgque.message as $$
#variable_conflict use_column
declare
    i_queue alias for $1;
    i_consumer alias for $2;
    i_slot alias for $3;
    i_n alias for $4;
    i_worker alias for $5;
    i_max alias for $6;
    v_n int4;
    v_batch_id bigint;
    v_cname text;
    ev record;
    cnt int := 0;
    v_probe_count bigint;
begin
    if i_max is null or i_max < 1 then
        raise exception 'pgque.receive_partitioned: max must be >= 1, got %', i_max;
    end if;

    -- Reject wrong-N, fence the lease, renew it for this batch.
    v_n := pgque._slot_guard(i_queue, i_consumer, i_slot, i_n, i_worker);

    v_batch_id := pgque.next_batch(i_queue, pgque._slot_name(i_consumer, i_slot, v_n));
    if v_batch_id is null then
        return;
    end if;

    perform pgque._assert_unpaged(v_batch_id);

    v_cname := 'pgque_part_' || v_batch_id::text;
    for ev in
        select ev_id, ev_time, ev_retry, ev_type, ev_data,
               ev_extra1, ev_extra2, ev_extra3, ev_extra4
        from pgque.get_batch_cursor(v_batch_id, v_cname, i_max,
            format('(case when ev_extra1 is null then 0 else (pg_catalog.hashtextextended(ev_extra1, 0) %% %s + %s) %% %s end) = %s',
                v_n, v_n, v_n, i_slot))
    loop
        return next row(
            ev.ev_id, v_batch_id, ev.ev_type, ev.ev_data,
            ev.ev_retry, ev.ev_time,
            ev.ev_extra1, ev.ev_extra2, ev.ev_extra3, ev.ev_extra4
        )::pgque.message;
        cnt := cnt + 1;
    end loop;

    /* Probe one row past the ceiling without computing i_max + 1, which
       would overflow when callers pass the largest int4 value. */
    execute 'fetch next from ' || quote_ident(v_cname) into ev;
    get diagnostics v_probe_count = row_count;
    if v_probe_count = 1 then
        raise exception 'pgque.receive_partitioned: batch exceeds max of %', i_max
            using
                errcode = '54000',
                hint = 'Retry with a larger resource-safe max to receive the complete slot batch. Do not acknowledge after this error.';
    end if;

    /* get_batch_cursor leaves the cursor open; close it so a repeated call
       in the same transaction does not collide on the cursor name. */
    execute 'close ' || quote_ident(v_cname);

    -- Empty filtered batch: finish immediately to advance the slot cursor.
    if cnt = 0 then
        perform pgque.finish_batch(v_batch_id);
    end if;

    return;
end;
$$ language plpgsql security definer set search_path = pgque, pg_catalog, pg_temp;
revoke execute on function pgque.receive_partitioned(text, text, int, int, text, int) from public;

/*
 * pgque.ack_partitioned() -- finish the slot's active batch (same ack path
 * as pgque.ack(): finish_batch advances the slot cursor). Fences both the
 * lease owner and the exact batch_id so a re-claimed ABA worker cannot
 * blindly acknowledge a newer batch. Returns 1 if batch_id was finished, 0
 * if the slot had no active batch.
 */
create or replace function pgque.ack_partitioned(
    queue_name text, consumer text, slot int, n int, worker text,
    batch_id bigint)
returns int as $$
#variable_conflict use_column
declare
    i_queue alias for $1;
    i_consumer alias for $2;
    i_slot alias for $3;
    i_n alias for $4;
    i_worker alias for $5;
    i_batch_id alias for $6;
    v_n int4;
    v_active_batch bigint;
begin
    if i_batch_id is null then
        raise exception 'batch_id must not be null' using errcode = '22023';
    end if;

    -- Reject wrong-N, fence the lease, renew it.
    v_n := pgque._slot_guard(i_queue, i_consumer, i_slot, i_n, i_worker);

    v_active_batch := pgque._slot_batch(i_queue, i_consumer, i_slot, v_n);
    if v_active_batch is null then
        return 0;
    end if;
    if v_active_batch <> i_batch_id then
        raise exception 'batch % does not match active batch % on slot % of consumer % on queue %; fenced',
            i_batch_id, v_active_batch, i_slot, i_consumer, i_queue
            using errcode = '55000';
    end if;
    return pgque.finish_batch(v_active_batch);
end;
$$ language plpgsql security definer set search_path = pgque, pg_catalog, pg_temp;
revoke execute on function pgque.ack_partitioned(text, text, int, int, text, bigint) from public;

/*
 * pgque.nack_partitioned() -- lease-fenced per-message retry/DLQ for a slot.
 * The plain pgque.nack() refuses slot consumers (no worker id to lease-check);
 * this is the partitioned equivalent. Fences a worker that does not hold the
 * lease, then routes the message through the shared retry/DLQ core
 * (pgque._nack_batch_event) against the slot's open batch. Raises if the slot
 * has no open batch. Retried keyed events keep ev_extra1, so redelivery stays
 * on the same slot (SPEC section 9).
 */
create or replace function pgque.nack_partitioned(
    queue_name text, consumer text, slot int, n int, worker text,
    msg pgque.message,
    retry_after interval default '60 seconds',
    reason text default null)
returns integer as $$
#variable_conflict use_column
declare
    i_queue alias for $1;
    i_consumer alias for $2;
    i_slot alias for $3;
    i_n alias for $4;
    i_worker alias for $5;
    i_msg alias for $6;
    i_retry_after alias for $7;
    i_reason alias for $8;
    v_n int4;
    v_batch_id bigint;
begin
    -- Reject wrong-N, fence the lease, renew it.
    v_n := pgque._slot_guard(i_queue, i_consumer, i_slot, i_n, i_worker);

    v_batch_id := pgque._slot_batch(i_queue, i_consumer, i_slot, v_n);
    if v_batch_id is null then
        raise exception 'slot % of consumer % on queue % has no open batch to nack',
            i_slot, i_consumer, i_queue;
    end if;

    perform pgque._assert_unpaged(v_batch_id);
    return pgque._nack_batch_event(v_batch_id, i_msg, i_retry_after, i_reason);
end;
$$ language plpgsql security definer set search_path = pgque, pg_catalog, pg_temp;
revoke execute on function pgque.nack_partitioned(text, text, int, int, text, pgque.message, interval, text) from public;

-- ---------------------------------------------------------------------------
-- Observability -- SPEC D10: writeless owner + lag view
-- ---------------------------------------------------------------------------

/*
 * One row per expected slot 0..n-1 of every partitioned consumer, including
 * missing subscriptions and slots not yet leased. An unpolled subscribed slot
 * is exactly what the R7 rotation-pinning alert must catch.
 *
 *   subscribed     -- true when the engine subscription exists; false means
 *                     setup is incomplete and cursor lag is unknown.
 *   lease_owner    -- worker holding a LIVE lease on the slot; null when
 *                     unleased OR the lease has expired (lease_until in the
 *                     past). A stale owner is never shown as current.
 *   lease_until    -- lease expiry; epoch -- current fencing token.
 *   last_tick      -- the slot subscription's cursor (sub_last_tick).
 *   pending_events -- approximate lag: events in the queue between the
 *                     slot's cursor tick and the latest tick, BEFORE hash
 *                     filtering (tick_event_seq delta). It over-counts a
 *                     single slot's own share by ~n x. Zero means no measured
 *                     sequence lag, not no undelivered work. Unticked events
 *                     and late producer commits can need later snapshot windows
 *                     without a new event-sequence advance. Growth can mean a
 *                     stalled slot or a live consumer slower than production.
 *
 * Canonical alert: pending_events > X or not subscribed. A threshold-only
 * alert (where pending_events > X) skips the NULL-lag rows of unsubscribed
 * slots, so it never sees incomplete setup.
 *
 * Classification is catalog-driven, like the consume API: a slot counts as
 * subscribed only when its partition_slot row AND its engine subscription
 * both exist. A legacy ordinary consumer that merely shares the name shape
 * ("C#k/N") is never attributed to the slot.
 */
create or replace view pgque.partition_slot_status as
select
    q.queue_name,
    pc.co_name as consumer,
    gs.slot,
    pc.n,
    case when ps.lease_owner is not null and ps.lease_until > clock_timestamp()
         then ps.lease_owner
         else null
    end as lease_owner,
    ps.lease_until,
    coalesce(ps.epoch, 0) as epoch,
    s.sub_last_tick as last_tick,
    case
        when s.sub_id is null then null
        else greatest(coalesce(latest.tick_event_seq - cur.tick_event_seq, 0), 0)
    end as pending_events,
    s.sub_id is not null as subscribed
from pgque.partition_consumer as pc
join pgque.queue as q on q.queue_id = pc.queue_id
cross join lateral generate_series(0, pc.n - 1) as gs(slot)
left join pgque.partition_slot as ps
    on ps.queue_id = pc.queue_id
    and ps.co_name = pc.co_name
    and ps.slot = gs.slot
left join pgque.consumer as c
    on ps.slot is not null
    -- View callers have no EXECUTE grant on the private naming helper.
    and c.co_name = pc.co_name || '#' || gs.slot::text || '/' || pc.n::text
left join pgque.subscription as s
    on s.sub_queue = pc.queue_id
    and s.sub_consumer = c.co_id
left join pgque.tick as cur
    on cur.tick_queue = pc.queue_id
    and cur.tick_id = s.sub_last_tick
left join lateral (
    select t.tick_event_seq
    from pgque.tick as t
    where t.tick_queue = pc.queue_id
    order by t.tick_id desc
    limit 1
) as latest on true;

-- ---------------------------------------------------------------------------
-- Grants (SPEC section 8)
-- ---------------------------------------------------------------------------
/*
 * Producer surfaces -> pgque_writer; slot/lease/observability surfaces ->
 * pgque_reader (consumer-side). Internal tables stay off app roles (written
 * only inside SECURITY DEFINER functions); pgque_admin keeps read-only
 * visibility for ops. get_batch_cursor stays admin-only -- the wrapper works
 * through co-ownership, not a grant.
 */

revoke all on pgque.partition_consumer from public, pgque_reader, pgque_writer, pgque_admin;
grant select on pgque.partition_consumer to pgque_admin;

revoke all on pgque.partition_slot from public, pgque_reader, pgque_writer, pgque_admin;
grant select on pgque.partition_slot to pgque_admin;

grant execute on function pgque.send(text, text, jsonb, text)  to pgque_writer;
grant execute on function pgque.send(text, text, text, text)   to pgque_writer;

grant execute on function pgque.subscribe_partitioned(text, text, int) to pgque_reader;
grant execute on function pgque.subscribe_slot(text, text, int, int)   to pgque_reader;
grant execute on function pgque.unsubscribe_slot(text, text, int)      to pgque_reader;
grant execute on function pgque.unsubscribe_partitioned(text, text)    to pgque_reader;
grant execute on function pgque.claim_slot(text, text, int, text, interval)    to pgque_reader;
grant execute on function pgque.release_slot(text, text, int, text)            to pgque_reader;
grant execute on function pgque.receive_partitioned(text, text, int, int, text, int) to pgque_reader;
grant execute on function pgque.ack_partitioned(text, text, int, int, text, bigint) to pgque_reader;
grant execute on function pgque.nack_partitioned(text, text, int, int, text, pgque.message, interval, text) to pgque_reader;

grant select on pgque.partition_slot_status to pgque_reader;
grant select on pgque.partition_slot_status to pgque_admin;

-- Internal helpers: SECURITY DEFINER callees only.
revoke execute on function pgque._partition_n_cap_guard() from public, pgque_reader, pgque_writer, pgque_admin;
revoke execute on function pgque._lease_deadline(timestamptz, interval) from public, pgque_reader, pgque_writer, pgque_admin;
revoke execute on function pgque._slot_name(text, int, int) from public, pgque_reader, pgque_writer, pgque_admin;
revoke execute on function pgque._slot_guard(text, text, int, int, text) from public, pgque_reader, pgque_writer, pgque_admin;
revoke execute on function pgque._slot_batch(text, text, int, int) from public, pgque_reader, pgque_writer, pgque_admin;

/* Re-apply deny-by-default: functions created in this file would otherwise
   keep PostgreSQL's default PUBLIC EXECUTE (see sql/pgque-api/send.sql). */
revoke execute on all functions in schema pgque from public;

-- pgque-api/send_idem.sql
-- pgque-api/send_idem.sql -- Producer idempotency (TTL dedup window)
-- Copyright 2026 Nikolay Samokhvalov. Apache-2.0 license.
-- Includes code derived from PgQ (ISC license, Marko Kreen / Skype Technologies OU).

/*
 * Producer-side dedup (blueprints/idempotency/SPEC.md, Phase 1B): a send
 * whose idem_key was already used for the same queue within the TTL window
 * appends nothing and returns the original event id with deduped = true.
 * Composes with partition keys via send_idem(..., partition_key); neither
 * feature requires the other.
 *
 * Key scope: dedup is an EXACT match on (queue, idem_key). The key must
 * encode the intended EFFECT, not just the entity -- keying on the entity
 * alone silently suppresses a later, different send that reuses the key
 * inside the window. The TTL collapses a burst of the SAME effect; it is
 * not a rate limiter for distinct effects.
 */

/*
 * Internal claim table: one row per live (queue, idem_key) window. App roles
 * never touch it -- access goes through the SECURITY DEFINER functions below.
 * Live size ~= produce_rate * ttl.
 */
create table if not exists pgque.idem (
    queue_id   int4        not null references pgque.queue (queue_id)
                           on delete cascade,
    idem_key   text        not null,
    event_id   int8,
    expires_at timestamptz not null,
    primary key (queue_id, idem_key)
) with (fillfactor = 80);

alter table pgque.idem set (fillfactor = 80);

-- GC scans by expiry; global index serves maint_idem(), composite serves maint_idem(queue_name).
create index if not exists idem_expires_at_idx on pgque.idem (expires_at);
create index if not exists idem_queue_expires_at_idx on pgque.idem (queue_id, expires_at);

/* pgque_reader holds a blanket select on pre-existing tables (roles.sql), so
   revoke explicitly regardless of install order. Revokes are idempotent. */
revoke all on table pgque.idem from public;
revoke all on table pgque.idem from pgque_reader, pgque_writer, pgque_admin;

/* PostgreSQL cannot rename function inputs in place. Recreate only exact
 * alpha contracts; modern reinstalls keep OIDs, grants and dependencies. */
do $$
declare
    v_actual_names text[];
    v_dependents text;
    v_function record;
    v_oid oid;
begin
    for v_function in
        select *
        from (values
            ('pgque.send_idem(text,text,text,text,interval,text)',
                array['i_queue', 'i_type', 'i_payload', 'i_idem_key', 'i_ttl', 'i_partition_key']),
            ('pgque.send_idem(text,text,jsonb,text,interval,text)',
                array['i_queue', 'i_type', 'i_payload', 'i_idem_key', 'i_ttl', 'i_partition_key']),
            ('pgque.maint_idem(text)',
                array['i_queue_name'])
        ) as alpha(signature, old_names)
    loop
        v_oid := to_regprocedure(v_function.signature)::oid;
        if v_oid is not null then
            select p.proargnames[1:p.pronargs] into v_actual_names
            from pg_proc as p
            where p.oid = v_oid;
            if v_actual_names = v_function.old_names then
                select string_agg(
                    distinct pg_catalog.pg_describe_object(
                        d.classid, d.objid, d.objsubid), ', ')
                into v_dependents
                from pg_catalog.pg_depend as d
                where d.refclassid = 'pg_catalog.pg_proc'::regclass
                  and d.refobjid = v_oid
                  and d.deptype in ('n', 'a');
                if v_dependents is not null then
                    raise exception 'cannot stabilize named arguments for % because dependent objects exist: %. Drop these dependents, run the transactional upgrade, then recreate them',
                        v_function.signature, v_dependents;
                end if;
                execute 'drop function ' || v_function.signature;
            end if;
        end if;
    end loop;
end $$;

/*
 * pgque.send_idem(queue, type, payload text, idem_key, ttl, partition_key)
 * Fast path, opaque textual payload (same conventions as pgque.send(text)).
 * Returns one row: deduped = false with a new event id on first use in the
 * window, deduped = true with the original id on a duplicate.
 *
 * Concurrent producers racing one key resolve to a single insert: the
 * (queue_id, idem_key) primary key plus one atomic upsert serialize them --
 * no advisory lock, no subtransaction. Claim and append share one
 * transaction, so a failed append rolls the claim back and the key stays
 * usable (a crash can never leave a claimed key with no event).
 */
create or replace function pgque.send_idem(
    queue_name text, type_name text, payload text, idem_key text,
    ttl interval default '1 hour', partition_key text default null)
returns table (event_id int8, deduped boolean) as $$
#variable_conflict use_column
declare
    i_queue alias for $1;
    i_type alias for $2;
    i_payload alias for $3;
    i_idem_key alias for $4;
    i_ttl alias for $5;
    i_partition_key alias for $6;
    v_queue_id int4;
    v_extra_maint text[];
    v_event_seq text;
    v_data_pfx text;
    v_cur_table int4;
    v_disable_insert boolean;
    v_claimed boolean;
    v_inserted boolean;
    v_event_id int8;
    v_claim_ts timestamptz;
    v_post_claim_ts timestamptz;
    v_expires_at timestamptz;
    v_existing_expires_at timestamptz;
begin
    if i_idem_key is null then
        raise exception 'idem_key must not be null' using errcode = '22023';
    end if;
    if i_idem_key = '' then
        raise exception 'idem_key must not be empty' using errcode = '22023';
    end if;
    if i_ttl is null or not isfinite(i_ttl) or i_ttl <= interval '0' then
        raise exception 'ttl must be a positive finite interval' using errcode = '22023';
    end if;
    v_claim_ts := clock_timestamp();
    v_expires_at := pgque._lease_deadline(v_claim_ts, i_ttl);

    select q.queue_id, q.queue_extra_maint, q.queue_event_seq
    into v_queue_id, v_extra_maint, v_event_seq
    from pgque.queue q
    where q.queue_name = i_queue;
    if not found then
        raise exception 'queue not found: %', i_queue;
    end if;

    /*
     * Register pgque.maint_idem in this queue's queue_extra_maint so the
     * stock maint() runner reaps expired claims. The one-time update
     * re-checks under the row lock, so concurrent first-sends stay safe.
     */
    if not (coalesce(v_extra_maint, '{}'::text[]) @> array['pgque.maint_idem']) then
        update pgque.queue q
        set queue_extra_maint =
            coalesce(q.queue_extra_maint, '{}'::text[])
            || array['pgque.maint_idem']
        where q.queue_id = v_queue_id
          and not (coalesce(q.queue_extra_maint, '{}'::text[])
                   @> array['pgque.maint_idem']);
    end if;

    /*
     * Read-first fast path for live duplicates: FOR KEY SHARE is compatible
     * with concurrent duplicate readers (zero AB-BA live-duplicate deadlocks)
     * AND with FOR NO KEY UPDATE on expired-key takeovers (zero shared-to-
     * exclusive upgrade deadlocks if open transactions retry after expiry),
     * while still waiting on an uncommitted DELETE (FOR UPDATE). Recheck
     * expires_at after acquiring the lock so a waited-on row that expired
     * during the wait falls through to takeover.
     */
    select k.event_id, k.expires_at
    into v_event_id, v_existing_expires_at
    from pgque.idem k
    where k.queue_id = v_queue_id
      and k.idem_key = i_idem_key
      and k.expires_at > clock_timestamp()
    for key share;
    if found and v_existing_expires_at > clock_timestamp() then
        event_id := v_event_id;
        deduped := true;
        return next;
        return;
    end if;

    /*
     * Atomic single-write claim: pre-allocate event_id so uncontended fresh
     * sends write the final claim row in one INSERT (zero dead-on-birth UPDATE).
     * The conditional DO UPDATE only modifies non-key columns (FOR NO KEY UPDATE),
     * letting only an EXPIRED key be reclaimed.
     */
    v_claim_ts := clock_timestamp();
    v_expires_at := pgque._lease_deadline(v_claim_ts, i_ttl);
    v_event_id := nextval(v_event_seq);

    insert into pgque.idem as k (queue_id, idem_key, event_id, expires_at)
    values (v_queue_id, i_idem_key, v_event_id, v_expires_at)
    on conflict (queue_id, idem_key) do update
        set event_id = excluded.event_id,
            /* Evaluated after any conflicting row-lock wait, so a takeover
               always receives a fresh TTL window. */
            expires_at = pgque._lease_deadline(clock_timestamp(), i_ttl)
        where k.expires_at <= clock_timestamp()
    returning true, (xmax = 0) into v_claimed, v_inserted;
    v_post_claim_ts := clock_timestamp();

    if v_claimed then
        /* Re-read current table + disable flag after any lock wait, and append
           directly with the pre-allocated v_event_id (avoiding insert_event_raw's
           unconditional second nextval() that would skew ticker/stats counts). */
        select q.queue_data_pfx, q.queue_cur_table, q.queue_disable_insert
        into v_data_pfx, v_cur_table, v_disable_insert
        from pgque.queue q
        where q.queue_id = v_queue_id;
        if not found then
            raise exception 'queue not found: %', i_queue;
        end if;
        if v_disable_insert then
            if current_setting('session_replication_role') <> 'replica' then
                raise exception 'Insert into queue disallowed';
            end if;
        end if;

        execute 'insert into '
            || pgque.quote_fqname(v_data_pfx || '_' || v_cur_table::text)
            || ' (ev_id, ev_time, ev_owner, ev_retry, ev_type, ev_data, '
            || 'ev_extra1, ev_extra2, ev_extra3, ev_extra4) '
            || 'values ($1, $2, null, null, $3, $4, $5, $6, null, null)'
            using v_event_id, now(), i_type, i_payload, i_partition_key, i_idem_key;

        /* Refresh expires_at only if a fresh INSERT waited on a conflicting
           uncommitted row that disappeared (ON CONFLICT DO UPDATE already
           computes expires_at after any lock wait). Threshold scales with
           i_ttl so sub-10ms TTLs never lose their window after a short wait. */
        if v_inserted and (
            v_post_claim_ts - v_claim_ts > least(interval '10 milliseconds', i_ttl / 2)
        ) then
            update pgque.idem k
            set expires_at = pgque._lease_deadline(clock_timestamp(), i_ttl)
            where k.queue_id = v_queue_id
              and k.idem_key = i_idem_key;
        end if;

        event_id := v_event_id;
        deduped := false;
    else
        /* Dedup: report the original event id. It is null only in the corner
           where the claim expired and was GC'd between these two statements
           (sub-second TTLs); deduped still stays true. */
        select k.event_id into v_event_id
        from pgque.idem k
        where k.queue_id = v_queue_id
          and k.idem_key = i_idem_key;

        event_id := v_event_id;
        deduped := true;
    end if;
    return next;
end;
$$ language plpgsql security definer set search_path = pgque, pg_catalog, pg_temp;
revoke execute on function
    pgque.send_idem(text, text, text, text, interval, text) from public;

/*
 * pgque.send_idem(queue, type, payload jsonb, idem_key, ttl, partition_key)
 * JSON payload variant; opt in with an explicit ::jsonb cast (untyped
 * literals resolve to the text overload -- see send.sql).
 */
create or replace function pgque.send_idem(
    queue_name text, type_name text, payload jsonb, idem_key text,
    ttl interval default '1 hour', partition_key text default null)
returns table (event_id int8, deduped boolean) as $$
#variable_conflict use_column
declare
    i_queue alias for $1;
    i_type alias for $2;
    i_payload alias for $3;
    i_idem_key alias for $4;
    i_ttl alias for $5;
    i_partition_key alias for $6;
begin
    return query
    select s.event_id, s.deduped
    from pgque.send_idem(
        i_queue, i_type, i_payload::text, i_idem_key, i_ttl,
        i_partition_key) s;
end;
$$ language plpgsql security definer set search_path = pgque, pg_catalog, pg_temp;
revoke execute on function
    pgque.send_idem(text, text, jsonb, text, interval, text) from public;

/*
 * pgque.maint_idem(queue_name) -- reap expired claims for one queue, shaped
 * for the pgque.maint_operations() extra-maint hook. Deletes a bounded batch;
 * returns 1 to request another immediate pass when the batch came back full,
 * else 0. send_idem() registers it in queue_extra_maint automatically; it
 * shares the install owner with maint(), so maint()'s ownership check passes.
 */
create or replace function pgque.maint_idem(queue_name text)
returns integer as $$
#variable_conflict use_column
declare
    i_queue_name alias for $1;
    v_queue_id int4;
    v_deleted integer;
begin
    select queue_id into v_queue_id
    from pgque.queue
    where queue_name = i_queue_name;
    if not found then
        return 0;
    end if;

    with doomed as (
        select d.ctid
        from pgque.idem d
        where d.queue_id = v_queue_id
          and d.expires_at < clock_timestamp()
        limit 10000
        for update skip locked
    )
    delete from pgque.idem k
    using doomed
    where k.ctid = doomed.ctid
      and k.expires_at < clock_timestamp();
    get diagnostics v_deleted = row_count;

    return case when v_deleted >= 10000 then 1 else 0 end;
end;
$$ language plpgsql security definer set search_path = pgque, pg_catalog, pg_temp;
revoke execute on function pgque.maint_idem(text) from public;

/*
 * pgque.maint_idem() -- reap expired claims across all queues, for operators
 * scheduling GC directly (pg_cron or external). Same bounded-batch contract:
 * returns 1 when a full batch was deleted (call again), 0 when drained.
 */
create or replace function pgque.maint_idem()
returns integer as $$
declare
    v_deleted integer;
begin
    with doomed as (
        select d.ctid
        from pgque.idem d
        where d.expires_at < clock_timestamp()
        limit 10000
        for update skip locked
    )
    delete from pgque.idem k
    using doomed
    where k.ctid = doomed.ctid
      and k.expires_at < clock_timestamp();
    get diagnostics v_deleted = row_count;

    return case when v_deleted >= 10000 then 1 else 0 end;
end;
$$ language plpgsql security definer set search_path = pgque, pg_catalog, pg_temp;
revoke execute on function pgque.maint_idem() from public;

-- Grants: send_idem -> pgque_writer (producer); maint_idem -> pgque_admin.
grant execute on function
    pgque.send_idem(text, text, text, text, interval, text)  to pgque_writer;
grant execute on function
    pgque.send_idem(text, text, jsonb, text, interval, text) to pgque_writer;
grant execute on function pgque.maint_idem()     to pgque_admin;
grant execute on function pgque.maint_idem(text) to pgque_admin;

-- pgque-api/paged_legacy.sql
-- pgque-api/paged_legacy.sql -- Guard legacy mutations during paged delivery
-- Copyright 2026 Nikolay Samokhvalov. Apache-2.0 license.
-- Includes code derived from PgQ (ISC license, Marko Kreen / Skype Technologies OU).

/* Internal retry primitive for callers that already validated page ownership. */
create or replace function pgque._event_retry_core(
    i_batch_id bigint,
    i_event_id bigint,
    i_retry_time timestamptz)
returns integer as $$
declare
    v_sql text;
    v_found integer;
    v_inserted integer;
begin
    v_sql := pgque.batch_event_sql(i_batch_id);
    v_sql :=
        'with src as ('
        || 'select $1 as ev_retry_after, s.sub_queue, e.ev_id, e.ev_time, '
        || 's.sub_id, coalesce(e.ev_retry, 0) + 1 as ev_retry, '
        || 'e.ev_type, e.ev_data, e.ev_extra1, e.ev_extra2, '
        || 'e.ev_extra3, e.ev_extra4 '
        || 'from (' || v_sql || ') as e '
        || 'cross join pgque.subscription as s '
        || 'where s.sub_batch = $2 and e.ev_id = $3), '
        || 'ins as ('
        || 'insert into pgque.retry_queue (ev_retry_after, ev_queue, '
        || 'ev_id, ev_time, ev_txid, ev_owner, ev_retry, ev_type, ev_data, '
        || 'ev_extra1, ev_extra2, ev_extra3, ev_extra4) '
        || 'select ev_retry_after, sub_queue, ev_id, ev_time, null, sub_id, '
        || 'ev_retry, ev_type, ev_data, ev_extra1, ev_extra2, '
        || 'ev_extra3, ev_extra4 from src '
        || 'on conflict (ev_owner, ev_id) do nothing '
        || 'returning 1) '
        || 'select (select count(*) from src), (select count(*) from ins)';

    execute v_sql into v_found, v_inserted using i_retry_time, i_batch_id, i_event_id;
    if v_found = 0 then
        raise exception 'event not found';
    end if;
    return case when v_inserted > 0 then 1 else 0 end;
end;
$$ language plpgsql security definer set search_path = pgque, pg_catalog, pg_temp;

create or replace function pgque.event_retry(
    x_batch_id bigint,
    x_event_id bigint,
    x_retry_time timestamptz)
returns integer as $$
begin
    perform pgque._assert_unpaged(x_batch_id);
    return pgque._event_retry_core(x_batch_id, x_event_id, x_retry_time);
end;
$$ language plpgsql security definer set search_path = pgque, pg_catalog, pg_temp;

create or replace function pgque.event_retry(
    x_batch_id bigint,
    x_event_id bigint,
    x_retry_seconds integer)
returns integer as $$
declare
    v_retry_time timestamptz;
begin
    perform pgque._assert_unpaged(x_batch_id);
    v_retry_time := current_timestamp
        + ((x_retry_seconds::text || ' seconds')::interval);
    return pgque._event_retry_core(x_batch_id, x_event_id, v_retry_time);
end;
$$ language plpgsql security definer set search_path = pgque, pg_catalog, pg_temp;

create or replace function pgque.batch_retry(
    i_batch_id bigint,
    i_retry_seconds integer)
returns integer as $$
declare
    v_retry timestamptz;
    v_count integer;
    v_subscription record;
begin
    perform pgque._assert_unpaged(i_batch_id);
    v_retry := current_timestamp
        + ((i_retry_seconds::text || ' seconds')::interval);

    select * into v_subscription
    from pgque.subscription
    where sub_batch = i_batch_id;
    if not found then
        raise exception 'batch_retry: batch % not found', i_batch_id;
    end if;

    insert into pgque.retry_queue (
        ev_retry_after, ev_queue, ev_id, ev_time, ev_txid, ev_owner,
        ev_retry, ev_type, ev_data, ev_extra1, ev_extra2, ev_extra3, ev_extra4)
    select distinct
        v_retry, v_subscription.sub_queue, b.ev_id, b.ev_time, null::xid8,
        v_subscription.sub_id, coalesce(b.ev_retry, 0) + 1,
        b.ev_type, b.ev_data, b.ev_extra1, b.ev_extra2,
        b.ev_extra3, b.ev_extra4
    from pgque.get_batch_events(i_batch_id) as b
    left join pgque.retry_queue as rq
        on rq.ev_id = b.ev_id
        and rq.ev_owner = v_subscription.sub_id
        and rq.ev_queue = v_subscription.sub_queue
    where rq.ev_id is null;

    get diagnostics v_count = row_count;
    return v_count;
end;
$$ language plpgsql security definer set search_path = pgque, pg_catalog, pg_temp;

/*
 * Route one already-validated paged event without invoking a guarded public
 * retry wrapper. The lookup is restricted by event ID inside batch_event_sql.
 */
create or replace function pgque._nack_paged_event(
    i_batch_id bigint,
    i_msg pgque.message,
    i_retry_after interval,
    i_reason text)
returns integer as $$
declare
    v_event record;
    v_max_retries int4;
    v_sql text;
begin
    select coalesce(q.queue_max_retries, 5)
    into v_max_retries
    from pgque.subscription as s
    inner join pgque.queue as q on q.queue_id = s.sub_queue
    where s.sub_batch = i_batch_id;
    if not found then
        raise exception 'batch not found: %', i_batch_id;
    end if;

    v_sql := pgque.batch_event_sql(i_batch_id);
    execute
        'select e.ev_id, e.ev_time, e.ev_txid, e.ev_retry, '
        || 'e.ev_type, e.ev_data, e.ev_extra1, e.ev_extra2, '
        || 'e.ev_extra3, e.ev_extra4 '
        || 'from (' || v_sql || ') as e where e.ev_id = $1'
    into v_event
    using i_msg.msg_id;
    if not found then
        raise exception 'msg_id % not found in batch %', i_msg.msg_id, i_batch_id;
    end if;

    if coalesce(v_event.ev_retry, 0) >= v_max_retries then
        perform pgque.event_dead(
            i_batch_id,
            v_event.ev_id,
            coalesce(i_reason, 'max retries exceeded'),
            v_event.ev_time,
            v_event.ev_txid::text::xid8,
            v_event.ev_retry,
            v_event.ev_type,
            v_event.ev_data,
            v_event.ev_extra1,
            v_event.ev_extra2,
            v_event.ev_extra3,
            v_event.ev_extra4
        );
    else
        perform pgque._event_retry_core(
            i_batch_id,
            v_event.ev_id,
            clock_timestamp() + i_retry_after
        );
    end if;
    return 1;
end;
$$ language plpgsql security definer set search_path = pgque, pg_catalog, pg_temp;

/* Preserve register_consumer_at(), except a real cursor move cannot erase a page. */
create or replace function pgque.register_consumer_at(
    x_queue_name text,
    x_consumer_name text,
    x_tick_pos bigint)
returns integer as $$
declare
    last_tick bigint;
    x_queue_id integer;
    x_consumer_id integer;
    sub record;
    v_member record;
begin
    select queue_id into x_queue_id
    from pgque.queue
    where queue_name = x_queue_name;
    if not found then
        raise exception 'Event queue not created yet';
    end if;

    if x_tick_pos is not null
        and position('#' in x_consumer_name) > 0
        and pgque._is_partition_slot_consumer(x_queue_id, x_consumer_name)
    then
        raise exception 'consumer % on queue % is a partition slot consumer; cursor repositioning is not allowed on partition slots',
            x_consumer_name, x_queue_name;
    end if;

    /*
     * NO KEY UPDATE serializes registrations without conflicting with
     * subscription FK checks. The upsert/re-read path serializes
     * concurrent creation when there is no row to lock.
     */
    select co_id into x_consumer_id
    from pgque.consumer
    where co_name = x_consumer_name
    for no key update;
    if not found then
        insert into pgque.consumer (co_name)
        values (x_consumer_name)
        on conflict (co_name) do nothing;
        select co_id into x_consumer_id
        from pgque.consumer
        where co_name = x_consumer_name
        for no key update;
        if not found then
            raise exception
                'pgque.register_consumer_at: failed to create consumer %',
                x_consumer_name;
        end if;
    end if;

    if x_tick_pos is not null then
        perform 1
        from pgque.tick
        where tick_queue = x_queue_id and tick_id = x_tick_pos;
        if not found then
            raise exception 'cannot reposition, tick not found: %', x_tick_pos;
        end if;
    end if;

    /* A repeated registration does not mutate the subscription. Avoid a row
       lock that would otherwise block delivery while the caller stays open. */
    if x_tick_pos is null then
        perform 1
        from pgque.subscription
        where sub_consumer = x_consumer_id and sub_queue = x_queue_id;
        if found then
            return 0;
        end if;
    else
        select sub_last_tick, sub_batch, sub_id, sub_role into sub
        from pgque.subscription
        where sub_consumer = x_consumer_id and sub_queue = x_queue_id
        for update;
        if found then
            perform pgque._assert_unpaged(sub.sub_batch);
            if sub.sub_role = 'coop_main' then
                for v_member in
                    select m.sub_batch
                    from pgque.subscription as m
                    where
                        m.sub_id = sub.sub_id
                        and m.sub_role = 'coop_member'
                    order by m.sub_consumer
                    for update
                loop
                    perform pgque._assert_unpaged(v_member.sub_batch);
                end loop;
            end if;
            update pgque.subscription
            set
                sub_last_tick = x_tick_pos,
                sub_batch = null,
                sub_next_tick = null,
                sub_active = now()
            where
                sub_consumer = x_consumer_id
                and sub_queue = x_queue_id;
            return 0;
        end if;
    end if;

    if x_tick_pos is null then
        select tick_id into last_tick
        from pgque.tick
        where tick_queue = x_queue_id
        order by tick_queue desc, tick_id desc
        limit 1;
        if not found then
            raise exception 'No ticks for this queue.  Please run ticker on database.';
        end if;
    else
        last_tick := x_tick_pos;
    end if;

    insert into pgque.subscription (sub_queue, sub_consumer, sub_last_tick)
    values (x_queue_id, x_consumer_id, last_tick);
    return 1;
end;
$$ language plpgsql security definer set search_path = pgque, pg_catalog, pg_temp;

revoke execute on function pgque._event_retry_core(bigint, bigint, timestamptz)
    from public, pgque_reader, pgque_writer, pgque_admin;
revoke execute on function pgque._nack_paged_event(bigint, pgque.message, interval, text)
    from public, pgque_reader, pgque_writer, pgque_admin;

/*
 * Administrative force destroys subscriptions, rather than acknowledging them.
 * NOWAIT prevents queue -> subscription waiting from deadlocking an ack that
 * already holds its subscription and is inserting a queue-referencing retry.
 */
create or replace function pgque.drop_queue(x_queue_name text, x_force boolean)
returns integer as $$
declare
    v_queue pgque.queue%rowtype;
    v_consumers int4[];
    v_table text;
    v_error_schema text;
    v_error_table text;
    v_error_constraint text;
begin
    select * into v_queue
    from pgque.queue
    where queue_name = x_queue_name
    for update;
    if not found then
        raise exception 'No such event queue';
    end if;
    if x_force then
        begin
            /* Lifecycle calls lock parents before slots. Take the eventual
               cascade-delete locks now, while NOWAIT can reject a busy queue. */
            perform 1 from pgque.partition_consumer
            where queue_id = v_queue.queue_id
            order by co_name
            for update nowait;
            perform 1 from pgque.partition_slot
            where queue_id = v_queue.queue_id
            order by co_name, slot
            for update nowait;
            perform 1 from pgque.subscription
            where sub_queue = v_queue.queue_id
            order by sub_consumer
            for update nowait;
            perform 1 from pgque.idem
            where queue_id = v_queue.queue_id
            order by idem_key
            for update nowait;
            perform 1 from pgque.dead_letter
            where dl_queue_id = v_queue.queue_id
            order by dl_id
            for update nowait;
        exception when lock_not_available then
            raise exception 'queue is in use; retry administrative force drop'
                using errcode = '40001';
        end;
        select array_agg(sub_consumer) into v_consumers
        from pgque.subscription
        where sub_queue = v_queue.queue_id;
        delete from pgque.retry_queue where ev_queue = v_queue.queue_id;
        delete from pgque.subscription where sub_queue = v_queue.queue_id;
        /* Concurrent registration owns its consumer row; leave that identity
           in place rather than waiting while holding the queue lock. */
        select array_agg(orphaned.co_id) into v_consumers
        from (
            select c.co_id
            from pgque.consumer as c
            where c.co_id = any(v_consumers)
                and not exists (
                    select 1 from pgque.subscription as s
                    where s.sub_consumer = c.co_id
                )
            for update of c skip locked
        ) as orphaned;
        /* A registration can commit after the candidate snapshot but before
           its row lock. Recheck in a new statement after owning that lock. */
        begin
            delete from pgque.consumer as c
            where c.co_id = any(v_consumers)
                and not exists (
                    select 1 from pgque.subscription as s
                    where s.sub_consumer = c.co_id
                );
        exception when foreign_key_violation then
            get stacked diagnostics v_error_schema = schema_name,
                v_error_table = table_name, v_error_constraint = constraint_name;
            /* Higher isolation retains the old transaction snapshot. Surface
               this exact concurrent reference as a whole-transaction retry. */
            if current_setting('transaction_isolation') in ('repeatable read', 'serializable')
                and v_error_schema = 'pgque' and v_error_table = 'subscription'
                and v_error_constraint = 'sub_consumer_fkey' then
                raise exception 'consumer registered concurrently; retry administrative force drop'
                    using errcode = '40001';
            end if;
            raise;
        end;
    elsif exists (
        select 1 from pgque.subscription where sub_queue = v_queue.queue_id
    ) then
        raise exception 'cannot drop queue, consumers still attached';
    end if;
    for i in 0 .. (v_queue.queue_ntables - 1) loop
        v_table := v_queue.queue_data_pfx || '_' || i::text;
        execute 'drop table ' || pgque.quote_fqname(v_table);
    end loop;
    execute 'drop table ' || pgque.quote_fqname(v_queue.queue_data_pfx);
    delete from pgque.tick where tick_queue = v_queue.queue_id;
    execute 'drop sequence ' || pgque.quote_fqname(v_queue.queue_tick_seq);
    execute 'drop sequence ' || pgque.quote_fqname(v_queue.queue_event_seq);
    delete from pgque.queue where queue_id = v_queue.queue_id;
    return 1;
end;
$$ language plpgsql security definer set search_path = pgque, pg_catalog, pg_temp;

revoke execute on function pgque._event_retry_core(bigint, bigint, timestamptz)
    from public, pgque_reader, pgque_writer, pgque_admin;
revoke execute on function pgque._nack_paged_event(bigint, pgque.message, interval, text)
    from public, pgque_reader, pgque_writer, pgque_admin;
revoke execute on function pgque.drop_queue(text, boolean)
    from public, pgque_reader, pgque_writer;
grant execute on function pgque.drop_queue(text, boolean) to pgque_admin;

-- pgque-api/paged_batches.sql
-- Durable bounded consumption; see blueprints/PAGED_BATCHES.md.
-- Copyright 2026 Nikolay Samokhvalov. Apache-2.0 license.

do $$
begin
    if to_regtype('pgque.batch_page') is null then
        create type pgque.batch_page as (
            status text,
            batch_id bigint,
            page_token uuid,
            page_number bigint,
            is_last boolean,
            messages pgque.message[],
            lease_until timestamptz,
            fence_epoch bigint
        );
    end if;
end $$;

-- The engine owns membership. Bound the buffer, not the underlying scan/sort.
create or replace function pgque._page_messages(
    i_state pgque.page_state, i_size int4)
returns setof pgque.message as $$
declare
    v_sql text;
    v_filter text := '';
    v_ev record;
    v_previous bigint;
begin
    if i_state.mode = 'partition' then
        v_filter := format(
            ' and (case when ev_extra1 is null then 0 else '
            || '(pg_catalog.hashtextextended(ev_extra1, 0) %% %s + %s) %% %s end) = %s',
            i_state.partition_n, i_state.partition_n,
            i_state.partition_n, i_state.partition_slot);
    end if;
    v_sql := 'select * from (' || pgque.batch_event_sql(i_state.active_batch_id)
        || ') as events where ($1 is null or ev_id > $1)'
        || ' and ($2 is null or ev_id <= $2)' || v_filter
        || ' order by ev_id limit $3';
    for v_ev in execute v_sql using i_state.acked_event_id,
        i_state.pending_last_event_id, i_size::bigint + 1
    loop
        if v_previous = v_ev.ev_id then
            raise exception 'ambiguous duplicate event ID % in paged batch', v_ev.ev_id
                using errcode = '21000';
        end if;
        v_previous := v_ev.ev_id;
        return next row(v_ev.ev_id, i_state.active_batch_id, v_ev.ev_type,
            v_ev.ev_data, v_ev.ev_retry, v_ev.ev_time, v_ev.ev_extra1,
            v_ev.ev_extra2, v_ev.ev_extra3, v_ev.ev_extra4)::pgque.message;
    end loop;
end;
$$ language plpgsql security definer set search_path = pgque, pg_catalog, pg_temp;

-- Allocators already hold the subscription lock (and slot lock if applicable).
create or replace function pgque._receive_page(
    i_batch bigint, i_mode text, i_worker text, i_size int4, i_lease interval,
    i_partition_consumer text default null, i_slot int4 default null,
    i_n int4 default null)
returns pgque.batch_page as $$
declare
    v_sub pgque.subscription%rowtype;
    v_state pgque.page_state%rowtype;
    v_slot pgque.partition_slot%rowtype;
    v_result pgque.batch_page;
    v_messages pgque.message[];
    v_size int4;
    v_count int4;
begin
    v_result.status := 'idle';
    v_result.messages := array[]::pgque.message[];
    if i_batch is null then
        return v_result;
    end if;
    select * into strict v_sub from pgque.subscription
    where sub_batch = i_batch for update;
    insert into pgque.page_state (queue_id, consumer_id)
    values (v_sub.sub_queue, v_sub.sub_consumer)
    on conflict do nothing;
    select * into strict v_state from pgque.page_state
    where queue_id = v_sub.sub_queue and consumer_id = v_sub.sub_consumer
    for update;
    if v_state.active_batch_id is null then
        v_state.active_batch_id := i_batch;
        v_state.prev_tick_id := v_sub.sub_last_tick;
        v_state.next_tick_id := v_sub.sub_next_tick;
        v_state.mode := i_mode;
        v_state.partition_co_name := i_partition_consumer;
        v_state.partition_slot := i_slot;
        v_state.partition_n := i_n;
    elsif v_state.active_batch_id <> i_batch or v_state.mode <> i_mode then
        raise exception 'incompatible active paged batch' using errcode = '55000';
    end if;
    if i_mode = 'partition' then
        -- Caller locked/validated the slot before locking this subscription.
        select * into strict v_slot from pgque.partition_slot
        where queue_id = v_sub.sub_queue and co_name = i_partition_consumer
            and slot = i_slot;
    elsif v_state.pending_token is not null
        and v_state.pending_worker <> i_worker
        and v_state.pending_lease_until > clock_timestamp() then
        v_result.status := 'busy';
        v_result.batch_id := i_batch;
        v_result.lease_until := v_state.pending_lease_until;
        return v_result;
    end if;

    v_size := coalesce(v_state.pending_page_size, i_size);
    select coalesce(array_agg(m order by m.msg_id), array[]::pgque.message[])
    into v_messages from pgque._page_messages(v_state, v_size) as m;
    v_count := cardinality(v_messages);
    if v_count = 0 then
        if v_state.pending_last_event_id is not null then
            raise exception 'pending page membership changed' using errcode = '21000';
        end if;
        perform pgque._clear_paged_active(v_sub.sub_queue, v_sub.sub_consumer);
        perform pgque.finish_batch(i_batch);
        v_result.status := 'advanced';
        return v_result;
    end if;
    if v_state.pending_last_event_id is null then
        v_state.pending_final := v_count <= v_size;
        v_messages := v_messages[1:v_size];
        v_state.pending_last_event_id := (v_messages[cardinality(v_messages)]).msg_id;
        v_state.pending_page_size := v_size;
        v_state.pending_lease_ttl := i_lease;
    elsif v_count > v_size
        or (v_messages[v_count]).msg_id <> v_state.pending_last_event_id then
        raise exception 'pending page membership changed' using errcode = '21000';
    end if;
    if v_state.pending_token is null
        or v_state.pending_worker is distinct from i_worker
        or (i_mode = 'partition' and v_state.partition_epoch is distinct from v_slot.epoch) then
        v_state.pending_token := gen_random_uuid();
        v_state.pending_worker := i_worker;
    end if;
    if i_mode = 'partition' then
        v_state.partition_epoch := v_slot.epoch;
        v_state.pending_lease_until := null;
        v_state.pending_lease_ttl := null;
        v_result.lease_until := v_slot.lease_until;
        v_result.fence_epoch := v_slot.epoch;
    else
        v_state.pending_lease_until := pgque._lease_deadline(
            clock_timestamp(), v_state.pending_lease_ttl);
        v_result.lease_until := v_state.pending_lease_until;
    end if;
    update pgque.page_state set
        active_batch_id = v_state.active_batch_id,
        prev_tick_id = v_state.prev_tick_id, next_tick_id = v_state.next_tick_id,
        mode = v_state.mode,
        pending_token = v_state.pending_token,
        pending_last_event_id = v_state.pending_last_event_id,
        pending_page_size = v_state.pending_page_size,
        pending_final = v_state.pending_final,
        pending_worker = v_state.pending_worker,
        pending_lease_ttl = v_state.pending_lease_ttl,
        pending_lease_until = v_state.pending_lease_until,
        partition_co_name = v_state.partition_co_name,
        partition_slot = v_state.partition_slot, partition_n = v_state.partition_n,
        partition_epoch = v_state.partition_epoch
    where queue_id = v_state.queue_id and consumer_id = v_state.consumer_id;
    update pgque.subscription set sub_active = clock_timestamp()
    where sub_queue = v_state.queue_id and sub_consumer = v_state.consumer_id;
    v_result.status := 'page';
    v_result.batch_id := i_batch;
    v_result.page_token := v_state.pending_token;
    v_result.page_number := v_state.acked_page_number + 1;
    v_result.is_last := v_state.pending_final;
    v_result.messages := v_messages;
    return v_result;
end;
$$ language plpgsql security definer set search_path = pgque, pg_catalog, pg_temp;

create or replace function pgque._validate_page_args(
    i_queue text, i_consumer text, i_worker text, i_size int4, i_lease interval)
returns void as $$
begin
    if i_queue is null or i_queue = '' or i_consumer is null or i_consumer = ''
        or i_worker is null or i_worker = '' or i_size is null or i_size < 1
        or i_lease is null or i_lease <= interval '0' then
        raise exception 'nonempty queue/consumer/worker, positive page size and lease required'
            using errcode = '22023';
    end if;
    -- Fail early for invalid input. Issuance checks again after its locks.
    perform pgque._lease_deadline(clock_timestamp(), i_lease);
end;
$$ language plpgsql security definer set search_path = pgque, pg_catalog, pg_temp;

create or replace function pgque.receive_page(
    i_queue text, i_consumer text, i_worker text,
    i_page_size int4 default 100, i_lease interval default '60 seconds')
returns pgque.batch_page as $$
declare
    v_batch bigint;
begin
    perform pgque._validate_page_args(i_queue, i_consumer, i_worker, i_page_size, i_lease);
    if position('#' in i_consumer) > 0 and pgque._is_partition_slot_consumer(
        (select q.queue_id from pgque.queue as q where q.queue_name = i_queue),
        i_consumer)
    then
        raise exception 'use receive_page_partitioned for slot consumers' using errcode = '22023';
    end if;
    select batch_id into v_batch
    from pgque._next_batch_custom(i_queue, i_consumer, null, null, null, true);
    return pgque._receive_page(v_batch, 'normal', i_worker, i_page_size, i_lease);
end;
$$ language plpgsql security definer set search_path = pgque, pg_catalog, pg_temp;

create or replace function pgque.receive_page_coop(
    i_queue text, i_consumer text, i_subconsumer text, i_worker text,
    i_page_size int4 default 100, i_dead_interval interval default null,
    i_lease interval default '60 seconds')
returns pgque.batch_page as $$
declare
    v_batch bigint;
begin
    perform pgque._validate_page_args(i_queue, i_consumer, i_worker, i_page_size, i_lease);
    if i_dead_interval <= interval '0' then
        raise exception 'dead interval must be positive' using errcode = '22023';
    end if;
    select batch_id into v_batch from pgque._next_batch_coop(
        i_queue, i_consumer, i_subconsumer, null, null, null, i_dead_interval, true);
    return pgque._receive_page(v_batch, 'coop', i_worker, i_page_size, i_lease);
end;
$$ language plpgsql security definer set search_path = pgque, pg_catalog, pg_temp;

create or replace function pgque.receive_page_partitioned(
    i_queue text, i_consumer text, i_slot int4, i_n int4, i_worker text,
    i_page_size int4 default 100)
returns pgque.batch_page as $$
declare
    v_batch bigint;
begin
    perform pgque._validate_page_args(i_queue, i_consumer, i_worker, i_page_size, interval '1 second');
    perform pgque._slot_guard(i_queue, i_consumer, i_slot, i_n, i_worker);
    select batch_id into v_batch
    from pgque._next_batch_custom(i_queue, pgque._slot_name(i_consumer, i_slot, i_n),
        null, null, null, true);
    return pgque._receive_page(v_batch, 'partition', i_worker, i_page_size,
        null, i_consumer, i_slot, i_n);
end;
$$ language plpgsql security definer set search_path = pgque, pg_catalog, pg_temp;

-- Route without locks, then slot -> subscription -> page. Re-read after locks.
-- Receipt-only inactive rows have no slot context and need no slot lock.
create or replace function pgque._lock_page(i_token uuid)
returns pgque.page_state as $$
declare
    v_route pgque.page_state%rowtype;
    v_state pgque.page_state%rowtype;
begin
    select * into v_route from pgque.page_state
    where pending_token = i_token or last_ack_token = i_token;
    if not found then
        raise exception 'stale page token' using errcode = 'PQP01';
    end if;
    if v_route.mode = 'partition' then
        perform 1 from pgque.partition_slot
        where queue_id = v_route.queue_id and co_name = v_route.partition_co_name
            and slot = v_route.partition_slot for update;
    end if;
    perform 1 from pgque.subscription
    where sub_queue = v_route.queue_id and sub_consumer = v_route.consumer_id
    for update;
    select * into v_state from pgque.page_state
    where queue_id = v_route.queue_id and consumer_id = v_route.consumer_id
    for update;
    if not found or (v_state.pending_token is distinct from i_token
        and v_state.last_ack_token is distinct from i_token) then
        raise exception 'stale page token' using errcode = 'PQP01';
    end if;
    -- If routing changed while acquiring locks for a pending page, do not
    -- acquire a slot late. Read-only last_ack_token replays never touch slots.
    if (v_state.pending_token = i_token) and (v_state.mode = 'partition') and (
        v_route.mode is distinct from v_state.mode
        or v_route.partition_co_name is distinct from v_state.partition_co_name
        or v_route.partition_slot is distinct from v_state.partition_slot) then
        raise exception 'page routing changed; retry transaction' using errcode = '40001';
    end if;
    return v_state;
end;
$$ language plpgsql security definer set search_path = pgque, pg_catalog, pg_temp;

create or replace function pgque._validate_pending_page(
    i_state pgque.page_state, i_token uuid, i_worker text)
returns void as $$
begin
    if i_worker is null or i_state.pending_token is distinct from i_token
        or i_state.pending_worker is distinct from i_worker
        or not exists (select 1 from pgque.subscription
            where sub_queue = i_state.queue_id and sub_consumer = i_state.consumer_id
                and sub_batch = i_state.active_batch_id) then
        raise exception 'stale page token or wrong worker' using errcode = 'PQP01';
    end if;
    if i_state.mode = 'partition' and not exists (
        select 1 from pgque.partition_slot
        where queue_id = i_state.queue_id and co_name = i_state.partition_co_name
            and slot = i_state.partition_slot and lease_owner = i_worker
            and epoch = i_state.partition_epoch
    ) then
        raise exception 'page partition epoch fenced' using errcode = 'PQP01';
    end if;
end;
$$ language plpgsql security definer set search_path = pgque, pg_catalog, pg_temp;

create or replace function pgque.renew_page(i_page_token uuid, i_worker text)
returns timestamptz as $$
declare
    v_state pgque.page_state%rowtype;
    v_until timestamptz;
begin
    v_state := pgque._lock_page(i_page_token);
    perform pgque._validate_pending_page(v_state, i_page_token, i_worker);
    if v_state.mode = 'partition' then
        update pgque.partition_slot set lease_until = pgque._lease_deadline(clock_timestamp(), lease_ttl)
        where queue_id = v_state.queue_id and co_name = v_state.partition_co_name
            and slot = v_state.partition_slot
        returning lease_until into v_until;
    else
        v_until := pgque._lease_deadline(clock_timestamp(), v_state.pending_lease_ttl);
        update pgque.page_state set pending_lease_until = v_until
        where queue_id = v_state.queue_id and consumer_id = v_state.consumer_id;
    end if;
    update pgque.subscription set sub_active = clock_timestamp()
    where sub_queue = v_state.queue_id and sub_consumer = v_state.consumer_id;
    return v_until;
end;
$$ language plpgsql security definer set search_path = pgque, pg_catalog, pg_temp;

create or replace function pgque._page_failures(i_failures jsonb)
returns jsonb as $$
declare
    v_item jsonb;
    v_normalized jsonb := '[]';
    v_id bigint;
    v_seconds int4;
begin
    if i_failures is null or jsonb_typeof(i_failures) <> 'array' then
        raise exception 'failures must be an array' using errcode = '22023';
    end if;
    for v_item in select value from jsonb_array_elements(i_failures) loop
        if jsonb_typeof(v_item) <> 'object' then
            raise exception 'failure must be an object' using errcode = '22023';
        end if;
        if exists (select 1 from jsonb_object_keys(v_item) as k
            where k not in ('msg_id', 'retry_after_seconds', 'reason'))
            or jsonb_typeof(v_item->'msg_id') is distinct from 'string'
            or (v_item->>'msg_id') !~ '^-?[0-9]+$'
            or (v_item ? 'retry_after_seconds' and (
                jsonb_typeof(v_item->'retry_after_seconds') <> 'number'
                or (v_item->>'retry_after_seconds') !~ '^[0-9]+$'))
            or (v_item ? 'reason' and jsonb_typeof(v_item->'reason') not in ('string', 'null')) then
            raise exception 'invalid failure descriptor' using errcode = '22023';
        end if;
        v_id := (v_item->>'msg_id')::bigint;
        v_seconds := coalesce((v_item->>'retry_after_seconds')::int4, 60);
    end loop;
    if exists (
        select 1
        from jsonb_array_elements(i_failures) as f
        group by (f->>'msg_id')::bigint
        having count(*) > 1
    ) then
        raise exception 'duplicate failure ID' using errcode = '22023';
    end if;
    select coalesce(jsonb_agg(jsonb_build_object(
        'msg_id', ((f->>'msg_id')::bigint)::text,
        'retry_after_seconds', coalesce((f->>'retry_after_seconds')::int4, 60),
        'reason', f->>'reason') order by (f->>'msg_id')::bigint), '[]')
    into v_normalized
    from jsonb_array_elements(i_failures) as f;
    return v_normalized;
exception when numeric_value_out_of_range or invalid_text_representation then
    raise exception 'failure number out of range' using errcode = '22023';
end;
$$ language plpgsql security definer set search_path = pgque, pg_catalog, pg_temp;

create or replace function pgque.ack_page(
    i_page_token uuid, i_worker text, i_failures jsonb default '[]')
returns table(status text, batch_finished boolean) as $$
declare
    v_state pgque.page_state%rowtype;
    v_request jsonb;
    v_filter text := '';
    v_sql text;
    v_sub_id int4;
    v_max_retries int4;
    v_row record;
begin
    v_state := pgque._lock_page(i_page_token);
    if v_state.last_ack_token = i_page_token then
        if v_state.last_ack_worker is distinct from i_worker then
            raise exception 'wrong receipt worker' using errcode = 'PQP01';
        end if;
        if i_failures is null or jsonb_typeof(i_failures) <> 'array' then
            raise exception 'failures must be an array' using errcode = '22023';
        end if;
        if jsonb_array_length(i_failures) <> jsonb_array_length(v_state.last_ack_request) then
            raise exception 'ack receipt request differs' using errcode = 'PQP02';
        end if;
        v_request := pgque._page_failures(i_failures);
        if v_state.last_ack_request is distinct from v_request then
            raise exception 'ack receipt request differs' using errcode = 'PQP02';
        end if;
        return query select 'already_acked'::text, v_state.last_ack_finished;
        return;
    end if;
    perform pgque._validate_pending_page(v_state, i_page_token, i_worker);
    if i_failures is null or jsonb_typeof(i_failures) <> 'array' then
        raise exception 'failures must be an array' using errcode = '22023';
    end if;
    if jsonb_array_length(i_failures) > v_state.pending_page_size then
        raise exception 'too many failure descriptors' using errcode = '22023';
    end if;
    v_request := pgque._page_failures(i_failures);
    if jsonb_array_length(v_request) > 0 then
        select s.sub_id, coalesce(q.queue_max_retries, 5)
        into v_sub_id, v_max_retries
        from pgque.subscription as s
        inner join pgque.queue as q on q.queue_id = s.sub_queue
        where s.sub_batch = v_state.active_batch_id;
        if not found then
            raise exception 'batch not found: %', v_state.active_batch_id;
        end if;

        if v_state.mode = 'partition' then
            v_filter := format(
                ' and (case when e.ev_extra1 is null then 0 else '
                || '(pg_catalog.hashtextextended(e.ev_extra1, 0) %% %s + %s) %% %s end) = %s',
                v_state.partition_n, v_state.partition_n,
                v_state.partition_n, v_state.partition_slot);
        end if;

        /* Single materialized scan of the issued page (avoids 1+2F batch scans
           and zero DML subtransactions so F >= 33 never overflows subxids). */
        v_sql :=
            'with page_raw as materialized ('
            || 'select e.ev_id, e.ev_time, e.ev_txid, e.ev_retry, e.ev_type, e.ev_data, '
            || 'e.ev_extra1, e.ev_extra2, e.ev_extra3, e.ev_extra4 '
            || 'from (' || pgque.batch_event_sql(v_state.active_batch_id) || ') as e '
            || 'where ($1 is null or e.ev_id > $1) '
            || 'and ($2 is null or e.ev_id <= $2)' || v_filter
            || ' order by e.ev_id limit $3) '
            || 'select p.ev_id, p.ev_time, p.ev_txid, p.ev_retry, p.ev_type, p.ev_data, '
            || 'p.ev_extra1, p.ev_extra2, p.ev_extra3, p.ev_extra4, '
            || '(f.val->>''retry_after_seconds'')::int4 as retry_after_seconds, '
            || 'f.val->>''reason'' as reason, '
            || '(select count(*) <> count(distinct ev_id) from page_raw) as has_dup '
            || 'from jsonb_array_elements($4) as f(val) '
            || 'left join page_raw as p on p.ev_id = (f.val->>''msg_id'')::bigint '
            || 'order by (p.ev_id is null) desc, (f.val->>''msg_id'')::bigint';

        for v_row in execute v_sql using v_state.acked_event_id,
            v_state.pending_last_event_id, v_state.pending_page_size::bigint + 1,
            v_request
        loop
            if v_row.has_dup then
                raise exception 'ambiguous duplicate event ID in paged batch'
                    using errcode = '21000';
            end if;
            if v_row.ev_id is null then
                raise exception 'failure ID is outside the issued page'
                    using errcode = '22023';
            end if;
            if coalesce(v_row.ev_retry, 0) >= v_max_retries then
                perform pgque.event_dead(
                    v_state.active_batch_id,
                    v_row.ev_id,
                    coalesce(v_row.reason, 'max retries exceeded'),
                    v_row.ev_time,
                    v_row.ev_txid::text::xid8,
                    v_row.ev_retry,
                    v_row.ev_type,
                    v_row.ev_data,
                    v_row.ev_extra1,
                    v_row.ev_extra2,
                    v_row.ev_extra3,
                    v_row.ev_extra4
                );
            else
                insert into pgque.retry_queue (
                    ev_retry_after, ev_queue, ev_id, ev_time, ev_txid,
                    ev_owner, ev_retry, ev_type, ev_data,
                    ev_extra1, ev_extra2, ev_extra3, ev_extra4
                ) values (
                    clock_timestamp() + make_interval(secs => v_row.retry_after_seconds),
                    v_state.queue_id, v_row.ev_id, v_row.ev_time, null,
                    v_sub_id, coalesce(v_row.ev_retry, 0) + 1,
                    v_row.ev_type, v_row.ev_data,
                    v_row.ev_extra1, v_row.ev_extra2, v_row.ev_extra3, v_row.ev_extra4
                )
                on conflict (ev_owner, ev_id) do nothing;
            end if;
        end loop;
    end if;

    if v_state.mode = 'partition' then
        update pgque.partition_slot
        set lease_until = pgque._lease_deadline(clock_timestamp(), lease_ttl)
        where queue_id = v_state.queue_id
          and co_name = v_state.partition_co_name
          and slot = v_state.partition_slot;
    end if;

    if v_state.pending_final then
        /* Single UPDATE records the terminal receipt and clears active state. */
        update pgque.page_state set
            active_batch_id = null,
            prev_tick_id = null,
            next_tick_id = null,
            mode = null,
            acked_event_id = null,
            acked_page_number = 0,
            last_ack_token = i_page_token,
            last_ack_worker = i_worker,
            last_ack_request = v_request,
            last_ack_finished = true,
            pending_token = null,
            pending_last_event_id = null,
            pending_page_size = null,
            pending_final = null,
            pending_worker = null,
            pending_lease_ttl = null,
            pending_lease_until = null,
            partition_co_name = null,
            partition_slot = null,
            partition_n = null,
            partition_epoch = null
        where queue_id = v_state.queue_id and consumer_id = v_state.consumer_id;
        perform pgque.finish_batch(v_state.active_batch_id);
    else
        update pgque.page_state set
            acked_event_id = v_state.pending_last_event_id,
            acked_page_number = acked_page_number + 1,
            last_ack_token = i_page_token,
            last_ack_worker = i_worker,
            last_ack_request = v_request,
            last_ack_finished = false,
            pending_token = null,
            pending_last_event_id = null,
            pending_page_size = null,
            pending_final = null,
            pending_worker = null,
            pending_lease_ttl = null,
            pending_lease_until = null
        where queue_id = v_state.queue_id and consumer_id = v_state.consumer_id;
        update pgque.subscription set sub_active = clock_timestamp()
        where sub_queue = v_state.queue_id and sub_consumer = v_state.consumer_id;
    end if;
    return query select 'acked'::text, v_state.pending_final;
end;
$$ language plpgsql security definer set search_path = pgque, pg_catalog, pg_temp;

revoke execute on function pgque._page_messages(pgque.page_state, int4),
    pgque._receive_page(bigint, text, text, int4, interval, text, int4, int4),
    pgque._validate_page_args(text, text, text, int4, interval),
    pgque._lock_page(uuid), pgque._validate_pending_page(pgque.page_state, uuid, text),
    pgque._page_failures(jsonb)
from public, pgque_reader, pgque_writer, pgque_admin;
revoke execute on function pgque.receive_page(text, text, text, int4, interval),
    pgque.receive_page_coop(text, text, text, text, int4, interval, interval),
    pgque.receive_page_partitioned(text, text, int4, int4, text, int4),
    pgque.ack_page(uuid, text, jsonb), pgque.renew_page(uuid, text)
from public, pgque_writer;
grant execute on function pgque.receive_page(text, text, text, int4, interval),
    pgque.receive_page_coop(text, text, text, text, int4, interval, interval),
    pgque.receive_page_partitioned(text, text, int4, int4, text, int4),
    pgque.ack_page(uuid, text, jsonb), pgque.renew_page(uuid, text)
to pgque_reader;

