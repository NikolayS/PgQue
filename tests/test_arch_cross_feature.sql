-- test_arch_cross_feature.sql -- Cross-feature seam, retry isolation, and DLQ scoping
-- Copyright 2026 Nikolay Samokhvalov. Apache-2.0 license.

\set ON_ERROR_STOP on

/* 1. Disabled-queue poison pill in pgque.retry_queue must not starve healthy queues. */
do $$
begin
    perform pgque.create_queue('arch_retry_disabled_q');
    perform pgque.create_queue('arch_retry_healthy_q');
    perform pgque.subscribe('arch_retry_disabled_q', 'c_dis');
    perform pgque.subscribe('arch_retry_healthy_q', 'c_ok');
end $$;

do $$
begin
    perform pgque.send('arch_retry_disabled_q', 'ev', ('{"i":' || g || '}')::jsonb)
    from generate_series(1, 12) as g;
    perform pgque.send('arch_retry_healthy_q', 'ev', '{"ok":1}'::jsonb);
end $$;

do $$
begin
    perform pgque.force_next_tick('arch_retry_disabled_q');
    perform pgque.force_next_tick('arch_retry_healthy_q');
    perform pgque.ticker();
end $$;

do $$
declare
    v_msg pgque.message;
    v_batch bigint;
begin
    for v_msg in select * from pgque.receive('arch_retry_disabled_q', 'c_dis', 100) loop
        v_batch := v_msg.batch_id;
        perform pgque.nack(v_msg.batch_id, v_msg, interval '0 seconds', 'retry-dis');
    end loop;
    perform pgque.ack(v_batch);

    v_batch := null;
    for v_msg in select * from pgque.receive('arch_retry_healthy_q', 'c_ok', 100) loop
        v_batch := v_msg.batch_id;
        perform pgque.nack(v_msg.batch_id, v_msg, interval '0 seconds', 'retry-ok');
    end loop;
    perform pgque.ack(v_batch);

    /* Ensure disabled queue's retries sort strictly earlier in ev_retry_after. */
    update pgque.retry_queue as rq
    set ev_retry_after = current_timestamp - interval '5 minutes'
    from pgque.queue as q
    where q.queue_id = rq.ev_queue and q.queue_name = 'arch_retry_disabled_q';

    update pgque.retry_queue as rq
    set ev_retry_after = current_timestamp - interval '1 second'
    from pgque.queue as q
    where q.queue_id = rq.ev_queue and q.queue_name = 'arch_retry_healthy_q';

    update pgque.queue set queue_disable_insert = true
    where queue_name = 'arch_retry_disabled_q';
end $$;

do $$
declare
    v_moved integer;
    v_healthy_left bigint;
    v_disabled_left bigint;
begin
    v_moved := pgque.maint_retry_events();
    assert v_moved >= 1,
        format('maint_retry_events must move healthy queue retries past disabled queue (moved=%s)', v_moved);

    select count(*) into v_healthy_left
    from pgque.retry_queue as rq
    join pgque.queue as q on q.queue_id = rq.ev_queue
    where q.queue_name = 'arch_retry_healthy_q';
    assert v_healthy_left = 0,
        format('healthy queue retry must be drained, left=%s', v_healthy_left);

    select count(*) into v_disabled_left
    from pgque.retry_queue as rq
    join pgque.queue as q on q.queue_id = rq.ev_queue
    where q.queue_name = 'arch_retry_disabled_q';
    assert v_disabled_left = 12,
        format('disabled queue retries must stay queued safely, left=%s', v_disabled_left);

    perform pgque.drop_queue('arch_retry_disabled_q', true);
    perform pgque.drop_queue('arch_retry_healthy_q', true);
    raise notice 'PASS: maint_retry_events skips disabled queues without starving healthy queues';
end $$;

/* 1b. Multi-pass retry_events_loop() drains > 10 due retry events in one call. */
do $$
begin
    perform pgque.create_queue('arch_retry_loop_q');
    perform pgque.subscribe('arch_retry_loop_q', 'c_loop');
end $$;

do $$
begin
    perform pgque.send('arch_retry_loop_q', 'ev', ('{"i":' || g || '}')::jsonb)
    from generate_series(1, 15) as g;
end $$;

do $$
begin
    perform pgque.force_next_tick('arch_retry_loop_q');
    perform pgque.ticker();
end $$;

do $$
declare
    v_msg pgque.message;
    v_batch bigint;
begin
    for v_msg in select * from pgque.receive('arch_retry_loop_q', 'c_loop', 100) loop
        v_batch := v_msg.batch_id;
        perform pgque.nack(v_msg.batch_id, v_msg, interval '0 seconds', 'loop-retry');
    end loop;
    perform pgque.ack(v_batch);
end $$;

call pgque.retry_events_loop();

do $$
declare
    v_left bigint;
begin
    select count(*) into v_left
    from pgque.retry_queue as rq
    join pgque.queue as q on q.queue_id = rq.ev_queue
    where q.queue_name = 'arch_retry_loop_q';
    assert v_left = 0,
        format('single retry_events_loop() call must drain all 15 due retries across multiple passes, left=%s', v_left);

    perform pgque.drop_queue('arch_retry_loop_q', true);
    raise notice 'PASS: retry_events_loop() drained 15 due retry events across multiple committed passes';
end $$;

/* 2. Consumer-scoped dlq_replay and dlq_replay_all avoid sibling fan-out duplicates. */
do $$
begin
    perform pgque.create_queue('arch_dlq_scope_q');
    perform pgque.set_queue_config('arch_dlq_scope_q', 'max_retries', '0');
    perform pgque.subscribe('arch_dlq_scope_q', 'c_fail');
    perform pgque.subscribe('arch_dlq_scope_q', 'c_sibling');
end $$;

do $$
begin
    perform pgque.send('arch_dlq_scope_q', 'ev', '{"n":1}'::jsonb);
    perform pgque.send('arch_dlq_scope_q', 'ev', '{"n":2}'::jsonb);
end $$;

do $$
begin
    perform pgque.force_next_tick('arch_dlq_scope_q');
    perform pgque.ticker();
end $$;

do $$
declare
    v_msg pgque.message;
    v_batch bigint;
begin
    /* c_sibling processes both events cleanly. */
    for v_msg in select * from pgque.receive('arch_dlq_scope_q', 'c_sibling', 100) loop
        v_batch := v_msg.batch_id;
    end loop;
    perform pgque.ack(v_batch);

    /* c_fail dead-letters both events. */
    v_batch := null;
    for v_msg in select * from pgque.receive('arch_dlq_scope_q', 'c_fail', 100) loop
        v_batch := v_msg.batch_id;
        perform pgque.nack(v_msg.batch_id, v_msg, interval '0 seconds', 'boom');
    end loop;
    perform pgque.ack(v_batch);
end $$;

do $$
declare
    v_dl1 bigint;
    v_res record;
begin
    select dl.dl_id into strict v_dl1
    from pgque.dead_letter as dl
    join pgque.queue as q on q.queue_id = dl.dl_queue_id
    where q.queue_name = 'arch_dlq_scope_q'
    order by dl.dl_id
    limit 1;

    perform pgque.dlq_replay(v_dl1);
    select * into v_res from pgque.dlq_replay_all('arch_dlq_scope_q');
    assert v_res.replayed = 1 and v_res.failed = 0,
        format('dlq_replay_all must replay remaining 1 row, got %s', v_res);
end $$;

do $$
begin
    perform pgque.force_next_tick('arch_dlq_scope_q');
    perform pgque.ticker();
end $$;

do $$
declare
    v_fail_cnt int := 0;
    v_sib_cnt int := 0;
    v_msg pgque.message;
    v_batch bigint;
begin
    for v_msg in select * from pgque.receive('arch_dlq_scope_q', 'c_sibling', 100) loop
        v_sib_cnt := v_sib_cnt + 1;
        v_batch := v_msg.batch_id;
    end loop;
    if v_batch is not null then
        perform pgque.ack(v_batch);
    end if;
    assert v_sib_cnt = 0,
        format('sibling fan-out consumer must receive 0 duplicates on dlq_replay, got %s', v_sib_cnt);

    v_batch := null;
    for v_msg in select * from pgque.receive('arch_dlq_scope_q', 'c_fail', 100) loop
        v_fail_cnt := v_fail_cnt + 1;
        v_batch := v_msg.batch_id;
    end loop;
    if v_batch is not null then
        perform pgque.ack(v_batch);
    end if;
    assert v_fail_cnt = 2,
        format('dead-lettered consumer must receive both replayed events, got %s', v_fail_cnt);

    raise notice 'PASS: dlq_replay and dlq_replay_all scope replayed events to the dead-lettered consumer';
end $$;

/* 2b. Unsubscribed dead-lettered consumer (retained in pgque.consumer via a second
       queue subscription) falls back to broadcast (ev_owner IS NULL) on both
       dlq_replay and dlq_replay_all so active subscribers can process the events. */
do $$
begin
    perform pgque.create_queue('arch_dlq_anchor_q');
    perform pgque.subscribe('arch_dlq_anchor_q', 'c_fail');
    perform pgque.send('arch_dlq_scope_q', 'ev', '{"n":3}'::jsonb);
    perform pgque.send('arch_dlq_scope_q', 'ev', '{"n":4}'::jsonb);
end $$;

do $$
begin
    perform pgque.force_next_tick('arch_dlq_scope_q');
    perform pgque.ticker();
end $$;

do $$
declare
    v_msg pgque.message;
    v_batch bigint;
begin
    for v_msg in select * from pgque.receive('arch_dlq_scope_q', 'c_sibling', 100) loop
        v_batch := v_msg.batch_id;
    end loop;
    perform pgque.ack(v_batch);

    v_batch := null;
    for v_msg in select * from pgque.receive('arch_dlq_scope_q', 'c_fail', 100) loop
        v_batch := v_msg.batch_id;
        perform pgque.nack(v_msg.batch_id, v_msg, interval '0 seconds', 'boom-unsub');
    end loop;
    perform pgque.ack(v_batch);

    /* Unsubscribe c_fail from arch_dlq_scope_q while arch_dlq_anchor_q keeps its
       consumer row (and DLQ rows) alive. */
    perform pgque.unsubscribe('arch_dlq_scope_q', 'c_fail');
end $$;

do $$
declare
    v_dl1 bigint;
    v_res record;
begin
    select dl.dl_id into strict v_dl1
    from pgque.dead_letter as dl
    join pgque.queue as q on q.queue_id = dl.dl_queue_id
    where q.queue_name = 'arch_dlq_scope_q'
    order by dl.dl_id
    limit 1;

    perform pgque.dlq_replay(v_dl1);
    select * into v_res from pgque.dlq_replay_all('arch_dlq_scope_q');
    assert v_res.replayed = 1 and v_res.failed = 0,
        format('dlq_replay_all unsubscribed fallback must replay 1 row, got %s', v_res);
end $$;

do $$
begin
    perform pgque.force_next_tick('arch_dlq_scope_q');
    perform pgque.ticker();
end $$;

do $$
declare
    v_sib_cnt int := 0;
    v_msg pgque.message;
    v_batch bigint;
begin
    for v_msg in select * from pgque.receive('arch_dlq_scope_q', 'c_sibling', 100) loop
        v_sib_cnt := v_sib_cnt + 1;
        v_batch := v_msg.batch_id;
    end loop;
    if v_batch is not null then
        perform pgque.ack(v_batch);
    end if;
    assert v_sib_cnt = 2,
        format('unsubscribed DLQ fallback must broadcast both replayed events to active sibling, got %s', v_sib_cnt);

    perform pgque.drop_queue('arch_dlq_scope_q', true);
    perform pgque.drop_queue('arch_dlq_anchor_q', true);
    raise notice 'PASS: dlq_replay and dlq_replay_all fall back to broadcast when dead-lettered consumer unsubscribed';
end $$;

/* 3. Full cross-feature E2E: send_idem(partition_key) -> rotation -> receive_page_partitioned
      -> partial ack_page (retry + DLQ) -> maint_retry_events -> dlq_replay -> receive_page_partitioned. */
do $$
begin
    perform pgque.create_queue('arch_e2e_q');
    perform pgque.set_queue_config('arch_e2e_q', 'max_retries', '1');
    perform pgque.subscribe_partitioned('arch_e2e_q', 'pc', 4);
    update pgque.queue set queue_rotation_period = interval '1 millisecond'
    where queue_name = 'arch_e2e_q';
end $$;

do $$
declare
    v_key text;
    v_s1 record;
    v_s2 record;
    v_dup record;
begin
    select format('tenant-%s', g) into v_key
    from generate_series(1, 500) as g
    where (pg_catalog.hashtextextended(format('tenant-%s', g), 0) % 4 + 4) % 4 = 1
    limit 1;

    select * into v_s1 from pgque.send_idem('arch_e2e_q', 'order', '{"item":1}'::jsonb, 'idem:1', interval '1 hour', v_key);
    select * into v_dup from pgque.send_idem('arch_e2e_q', 'order', '{"item":1}'::jsonb, 'idem:1', interval '1 hour', v_key);
    assert not v_s1.deduped and v_dup.deduped and v_dup.event_id = v_s1.event_id;

    select * into v_s2 from pgque.send_idem('arch_e2e_q', 'order', '{"item":2}'::jsonb, 'idem:2', interval '1 hour', v_key);
    assert not v_s2.deduped and v_s2.event_id <> v_s1.event_id;
end $$;

do $$
begin
    perform pg_sleep(0.02);
    perform pgque.maint_rotate_tables_step1('arch_e2e_q');
end $$;

do $$
begin
    perform pgque.maint_rotate_tables_step2();
    perform pgque.force_next_tick('arch_e2e_q');
    perform pgque.ticker();
end $$;

do $$
declare
    v_page pgque.batch_page;
    v_ack record;
    v_fail jsonb;
begin
    perform pgque.claim_slot('arch_e2e_q', 'pc', 1, 'w1', interval '1 minute');
    v_page := pgque.receive_page_partitioned('arch_e2e_q', 'pc', 1, 4, 'w1', 10);
    assert v_page.status = 'page' and cardinality(v_page.messages) = 2;
    assert ((v_page.messages)[1]).extra1 is not null and ((v_page.messages)[1]).extra2 = 'idem:1';
    assert ((v_page.messages)[2]).extra1 is not null and ((v_page.messages)[2]).extra2 = 'idem:2';

    /* Fail message 1 for retry (retry_count 0 -> 1); message 2 succeeds. */
    v_fail := jsonb_build_array(jsonb_build_object(
        'msg_id', ((v_page.messages)[1]).msg_id::text,
        'retry_after_seconds', 0,
        'reason', 'transient-e2e'
    ));
    select * into v_ack from pgque.ack_page(v_page.page_token, 'w1', v_fail);
    assert v_ack.status = 'acked' and v_ack.batch_finished;
end $$;

call pgque.retry_events_loop();

do $$
begin
    perform pgque.force_next_tick('arch_e2e_q');
    perform pgque.ticker();
end $$;

do $$
declare
    v_page pgque.batch_page;
    v_ack record;
    v_fail jsonb;
    v_dl_id bigint;
begin
    v_page := pgque.receive_page_partitioned('arch_e2e_q', 'pc', 1, 4, 'w1', 10);
    assert v_page.status = 'page' and cardinality(v_page.messages) = 1;
    assert ((v_page.messages)[1]).retry_count = 1
        and ((v_page.messages)[1]).extra1 is not null
        and ((v_page.messages)[1]).extra2 = 'idem:1',
        'retried partitioned paged event must retain extra1 and extra2';

    /* Second failure hits max_retries=1 -> DLQ. */
    v_fail := jsonb_build_array(jsonb_build_object(
        'msg_id', ((v_page.messages)[1]).msg_id::text,
        'retry_after_seconds', 0,
        'reason', 'dlq-e2e'
    ));
    select * into v_ack from pgque.ack_page(v_page.page_token, 'w1', v_fail);
    assert v_ack.status = 'acked' and v_ack.batch_finished;

    select dl.dl_id into strict v_dl_id
    from pgque.dead_letter as dl
    join pgque.queue as q on q.queue_id = dl.dl_queue_id
    where q.queue_name = 'arch_e2e_q';

    perform pgque.dlq_replay(v_dl_id);
end $$;

do $$
begin
    perform pgque.force_next_tick('arch_e2e_q');
    perform pgque.ticker();
end $$;

do $$
declare
    v_page pgque.batch_page;
    v_ack record;
begin
    v_page := pgque.receive_page_partitioned('arch_e2e_q', 'pc', 1, 4, 'w1', 10);
    assert v_page.status = 'page' and cardinality(v_page.messages) = 1;
    assert ((v_page.messages)[1]).extra1 is not null
        and ((v_page.messages)[1]).extra2 = 'idem:1',
        'dlq_replay into partitioned paged consumer must retain extra1 and extra2';

    select * into v_ack from pgque.ack_page(v_page.page_token, 'w1', '[]'::jsonb);
    assert v_ack.status = 'acked' and v_ack.batch_finished;

    perform pgque.release_slot('arch_e2e_q', 'pc', 1, 'w1');
    perform pgque.drop_queue('arch_e2e_q', true);
    raise notice 'PASS: cross-feature E2E (send_idem + partition + rotation + paged retry + DLQ replay) verified';
end $$;
