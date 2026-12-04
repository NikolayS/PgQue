-- run_all.sql -- pgque regression test suite
-- Copyright 2026 Nikolay Samokhvalov. Apache-2.0 license.
--
-- Usage: psql -d pgque_test -f tests/run_all.sql
-- Requires: pgque.sql already loaded
-- Release validation must also pass:
--   -v expected_pgque_version=0.3.0

-- Abort on first error
\set ON_ERROR_STOP on

\echo '=== pgque regression test suite ==='
\echo ''

\echo 'Running: test_pgque_config'
\i tests/test_pgque_config.sql

\echo 'Running: test_pgque_roles'
\i tests/test_pgque_roles.sql

\echo 'Running: test_pgque_additions'
\i tests/test_pgque_additions.sql

\echo 'Running: test_security_definer'
\i tests/test_security_definer.sql

\echo 'Running: test_security_public_execute'
\i tests/test_security_public_execute.sql

\echo 'Running: test_security_extra_maint'
\i tests/test_security_extra_maint.sql

\echo 'Running: test_security_get_batch_cursor'
\i tests/test_security_get_batch_cursor.sql

\echo 'Running: test_security_producer_isolation'
\i tests/test_security_producer_isolation.sql

\echo 'Running: test_upgrade_grants'
\i tests/test_upgrade_grants.sql

\echo 'Running: test_reinstall_privs'
\i tests/test_reinstall_privs.sql

\echo 'Running: test_core_lifecycle'
\i tests/test_core_lifecycle.sql

\echo 'Running: test_core_events'
\i tests/test_core_events.sql

\echo 'Running: test_core_ticker'
\i tests/test_core_ticker.sql

\echo 'Running: test_core_consumer'
\i tests/test_core_consumer.sql

\echo 'Running: test_core_retry'
\i tests/test_core_retry.sql

\echo 'Running: test_core_batch_retry'
\i tests/test_core_batch_retry.sql

\echo 'Running: test_core_rotation'
\i tests/test_core_rotation.sql

\echo 'Running: test_pgcron_lifecycle'
\i tests/test_pgcron_lifecycle.sql

\echo 'Running: test_pgtimetable_lifecycle'
\i tests/test_pgtimetable_lifecycle.sql

\echo 'Running: test_tick_period'
\i tests/test_tick_period.sql

\echo 'Running: test_install_idempotency'
\i tests/test_install_idempotency.sql

\echo 'Running: test_status'
\i tests/test_status.sql

\echo 'Running: test_notify'
\i tests/test_notify.sql

\echo 'Running: test_queue_name_length'
\i tests/test_queue_name_length.sql

\echo 'Running: test_api_send'
\i tests/test_api_send.sql

\echo 'Running: test_api_receive'
\i tests/test_api_receive.sql

\echo 'Running: test_receive_overflow'
\i tests/test_receive_overflow.sql

\echo 'Running: test_api_dlq'
\i tests/test_api_dlq.sql

\echo 'Running: test_nack_dlq_canonical'
\i tests/test_nack_dlq_canonical.sql

\echo 'Running: test_receive_empty_batch'
\i tests/test_receive_empty_batch.sql

\echo 'Running: test_force_next_tick_alias'
\i tests/test_force_next_tick_alias.sql

\echo 'Running: test_config_hardening'
\i tests/test_config_hardening.sql

\echo 'Running: test_ack_rowcount_contract'
\i tests/test_ack_rowcount_contract.sql

\echo 'Running: test_ticker_returns_contract'
\i tests/test_ticker_returns_contract.sql

\echo 'Running: test_redelivery_contract'
\i tests/test_redelivery_contract.sql

\echo 'Running: test_dlq_edge_cases'
\i tests/test_dlq_edge_cases.sql

\echo 'Running: test_snapshot_visibility_contract'
\i tests/test_snapshot_visibility_contract.sql

\echo 'Running: test_e2e_role_split'
\i tests/test_e2e_role_split.sql

\echo 'Running: test_get_queue_info_reader'
\i tests/test_get_queue_info_reader.sql

\echo 'Running: test_cooperative_consumers'
\i tests/test_cooperative_consumers.sql

\echo 'Running: test_receive_coop_contracts'
\i tests/test_receive_coop_contracts.sql

\echo 'Running: test_coop_ultrareview'
\i tests/test_coop_ultrareview.sql

\echo 'Running: test_coop_concurrency'
\i tests/test_coop_concurrency.sql

\echo 'Running: test_legacy_next_batch_role_guard'
\i tests/test_legacy_next_batch_role_guard.sql

\echo 'Running: test_uninstall_guard'
\i tests/test_uninstall_guard.sql

\echo 'Running: test_legacy_hash_consumers'
\i tests/test_legacy_hash_consumers.sql

\echo 'Running: test_partition_keys'
\i tests/test_partition_keys.sql

\echo 'Running: test_partition_null_owner'
\i tests/test_partition_null_owner.sql

\echo 'Running: test_partition_setup'
\i tests/test_partition_setup.sql

\echo 'Running: test_partition_slot_limit'
\i tests/test_partition_slot_limit.sql

\echo 'Running: test_partition_status_roles'
\i tests/test_partition_status_roles.sql

\echo 'Running: test_partition_safety'
\i tests/test_partition_safety.sql

\echo 'Running: test_send_idem'
\i tests/test_send_idem.sql

\echo 'Running: test_named_arguments_v0_3'
\i tests/test_named_arguments_v0_3.sql

\echo 'Running: test_idem_maintenance_clock'
\i tests/test_idem_maintenance_clock.sql

\echo ''
\echo 'Running: durable paged batches'
\i tests/test_paged_state.sql
\i tests/test_paged_search_path.sql
\i tests/test_paged_batches.sql
\i tests/test_paged_modes.sql
\i tests/test_paged_legacy.sql
\i tests/test_paged_retry_clock.sql
\i tests/test_paged_edges.sql
\i tests/test_paged_doc.sql
\i tests/test_paged_history.sql

\i tests/test_paged_destroy.sql
\i tests/test_force_drop_registration.sql
\i tests/test_paged_validation.sql
\i tests/test_paged_deadline.sql
\i tests/test_paged_deadline_wiring.sql
\i tests/test_partition_deadline.sql
\i tests/test_paged_review.sql
\i tests/test_paged_scale_and_subxid.sql
\i tests/test_idem_scale_and_gc.sql
\i tests/test_arch_cross_feature.sql

\echo '=== ALL TESTS PASSED ==='
