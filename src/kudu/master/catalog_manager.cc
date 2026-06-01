// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.  See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership.  The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License.  You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied.  See the License for the
// specific language governing permissions and limitations
// under the License.
//
// The catalog manager handles the current list of tables
// and tablets in the cluster, as well as their current locations.
// Since most operations in the master go through these data
// structures, locking is carefully managed here to prevent unnecessary
// contention and deadlocks:
//
// - each structure has an internal spinlock used for operations that
//   are purely in-memory (eg the current status of replicas)
// - data that is persisted on disk is stored in separate PersistentTable(t)Info
//   structs. These are managed using copy-on-write so that writers may block
//   writing them back to disk while not impacting concurrent readers.
//
// Usage rules:
// - You may obtain READ locks in any order. READ locks should never block,
//   since they only conflict with COMMIT which is a purely in-memory operation.
//   Thus they are deadlock-free.
// - If you need a WRITE lock on both a table and one or more of its tablets,
//   acquire the lock on the table first, and acquire the locks on the tablets
//   in tablet ID order, or let ScopedTabletInfoCommitter do the locking. This
//   strict ordering prevents deadlocks. Along the same lines, COMMIT must
//   happen in reverse (i.e. the tablet lock must be committed before the table
//   lock). The only exceptions to this are when there's only one thread in
//   operation, such as during master failover.

#include "kudu/master/catalog_manager.h"

#include <algorithm>
#include <cstdint>
#include <cstdlib>
#include <ctime>
#include <functional>
#include <iterator>
#include <limits>
#include <map>
#include <memory>
#include <mutex>
#include <optional>
#include <ostream>
#include <set>
#include <shared_mutex>
#include <string>
#include <tuple>
#include <type_traits>
#include <unordered_map>
#include <unordered_set>
#include <utility>
#include <vector>

#include <gflags/gflags.h>
#include <glog/logging.h>
#include <google/protobuf/arena.h>
#include <google/protobuf/unknown_field_set.h>

#include "kudu/cfile/type_encodings.h"
#include "kudu/common/common.pb.h"
#include "kudu/common/key_encoder.h"
#include "kudu/common/partial_row.h"
#include "kudu/common/partition.h"
#include "kudu/common/row_operations.h"
#include "kudu/common/row_operations.pb.h"
#include "kudu/common/schema.h"
#include "kudu/common/types.h"
#include "kudu/common/wire_protocol.h"
#include "kudu/common/wire_protocol.pb.h"
#include "kudu/consensus/consensus.pb.h"
#include "kudu/consensus/consensus.proxy.h" // IWYU pragma: keep
#include "kudu/consensus/opid_util.h"
#include "kudu/consensus/quorum_util.h"
#include "kudu/fs/fs_manager.h"
#include "kudu/gutil/atomicops.h"
#include "kudu/gutil/basictypes.h"
#include "kudu/gutil/macros.h"
#include "kudu/gutil/map-util.h"
#include "kudu/gutil/port.h"
#include "kudu/gutil/ref_counted.h"
#include "kudu/gutil/stl_util.h"
#include "kudu/gutil/strings/escaping.h"
#include "kudu/gutil/strings/join.h"
#include "kudu/gutil/strings/substitute.h"
#include "kudu/gutil/sysinfo.h"
#include "kudu/gutil/utf/utf.h"
#include "kudu/gutil/walltime.h"
#include "kudu/hms/hms_catalog.h"
#include "kudu/master/authz_provider.h"
#include "kudu/master/auto_leader_rebalancer.h"
#include "kudu/master/auto_rebalancer.h"
#include "kudu/master/default_authz_provider.h"
#include "kudu/master/hms_notification_log_listener.h"
#include "kudu/master/master.h"
#include "kudu/master/master.pb.h"
#include "kudu/master/master_cert_authority.h"
#include "kudu/master/placement_policy.h"
#include "kudu/master/ranger_authz_provider.h"
#include "kudu/master/sys_catalog.h"
#include "kudu/master/table_locations_cache.h"
#include "kudu/master/table_locations_cache_metrics.h"
#include "kudu/master/table_metrics.h"
#include "kudu/master/tablet_loader.h"
#include "kudu/master/ts_descriptor.h"
#include "kudu/master/ts_manager.h"
#include "kudu/rpc/messenger.h" // IWYU pragma: keep
#include "kudu/rpc/remote_user.h"
#include "kudu/rpc/rpc_context.h"
#include "kudu/rpc/rpc_controller.h"
#include "kudu/rpc/rpc_header.pb.h"
#include "kudu/security/cert.h"
#include "kudu/security/crypto.h"
#include "kudu/security/tls_context.h"
#include "kudu/security/token.pb.h"
#include "kudu/security/token_signer.h"
#include "kudu/security/token_signing_key.h"
#include "kudu/security/token_verifier.h" // IWYU pragma: keep
#include "kudu/server/monitored_task.h"
#include "kudu/tablet/metadata.pb.h"
#include "kudu/tablet/ops/op_tracker.h"
#include "kudu/tablet/tablet_replica.h"
#include "kudu/tserver/tserver_admin.pb.h"
#include "kudu/tserver/tserver_admin.proxy.h" // IWYU pragma: keep
#include "kudu/util/bitmap.h"
#include "kudu/util/cache_metrics.h"
#include "kudu/util/condition_variable.h"
#include "kudu/util/debug/trace_event.h"
#include "kudu/util/fault_injection.h"
#include "kudu/util/flag_tags.h"
#include "kudu/util/flag_validators.h"
#include "kudu/util/logging.h"
#include "kudu/util/metrics.h"
#include "kudu/util/monotime.h"
#include "kudu/util/mutex.h"
#include "kudu/util/net/net_util.h"
#include "kudu/util/openssl_util.h"
#include "kudu/util/pb_util.h"
#include "kudu/util/random_util.h"
#include "kudu/util/scoped_cleanup.h"
#include "kudu/util/stopwatch.h"
#include "kudu/util/thread.h"
#include "kudu/util/thread_restrictions.h"
#include "kudu/util/threadpool.h"
#include "kudu/util/trace.h"

DEFINE_int32(master_ts_rpc_timeout_ms, 30 * 1000, // 30 sec
             "Timeout used for the master->TS async rpc calls.");
TAG_FLAG(master_ts_rpc_timeout_ms, advanced);
TAG_FLAG(master_ts_rpc_timeout_ms, runtime);

DEFINE_int32(tablet_creation_timeout_ms, 30 * 1000, // 30 sec
             "Timeout used by the master when attempting to create tablet "
             "replicas during table creation.");
TAG_FLAG(tablet_creation_timeout_ms, advanced);

DEFINE_int32(cdc_bg_scan_interval_ms, 60 * 1000, // 60 sec
             "Interval at which the leader master recomputes per-tablet CDC "
             "retention barriers and pushes them to all tablet replicas. "
             "Smaller values react faster to consumer progress at the cost of "
             "more background work.");
TAG_FLAG(cdc_bg_scan_interval_ms, advanced);
TAG_FLAG(cdc_bg_scan_interval_ms, runtime);
TAG_FLAG(cdc_bg_scan_interval_ms, experimental);

DEFINE_int32(cdc_barrier_refresh_interval_ms, 5 * 60 * 1000, // 5 min
             "Interval at which the leader master re-sends an unchanged CDC "
             "retention barrier to a tablet replica that already acknowledged "
             "it. A changed barrier is sent on the next maintenance pass "
             "(--cdc_bg_scan_interval_ms). Each refresh renews the barrier lease "
             "on the replica (--cdc_barrier_lease_secs on the tablet servers), "
             "so this must be much smaller than that lease.");
TAG_FLAG(cdc_barrier_refresh_interval_ms, advanced);
TAG_FLAG(cdc_barrier_refresh_interval_ms, runtime);
TAG_FLAG(cdc_barrier_refresh_interval_ms, experimental);

DEFINE_int64(cdc_stream_expiry_ms, 8 * 3600 * 1000, // 8 hours
             "Interval of consumer inactivity after which a CDC stream is "
             "considered expired. An expired stream stops contributing to the "
             "per-tablet retention minimum, so its WAL (and, for FULL streams, "
             "MVCC history) barriers are released on all replicas and the data "
             "it needs may be garbage-collected. Activity is refreshed on "
             "Checkpoint and GetChanges. A newly elected leader master does not "
             "expire a stream before it has been leader for this interval.");
TAG_FLAG(cdc_stream_expiry_ms, advanced);
TAG_FLAG(cdc_stream_expiry_ms, runtime);
TAG_FLAG(cdc_stream_expiry_ms, experimental);

DEFINE_int64(cdc_max_staleness_ms, 4 * 3600 * 1000, // 4 hours
             "Maximum time a CDC stream's checkpoints may fail to advance "
             "before the stream is considered stale. Unlike --cdc_stream_expiry_ms "
             "(which every GetChanges poll refreshes), this guard keys off "
             "checkpoint forward progress, so a consumer that keeps polling but "
             "never checkpoints cannot pin WAL (and, for FULL streams, MVCC "
             "history) indefinitely. A stale stream stops contributing to the "
             "per-tablet retention minimum, so its barriers are released on all "
             "replicas and a returning consumer must re-bootstrap via snapshot. "
             "Set to 0 to disable the guard. Must be greater than "
             "--cdc_bg_scan_interval_ms when non-zero.");
TAG_FLAG(cdc_max_staleness_ms, advanced);
TAG_FLAG(cdc_max_staleness_ms, runtime);
TAG_FLAG(cdc_max_staleness_ms, experimental);

DEFINE_int32(cdc_max_barrier_releases_per_run, 1000,
             "Maximum number of CDC retention-barrier release RPCs the leader "
             "master will fan out in a single --cdc_bg_scan_interval_ms "
             "maintenance pass. When more tablets need their barrier released "
             "(e.g. many streams expire at once), the excess is deferred to "
             "subsequent passes so a mass expiry cannot flood the master's "
             "outbound RPC path. Releases are pure cleanup and safe to defer; "
             "barrier *sets* (which pin retention for correctness) are never "
             "throttled. Set to 0 to disable the cap.");
TAG_FLAG(cdc_max_barrier_releases_per_run, advanced);
TAG_FLAG(cdc_max_barrier_releases_per_run, runtime);
TAG_FLAG(cdc_max_barrier_releases_per_run, experimental);

DEFINE_int64(cdc_ephemeral_stream_expiry_ms, 10 * 60 * 1000, // 10 min
             "Interval of consumer inactivity after which the leader master "
             "deletes an ephemeral CDC stream (one created as temporary, as "
             "'kudu cdc consume' does without --stream): once all its tablets "
             "have been idle this long, the stream is deleted and its retention "
             "barriers are released. A live consumer reports activity at least "
             "every --cdc_active_time_report_interval_ms (on the tablet "
             "servers), so this must be much longer than that. Applies only if "
             "shorter than --cdc_stream_expiry_ms. Set to 0 to treat ephemeral "
             "streams like the others.");
TAG_FLAG(cdc_ephemeral_stream_expiry_ms, advanced);
TAG_FLAG(cdc_ephemeral_stream_expiry_ms, runtime);
TAG_FLAG(cdc_ephemeral_stream_expiry_ms, experimental);

DEFINE_int32(cdc_dropped_tablet_retention_secs, 24 * 3600, // 1 day
             "How long the leader master keeps a tablet whose range partition "
             "was dropped, so that the active CDC streams of its table can read "
             "the rest of its changes. The tablet rejects writes meanwhile, and "
             "is deleted as soon as every such stream read all of its changes and "
             "acknowledged the drop, expired, went stale or was deleted. The streams that have not "
             "read all of its changes by then lose the rest. Set to 0 to delete "
             "the tablet when its partition is dropped.");
TAG_FLAG(cdc_dropped_tablet_retention_secs, advanced);
TAG_FLAG(cdc_dropped_tablet_retention_secs, runtime);
TAG_FLAG(cdc_dropped_tablet_retention_secs, experimental);

DEFINE_int32(cdc_max_streams, 100,
             "Maximum number of CDC streams in the cluster. Every stream "
             "retains the WAL of its tablets until its consumer checkpoints, so "
             "this bounds the retention that clients can request. "
             "CreateCDCStream fails once the limit is reached. 0 means no "
             "limit.");
TAG_FLAG(cdc_max_streams, advanced);
TAG_FLAG(cdc_max_streams, runtime);
TAG_FLAG(cdc_max_streams, experimental);

DEFINE_int32(cdc_max_streams_per_table, 10,
             "Maximum number of CDC streams over one table. CreateCDCStream "
             "fails once the limit is reached for any table of the new stream. "
             "0 means no limit.");
TAG_FLAG(cdc_max_streams_per_table, advanced);
TAG_FLAG(cdc_max_streams_per_table, runtime);
TAG_FLAG(cdc_max_streams_per_table, experimental);

// Test injection: if >= 0, the checkpoint write for the tablet at that
// 0-based index in the CreateCDCStream fanout is made to return an error after
// the rows before it are durable, simulating a mid-fanout failure (for example,
// a lost leadership). Lets unit tests exercise the cleanup of a partially
// created stream without real I/O failures.
DEFINE_int32(cdc_create_stream_fail_checkpoint_idx, -1,
             "Test-only: fail the N-th (0-indexed) per-tablet checkpoint write "
             "during CreateCDCStream to simulate a mid-fanout failure.");
TAG_FLAG(cdc_create_stream_fail_checkpoint_idx, hidden);
TAG_FLAG(cdc_create_stream_fail_checkpoint_idx, unsafe);
TAG_FLAG(cdc_create_stream_fail_checkpoint_idx, runtime);

// Test injection: when true, the eager RegisterNewTabletsWithCDCStreams call
// in AlterTable is suppressed, so only the maintenance-loop reconcile path
// (ReconcileNewPartitionsForCDCStreams) writes the checkpoint rows. Used in
// tests that specifically exercise the crash-recovery self-heal path.
DEFINE_bool(cdc_skip_eager_partition_register_for_tests, false,
            "Test-only: skip the eager CDC tablet registration in AlterTable "
            "to force-exercise the maintenance-loop self-heal path.");
TAG_FLAG(cdc_skip_eager_partition_register_for_tests, hidden);
TAG_FLAG(cdc_skip_eager_partition_register_for_tests, unsafe);

DEFINE_bool(catalog_manager_wait_for_new_tablets_to_elect_leader, true,
            "Whether the catalog manager should wait for a newly created tablet to "
            "elect a leader before considering it successfully created. "
            "This is disabled in some tests where we explicitly manage leader "
            "election.");
TAG_FLAG(catalog_manager_wait_for_new_tablets_to_elect_leader, hidden);

DEFINE_int32(unresponsive_ts_rpc_timeout_ms, 60 * 60 * 1000, // 1 hour
             "After this amount of time, the master will stop attempting to contact "
             "a tablet server in order to perform operations such as deleting a tablet.");
TAG_FLAG(unresponsive_ts_rpc_timeout_ms, advanced);

DEFINE_int32(default_num_replicas, 3,
             "Default number of replicas for tables that do not have the num_replicas set.");
TAG_FLAG(default_num_replicas, advanced);
TAG_FLAG(default_num_replicas, runtime);

DEFINE_int32(max_num_replicas, 7,
             "Maximum number of replicas that may be specified for a table.");
// Tag as unsafe since we have done very limited testing of higher than 5 replicas.
TAG_FLAG(max_num_replicas, unsafe);
TAG_FLAG(max_num_replicas, runtime);

DEFINE_int32(min_num_replicas, 1,
             "Minimum number of replicas that may be specified when creating "
             "a table: this is to enforce the minimum replication factor for "
             "tables created in a Kudu cluster. For example, setting this flag "
             "to 3 enforces every new table to have at least 3 replicas for "
             "each of its tablets, so there cannot be a data loss when a "
             "single tablet server fails irrecoverably.");
TAG_FLAG(min_num_replicas, advanced);
TAG_FLAG(min_num_replicas, runtime);

DEFINE_int32(max_num_columns, 300,
             "Maximum number of columns that may be in a table.");
// Tag as unsafe since we have done very limited testing of higher than 300 columns.
TAG_FLAG(max_num_columns, unsafe);


DEFINE_int32(max_identifier_length, 256,
             "Maximum length of the name of a column or table.");

DEFINE_int32(max_table_comment_length, 256,
             "Maximum length of the comment of a table.");

DEFINE_int32(max_column_comment_length, 256,
             "Maximum length of the comment of a column.");

DEFINE_int32(max_owner_length, 128,
             "Maximum length of the name of a table owner.");

DEFINE_bool(allow_empty_owner, false,
            "Allow empty owner. Only for testing.");
TAG_FLAG(allow_empty_owner, hidden);

// Tag as unsafe because we end up writing schemas in every WAL entry, etc,
// and having very long column names would enter untested territory and affect
// performance.
TAG_FLAG(max_identifier_length, unsafe);


DEFINE_bool(allow_unsafe_replication_factor, false,
            "Allow creating tables with even replication factor.");
TAG_FLAG(allow_unsafe_replication_factor, unsafe);
TAG_FLAG(allow_unsafe_replication_factor, runtime);

DEFINE_int32(catalog_manager_bg_task_wait_ms, 1000,
             "Amount of time the catalog manager background task thread waits "
             "between runs.");
TAG_FLAG(catalog_manager_bg_task_wait_ms, hidden);

DEFINE_int32(max_create_tablets_per_ts, 60,
             "The number of tablet replicas per TS that can be requested for a "
             "new table. If 0, no limit is enforced.");
TAG_FLAG(max_create_tablets_per_ts, advanced);
TAG_FLAG(max_create_tablets_per_ts, runtime);

DEFINE_int32(master_failover_catchup_timeout_ms, 30 * 1000, // 30 sec
             "Amount of time to give a newly-elected leader master to load"
             " the previous master's metadata and become active. If this time"
             " is exceeded, the node crashes.");
TAG_FLAG(master_failover_catchup_timeout_ms, advanced);
TAG_FLAG(master_failover_catchup_timeout_ms, experimental);

DEFINE_bool(master_tombstone_evicted_tablet_replicas, true,
            "Whether the master should tombstone (delete) tablet replicas that "
            "are no longer part of the latest reported raft config.");
TAG_FLAG(master_tombstone_evicted_tablet_replicas, hidden);

DEFINE_bool(master_add_server_when_underreplicated, true,
            "Whether the master should attempt to add a new server to a tablet "
            "config when it detects that the tablet is under-replicated.");
TAG_FLAG(master_add_server_when_underreplicated, hidden);

DEFINE_bool(catalog_manager_check_ts_count_for_create_table, true,
            "Whether the master should ensure that there are enough live tablet "
            "servers to satisfy the provided replication count before allowing "
            "a table to be created.");
TAG_FLAG(catalog_manager_check_ts_count_for_create_table, hidden);

DEFINE_bool(catalog_manager_check_ts_count_for_alter_table, true,
            "Whether the master should ensure that there are enough live tablet "
            "servers to satisfy the provided replication factor before allowing "
            "a table to be altered.");
TAG_FLAG(catalog_manager_check_ts_count_for_alter_table, hidden);

DEFINE_int32(table_locations_ttl_ms, 5 * 60 * 1000, // 5 minutes
             "Maximum time in milliseconds which clients may cache table locations. "
             "New range partitions may not be visible to existing client instances "
             "until after waiting for the ttl period.");
TAG_FLAG(table_locations_ttl_ms, advanced);
TAG_FLAG(table_locations_ttl_ms, runtime);

DEFINE_bool(catalog_manager_fail_ts_rpcs, false,
            "Whether all master->TS async calls should fail. Only for testing!");
TAG_FLAG(catalog_manager_fail_ts_rpcs, hidden);
TAG_FLAG(catalog_manager_fail_ts_rpcs, runtime);

DEFINE_int32(catalog_manager_inject_latency_load_ca_info_ms, 0,
             "Injects a random sleep between 0 and this many milliseconds "
             "while reading CA info from the system table. "
             "This is a test-only flag, do not use in production.");
TAG_FLAG(catalog_manager_inject_latency_load_ca_info_ms, hidden);
TAG_FLAG(catalog_manager_inject_latency_load_ca_info_ms, runtime);
TAG_FLAG(catalog_manager_inject_latency_load_ca_info_ms, unsafe);

DEFINE_int32(catalog_manager_inject_latency_prior_tsk_write_ms, 0,
             "Injects a random sleep between 0 and this many milliseconds "
             "prior to writing newly generated TSK into the system table. "
             "This is a test-only flag, do not use in production.");
TAG_FLAG(catalog_manager_inject_latency_prior_tsk_write_ms, hidden);
TAG_FLAG(catalog_manager_inject_latency_prior_tsk_write_ms, unsafe);

DEFINE_bool(catalog_manager_evict_excess_replicas, true,
            "Whether catalog manager evicts excess replicas from tablet "
            "configuration based on replication factor.");
TAG_FLAG(catalog_manager_evict_excess_replicas, hidden);
TAG_FLAG(catalog_manager_evict_excess_replicas, runtime);

DEFINE_bool(catalog_manager_step_down_leader_for_replacement, true,
            "Whether the catalog manager makes a leader replica marked with the "
            "'replace' attribute step down so it can be evicted. This lets the "
            "master complete a move of a leader replica even if the client that "
            "initiated it was interrupted. Only effective with the 3-4-3 replica "
            "management scheme (--raft_prepare_replacement_before_eviction).");
TAG_FLAG(catalog_manager_step_down_leader_for_replacement, advanced);
TAG_FLAG(catalog_manager_step_down_leader_for_replacement, runtime);

DEFINE_int32(catalog_manager_inject_latency_drop_partition_ms, 0,
             "Injects a sleep in milliseconds in AlterTable after the tablets of "
             "dropped range partitions are marked deleted in memory, and before "
             "their replicas are told. This is a test-only flag.");
TAG_FLAG(catalog_manager_inject_latency_drop_partition_ms, hidden);
TAG_FLAG(catalog_manager_inject_latency_drop_partition_ms, runtime);
TAG_FLAG(catalog_manager_inject_latency_drop_partition_ms, unsafe);

DEFINE_int32(catalog_manager_cdc_maintenance_wait_tablet_deleted_ms, 0,
             "Makes the CDC maintenance pass wait up to this many milliseconds "
             "for each tablet that a CDC stream references to be marked deleted, "
             "before it reads the tablet's state. This is a test-only flag.");
TAG_FLAG(catalog_manager_cdc_maintenance_wait_tablet_deleted_ms, hidden);
TAG_FLAG(catalog_manager_cdc_maintenance_wait_tablet_deleted_ms, runtime);
TAG_FLAG(catalog_manager_cdc_maintenance_wait_tablet_deleted_ms, unsafe);

DEFINE_int32(catalog_manager_inject_latency_list_authz_ms, 0,
             "Injects a sleep in milliseconds while authorizing a ListTables "
             "request. This is a test-only flag.");
TAG_FLAG(catalog_manager_inject_latency_list_authz_ms, hidden);
TAG_FLAG(catalog_manager_inject_latency_list_authz_ms, unsafe);

DEFINE_bool(mock_table_metrics_for_testing, false,
            "Whether to enable mock table metrics for testing.");
TAG_FLAG(mock_table_metrics_for_testing, hidden);
TAG_FLAG(mock_table_metrics_for_testing, runtime);

DEFINE_bool(catalog_manager_support_on_disk_size, true,
            "Whether to enable mock on disk size statistic for tables. For testing only.");
TAG_FLAG(catalog_manager_support_on_disk_size, hidden);
TAG_FLAG(catalog_manager_support_on_disk_size, runtime);

DEFINE_bool(catalog_manager_support_live_row_count, true,
            "Whether to enable mock live row count statistic for tables. For testing only.");
TAG_FLAG(catalog_manager_support_live_row_count, hidden);
TAG_FLAG(catalog_manager_support_live_row_count, runtime);

DEFINE_bool(catalog_manager_retry_tserver_task_on_unsupported_feature_flags, false,
            "Whether to retry tasks that send asynchronous RPCs to tablet "
            "servers if receiving unsupported feature flags error");
TAG_FLAG(catalog_manager_retry_tserver_task_on_unsupported_feature_flags, advanced);
TAG_FLAG(catalog_manager_retry_tserver_task_on_unsupported_feature_flags, runtime);

DEFINE_bool(catalog_manager_enable_chunked_tablet_reports, true,
            "Whether to split the tablet report data received from one tablet "
            "server into chunks when persisting it in the system catalog. "
            "The chunking starts at around the maximum allowed RPC size "
            "controlled by the --rpc_max_message_size flag. When the chunking "
            "is disabled, a tablet report sent by a tablet server is rejected "
            "if it would result in an oversized update on the system catalog "
            "tablet. With the default settings for --rpc_max_message_size, "
            "the latter can happen only in case of extremely high number "
            "of tablet replicas per tablet server.");
TAG_FLAG(catalog_manager_enable_chunked_tablet_reports, advanced);
TAG_FLAG(catalog_manager_enable_chunked_tablet_reports, runtime);

DEFINE_int64(on_disk_size_for_testing, 0,
             "Mock the on disk size of metrics for testing.");
TAG_FLAG(on_disk_size_for_testing, hidden);
TAG_FLAG(on_disk_size_for_testing, runtime);

DEFINE_int64(live_row_count_for_testing, 0,
             "Mock the live row count of metrics for testing.");
TAG_FLAG(live_row_count_for_testing, hidden);
TAG_FLAG(live_row_count_for_testing, runtime);

DEFINE_bool(auto_rebalancing_enabled, false,
            "Whether auto-rebalancing is enabled.");
TAG_FLAG(auto_rebalancing_enabled, advanced);
TAG_FLAG(auto_rebalancing_enabled, experimental);
TAG_FLAG(auto_rebalancing_enabled, runtime);

DEFINE_bool(auto_leader_rebalancing_enabled, false,
            "Whether automatic leader rebalancing is enabled.");
TAG_FLAG(auto_leader_rebalancing_enabled, advanced);
TAG_FLAG(auto_leader_rebalancing_enabled, experimental);
TAG_FLAG(auto_leader_rebalancing_enabled, runtime);

DEFINE_uint32(table_locations_cache_capacity_mb, 0,
              "Capacity for the table locations cache (in MiB); a value "
              "of 0 means table locations are not be cached.");
TAG_FLAG(table_locations_cache_capacity_mb, advanced);

DEFINE_bool(enable_per_range_hash_schemas, true,
            "Whether to support range-specific hash schemas for tables.");
TAG_FLAG(enable_per_range_hash_schemas, advanced);
TAG_FLAG(enable_per_range_hash_schemas, runtime);

DEFINE_bool(enable_table_write_limit, false,
            "Enable the table write limit. "
            "When the table's size or row count is approaching the limit, "
            "the write may be forbidden.");
TAG_FLAG(enable_table_write_limit, experimental);
TAG_FLAG(enable_table_write_limit, runtime);

DEFINE_bool(enable_range_replica_placement, true,
            "Whether to use range aware replica placement for newly created tablets.");
TAG_FLAG(enable_range_replica_placement, runtime);

DEFINE_int64(table_disk_size_limit, -1,
             "Set the target size in bytes of a table to write. "
             "This is a system wide configuration for every newly "
             "created table.");
TAG_FLAG(table_disk_size_limit, experimental);

DEFINE_int64(table_row_count_limit, -1,
             "Set the target row count of a table to write. "
             "This is a system wide configuration for every newly "
             "created table.");
TAG_FLAG(table_row_count_limit, experimental);

DEFINE_double(table_write_limit_ratio, 0.95,
              "Set the ratio of how much write limit can be reached.");
TAG_FLAG(table_write_limit_ratio, experimental);

DEFINE_bool(enable_metadata_cleanup_for_deleted_tables_and_tablets, false,
            "Whether to clean up metadata for deleted tables and tablets from master's "
            "in-memory map and the 'sys.catalog' table.");
TAG_FLAG(enable_metadata_cleanup_for_deleted_tables_and_tablets, experimental);
TAG_FLAG(enable_metadata_cleanup_for_deleted_tables_and_tablets, runtime);

DEFINE_int32(metadata_for_deleted_table_and_tablet_reserved_secs, 60 * 60,
             "After this amount of time, the metadata of a deleted table/tablet will be "
             "cleaned up if --enable_metadata_cleanup_for_deleted_tables_and_tablets=true.");
TAG_FLAG(metadata_for_deleted_table_and_tablet_reserved_secs, experimental);
TAG_FLAG(metadata_for_deleted_table_and_tablet_reserved_secs, runtime);

DEFINE_bool(enable_chunked_tablet_writes, true,
            "Whether to split tablet actions into chunks when persisting them in sys.catalog "
            "table. If disabled, any update of the sys.catalog table will be rejected if exceeds "
            "--rpc_max_message_size.");
TAG_FLAG(enable_chunked_tablet_writes, experimental);
TAG_FLAG(enable_chunked_tablet_writes, runtime);

DEFINE_bool(require_new_spec_for_custom_hash_schema_range_bound, false,
            "Whether to require the client to use newer signature to specify "
            "range bounds when working with a table having custom hash schema "
            "per range.");
TAG_FLAG(require_new_spec_for_custom_hash_schema_range_bound, experimental);
TAG_FLAG(require_new_spec_for_custom_hash_schema_range_bound, runtime);

DEFINE_bool(allow_creating_under_replicated_tables, false,
            "Whether to allow creating tablet when there are enough healthy tablet servers "
            "to place just the majority of tablet replicas");
TAG_FLAG(allow_creating_under_replicated_tables, experimental);
TAG_FLAG(allow_creating_under_replicated_tables, hidden);

DEFINE_uint32(default_deleted_table_reserve_seconds, 0,
              "Time in seconds to be reserved before purging a deleted table for the table "
              "from DeleteTable request. Value 0 means DeleteTable() works the regular way, "
              "i.e. dropping the table and purging its data immediately. If it's set to "
              "anything greater than 0, then all DeleteTable() RPCs are turned into "
              "SoftDeleteTable(..., FLAGS_default_deleted_table_reserve_seconds). "
              "NOTE : this flag make no sense for soft-delete function because the "
              "reserve_seconds has been specified by user while calling SoftDeleteTable.");
TAG_FLAG(default_deleted_table_reserve_seconds, advanced);
TAG_FLAG(default_deleted_table_reserve_seconds, runtime);

DECLARE_string(hive_metastore_uris);

DECLARE_int32(hive_metastore_notification_log_listener_catch_up_deadline_ms);

bool ValidateDeletedTableReserveSeconds()  {
  if (FLAGS_default_deleted_table_reserve_seconds > 0 &&
      !FLAGS_hive_metastore_uris.empty()) {
    LOG(ERROR) << "If enabling HMS, FLAGS_default_deleted_table_reserve_seconds "
                  "makes no sense.";
    return false;
  }
  return true;
}

GROUP_FLAG_VALIDATOR(default_deleted_table_reserve_seconds,
                     ValidateDeletedTableReserveSeconds);

DECLARE_bool(raft_prepare_replacement_before_eviction);
DECLARE_int64(tsk_rotation_seconds);
DECLARE_string(ranger_config_path);

METRIC_DEFINE_entity(table);

// CDC maintenance-loop health metrics published on the server (master) entity.
// The FunctionGauges read atomics that RunCDCStreamMaintenance() stamps at the
// end of each completed pass; the counters are incremented by the passes.
METRIC_DEFINE_counter(server, cdc_barrier_releases_total,
                      "CDC Barrier Releases Total",
                      kudu::MetricUnit::kUnits,
                      "Number of CDC retention-barrier releases this master sent "
                      "while it was the leader.",
                      kudu::MetricLevel::kInfo);
METRIC_DEFINE_counter(server, cdc_barrier_releases_deferred_total,
                      "CDC Barrier Releases Deferred Total",
                      kudu::MetricUnit::kUnits,
                      "Number of CDC barrier releases deferred by the per-run cap "
                      "(--cdc_max_barrier_releases_per_run). Rises when a mass "
                      "stream expiry engages the throttle.",
                      kudu::MetricLevel::kInfo);
METRIC_DEFINE_counter(server, cdc_tablet_checkpoint_expirations,
                      "CDC Tablet Checkpoint Expirations",
                      kudu::MetricUnit::kTablets,
                      "Number of times a (stream, tablet) checkpoint expired: its "
                      "consumer was idle for longer than the stream's expiry "
                      "(--cdc_stream_expiry_ms), so it stopped pinning the WAL and "
                      "history of the tablet. A consumer that comes back has to "
                      "bootstrap again.",
                      kudu::MetricLevel::kWarn);
METRIC_DEFINE_counter(server, cdc_tablet_checkpoint_stale_events,
                      "CDC Tablet Checkpoint Stale Events",
                      kudu::MetricUnit::kTablets,
                      "Number of times a (stream, tablet) checkpoint became stale: "
                      "it did not advance within --cdc_max_staleness_ms, so it "
                      "stopped pinning the WAL and history of the tablet.",
                      kudu::MetricLevel::kWarn);
METRIC_DEFINE_gauge_int64(server, cdc_streams_active,
                          "CDC Active Streams",
                          kudu::MetricUnit::kUnits,
                          "Number of active CDC streams, as of the last CDC "
                          "maintenance pass of the leader master.",
                          kudu::MetricLevel::kInfo);
METRIC_DEFINE_gauge_int64(server, cdc_streams_deleting,
                          "CDC Deleting Streams",
                          kudu::MetricUnit::kUnits,
                          "Number of CDC streams that are being deleted (or whose "
                          "creation was abandoned) and whose cleanup has not "
                          "finished, as of the last CDC maintenance pass.",
                          kudu::MetricLevel::kInfo);
METRIC_DEFINE_gauge_int64(server, cdc_tablet_checkpoints_expired,
                          "CDC Expired Tablet Checkpoints",
                          kudu::MetricUnit::kTablets,
                          "Number of (stream, tablet) checkpoints of active CDC "
                          "streams that are expired, as of the last CDC "
                          "maintenance pass. Their consumers have to bootstrap "
                          "again; delete the streams that are no longer used.",
                          kudu::MetricLevel::kWarn);
METRIC_DEFINE_gauge_int64(server, cdc_tablet_checkpoints_stale,
                          "CDC Stale Tablet Checkpoints",
                          kudu::MetricUnit::kTablets,
                          "Number of (stream, tablet) checkpoints of active CDC "
                          "streams that are stale but not expired, as of the last "
                          "CDC maintenance pass.",
                          kudu::MetricLevel::kWarn);
METRIC_DEFINE_gauge_int64(server, cdc_dropped_tablets_tail_lost,
                          "CDC Tail-Lost Dropped Tablets",
                          kudu::MetricUnit::kTablets,
                          "Number of (stream, tablet) pairs of active CDC streams "
                          "that read the WAL, for a tablet of a dropped range "
                          "partition that was deleted before the stream read all "
                          "of its changes, and whose consumer has not "
                          "acknowledged the loss yet, as of the last CDC "
                          "maintenance pass. See "
                          "--cdc_dropped_tablet_retention_secs.",
                          kudu::MetricLevel::kWarn);
METRIC_DEFINE_gauge_int64(server, cdc_max_checkpoint_age_micros,
                          "CDC Max Checkpoint Age",
                          kudu::MetricUnit::kMicroseconds,
                          "Across the (stream, tablet) checkpoints of all active "
                          "CDC streams, the longest time since a checkpoint last "
                          "advanced (or its consumer last reported being caught "
                          "up), as of the last CDC maintenance pass. Unlike the "
                          "lag metrics of the tablet servers, this also covers a "
                          "consumer that stopped polling. 0 if there is none.",
                          kudu::MetricLevel::kInfo);
METRIC_DEFINE_gauge_int64(server, cdc_barriered_tablet_count,
                          "CDC Barriered Tablet Count",
                          kudu::MetricUnit::kTablets,
                          "Number of tablets currently under a CDC retention barrier "
                          "as of the end of the last maintenance pass.",
                          kudu::MetricLevel::kInfo);
METRIC_DEFINE_gauge_int64(server, cdc_maintenance_last_run_micros,
                          "CDC Maintenance Last Run Micros",
                          kudu::MetricUnit::kMicroseconds,
                          "Wall-clock microseconds at which the last CDC maintenance "
                          "pass completed. 0 if the loop has never run on this master. "
                          "Alert when (now - this) exceeds a few scan intervals.",
                          kudu::MetricLevel::kInfo);
METRIC_DEFINE_gauge_int64(server, cdc_maintenance_last_run_duration_micros,
                          "CDC Maintenance Last Run Duration Micros",
                          kudu::MetricUnit::kMicroseconds,
                          "Duration in microseconds of the last completed CDC "
                          "maintenance pass.",
                          kudu::MetricLevel::kInfo);
METRIC_DEFINE_counter(server, cdc_maintenance_runs,
                      "CDC Maintenance Runs",
                      kudu::MetricUnit::kUnits,
                      "Number of completed CDC maintenance passes since master start.",
                      kudu::MetricLevel::kInfo);

using base::subtle::NoBarrier_CompareAndSwap;
using base::subtle::NoBarrier_Load;
using google::protobuf::Map;
using kudu::cfile::TypeEncodingInfo;
using kudu::consensus::ConsensusServiceProxy;
using kudu::consensus::ConsensusStatePB;
using kudu::consensus::IsRaftConfigMember;
using kudu::consensus::LeaderStepDownMode;
using kudu::consensus::LeaderStepDownRequestPB;
using kudu::consensus::LeaderStepDownResponsePB;
using kudu::consensus::RaftConfigPB;
using kudu::consensus::RaftConsensus;
using kudu::consensus::RaftPeerPB;
using kudu::consensus::ShouldStepDownLeaderForReplacement;
using kudu::consensus::StartTabletCopyRequestPB;
using kudu::consensus::kMinimumTerm;
using kudu::hms::HmsClientVerifyKuduSyncConfig;
using kudu::master::TableIdentifierPB;
using kudu::pb_util::SecureDebugString;
using kudu::pb_util::SecureShortDebugString;
using kudu::rpc::RpcContext;
using kudu::security::Cert;
using kudu::security::DataFormat;
using kudu::security::PrivateKey;
using kudu::security::TablePrivilegePB;
using kudu::security::TokenSigner;
using kudu::security::TokenSigningPrivateKey;
using kudu::security::TokenSigningPrivateKeyPB;
using kudu::security::TokenSigningPublicKeyPB;
using kudu::tablet::ReportedTabletStatsPB;
using kudu::tablet::TABLET_DATA_DELETED;
using kudu::tablet::TABLET_DATA_TOMBSTONED;
using kudu::tablet::TabletDataState;
using kudu::tablet::TabletReplica;
using kudu::tablet::TabletStatePB;
using kudu::tserver::TabletServerErrorPB;
using kudu::tserver::TabletServerFeatures;
using std::make_optional;
using std::nullopt;
using std::optional;
using std::pair;
using std::set;
using std::shared_lock;
using std::shared_ptr;
using std::string;
using std::unique_ptr;
using std::unordered_map;
using std::unordered_set;
using std::vector;
using strings::Substitute;

namespace {

bool ValidateTableWriteLimitRatio(const char* flagname, double value) {
  if (value > 1.0) {
    LOG(ERROR) << Substitute("$0 must be less than or equal to 1.0, value $1 is invalid.",
                             flagname, value);
    return false;
  }
  if (value < 0) {
    LOG(ERROR) << Substitute("$0 must be greater than 0, value $1 is invalid",
                               flagname, value);
  }
  return true;
}
DEFINE_validator(table_write_limit_ratio, &ValidateTableWriteLimitRatio);

bool ValidateTableLimit(const char* flag, int64_t limit) {
  if (limit != -1 && limit < 0) {
     LOG(ERROR) << Substitute("$0 must be greater than or equal to -1, "
                              "$1 is invalid", flag, limit);
     return false;
  }
  return true;
}
DEFINE_validator(table_disk_size_limit, &ValidateTableLimit);
DEFINE_validator(table_row_count_limit, &ValidateTableLimit);

bool ValidateMinNumReplicas(const char* flagname, int value) {
  if (value < 1) {
    LOG(ERROR) << Substitute(
        "$0: invalid value for flag $1; must be at least 1", value, flagname);
    return false;
  }
  return true;
}
DEFINE_validator(min_num_replicas, &ValidateMinNumReplicas);

// Validate that if the auto-rebalancing is enabled, the cluster uses the 3-4-3
// replication scheme: the --raft_prepare_replacement_before_eviction flag
// must be set to 'true'.
bool Validate343SchemeEnabledForAutoRebalancing()  {
  if (FLAGS_auto_rebalancing_enabled &&
      !FLAGS_raft_prepare_replacement_before_eviction) {
    LOG(ERROR) << "if enabling auto-rebalancing, Kudu must be configured "
                  "with --raft_prepare_replacement_before_eviction";
    return false;
  }
  return true;
}
GROUP_FLAG_VALIDATOR(auto_rebalancing_flags,
                     Validate343SchemeEnabledForAutoRebalancing);

// Check for the replication factor flags' sanity.
bool ValidateReplicationFactorFlags()  {
  if (FLAGS_min_num_replicas > FLAGS_max_num_replicas) {
    LOG(ERROR) << Substitute(
        "--min_num_replicas ($0) must not be greater than "
        "--max_num_replicas ($1)",
        FLAGS_min_num_replicas, FLAGS_max_num_replicas);
    return false;
  }
  if (FLAGS_default_num_replicas > FLAGS_max_num_replicas) {
    LOG(ERROR) << Substitute(
        "--default_num_replicas ($0) must not be greater than "
        "--max_num_replicas ($1)",
        FLAGS_default_num_replicas, FLAGS_max_num_replicas);
    return false;
  }
  if (FLAGS_default_num_replicas % 2 == 0 &&
      !FLAGS_allow_unsafe_replication_factor) {
    LOG(ERROR) << Substitute(
        "--default_num_replicas ($0) must not be an even number since "
        "--allow_unsafe_replication_factor is not set",
        FLAGS_max_num_replicas);
    return false;
  }
  if (FLAGS_min_num_replicas % 2 == 0 &&
      !FLAGS_allow_unsafe_replication_factor) {
    LOG(ERROR) << Substitute(
        "--min_num_replicas ($0) must not be an even number since "
        "--allow_unsafe_replication_factor is not set",
        FLAGS_min_num_replicas);
    return false;
  }
  if (FLAGS_max_num_replicas % 2 == 0 &&
      !FLAGS_allow_unsafe_replication_factor) {
    LOG(ERROR) << Substitute(
        "--max_num_replicas ($0) must not be an even number since "
        "--allow_unsafe_replication_factor is not set",
        FLAGS_max_num_replicas);
    return false;
  }
  return true;
}
GROUP_FLAG_VALIDATOR(replication_factor_flags,
                     ValidateReplicationFactorFlags);

// The max-staleness guard runs in the periodic CDC maintenance scan, so it
// cannot react faster than one scan interval; a threshold below the interval
// would be meaningless (and, near zero, could release barriers spuriously).
bool ValidateCdcMaxStaleness() {
  if (FLAGS_cdc_max_staleness_ms != 0 &&
      FLAGS_cdc_max_staleness_ms <= FLAGS_cdc_bg_scan_interval_ms) {
    LOG(ERROR) << Substitute(
        "--cdc_max_staleness_ms ($0) must be greater than "
        "--cdc_bg_scan_interval_ms ($1) when non-zero",
        FLAGS_cdc_max_staleness_ms, FLAGS_cdc_bg_scan_interval_ms);
    return false;
  }
  return true;
}
GROUP_FLAG_VALIDATOR(cdc_max_staleness_flags, ValidateCdcMaxStaleness);

template <typename T>
bool ValidatePositive(const char* name, T value) {
  if (value > 0) {
    return true;
  }
  LOG(ERROR) << "--" << name << " must be positive; got " << value;
  return false;
}

template <typename T>
bool ValidateNonNegative(const char* name, T value) {
  if (value >= 0) {
    return true;
  }
  LOG(ERROR) << "--" << name << " must not be negative; got " << value;
  return false;
}
} // anonymous namespace

DEFINE_validator(cdc_bg_scan_interval_ms, &ValidatePositive<int32_t>);
DEFINE_validator(cdc_barrier_refresh_interval_ms, &ValidateNonNegative<int32_t>);
DEFINE_validator(cdc_stream_expiry_ms, &ValidateNonNegative<int64_t>);
DEFINE_validator(cdc_max_staleness_ms, &ValidateNonNegative<int64_t>);
DEFINE_validator(cdc_max_barrier_releases_per_run, &ValidateNonNegative<int32_t>);
DEFINE_validator(cdc_ephemeral_stream_expiry_ms, &ValidateNonNegative<int64_t>);
DEFINE_validator(cdc_dropped_tablet_retention_secs, &ValidateNonNegative<int32_t>);
DEFINE_validator(cdc_max_streams, &ValidateNonNegative<int32_t>);
DEFINE_validator(cdc_max_streams_per_table, &ValidateNonNegative<int32_t>);

namespace kudu {
namespace master {

constexpr const char* const TC_REPORTED_TABLETS = "reported_tablets";

////////////////////////////////////////////////////////////
// Table Loader
////////////////////////////////////////////////////////////

class TableLoader : public TableVisitor {
 public:
  explicit TableLoader(CatalogManager *catalog_manager)
    : catalog_manager_(catalog_manager) {
  }

  Status VisitTable(const string& table_id,
                    const SysTablesEntryPB& metadata) override {
    CHECK(!ContainsKey(catalog_manager_->table_ids_map_, table_id))
          << "Table already exists: " << table_id;

    // Set up the table info.
    scoped_refptr<TableInfo> table = new TableInfo(table_id);
    TableMetadataLock l(table.get(), LockMode::WRITE);
    l.mutable_data()->pb.CopyFrom(metadata);

    // Add the tablet to the IDs map and to the name map (if the table is not deleted).
    bool is_deleted = l.mutable_data()->is_deleted();
    catalog_manager_->table_ids_map_[table->id()] = table;
    if (!is_deleted) {
      auto* existing = InsertOrReturnExisting(&catalog_manager_->normalized_table_names_map_,
                                              CatalogManager::NormalizeTableName(l.data().name()),
                                              table);
      if (existing) {
        // Return an HMS-specific error message, since this error currently only
        // occurs when the HMS is enabled.
        return Status::IllegalState(
            "when the Hive Metastore integration is enabled, Kudu table names must not differ "
            "only by case; restart the master(s) with the Hive Metastore integration disabled and "
            "rename one of the conflicting tables",
            Substitute("$0 or $1 [id=$2]", (*existing)->ToString(), l.data().name(), table_id));
      }
    }
    // If the table is soft-deleted, add it into the soft-deleted map.
    bool is_soft_deleted = l.mutable_data()->is_soft_deleted();
    if (is_soft_deleted) {
      auto* existing = InsertOrReturnExisting(&catalog_manager_->soft_deleted_table_names_map_,
                                              CatalogManager::NormalizeTableName(l.data().name()),
                                              table);
      if (existing) {
        return Status::IllegalState(
            "when the Hive Metastore integration is enabled, Kudu soft-deleted table names must "
            "not differ only by case; restart the master(s) with the Hive Metastore integration "
            "disabled and rename one of the conflicting tables",
            Substitute("$0 or $1 [id=$2]", (*existing)->ToString(), l.data().name(), table_id));
      }
    }
    l.Commit();

    if (!is_deleted) {
      // It's unnecessary to register metrics for the deleted tables.
      table->RegisterMetrics(catalog_manager_->master_->metric_registry(),
          CatalogManager::NormalizeTableName(metadata.name()));

      // Update table's schema related metrics after being loaded.
      table->UpdateSchemaMetrics();

      LOG(INFO) << Substitute("Loaded metadata for table $0", table->ToString());
    }
    VLOG(2) << Substitute("Metadata for table $0: $1",
                          table->ToString(), SecureShortDebugString(metadata));
    return Status::OK();
  }

 private:
  CatalogManager *catalog_manager_;

  DISALLOW_COPY_AND_ASSIGN(TableLoader);
};

////////////////////////////////////////////////////////////
// TSK (Token Signing Key) Entry Loader
////////////////////////////////////////////////////////////

class TskEntryLoader : public TskEntryVisitor {
 public:
  TskEntryLoader()
      : entry_expiration_seconds_(WallTime_Now()) {
  }

  Status Visit(const string& entry_id,
               const SysTskEntryPB& metadata) override {
    TokenSigningPrivateKeyPB tsk(metadata.tsk());
    CHECK(tsk.has_key_seq_num());
    CHECK(tsk.has_expire_unix_epoch_seconds());
    CHECK(tsk.has_rsa_key_der());

    if (tsk.expire_unix_epoch_seconds() <= entry_expiration_seconds_) {
      expired_entry_ids_.insert(entry_id);
    }

    // Expired entries are useful as well: they are needed for correct tracking
    // of TSK sequence numbers.
    entries_.emplace_back(std::move(tsk));
    return Status::OK();
  }

  const vector<TokenSigningPrivateKeyPB>& entries() const {
    return entries_;
  }

  const set<string>& expired_entry_ids() const {
    return expired_entry_ids_;
  }

 private:
  const int64_t entry_expiration_seconds_;
  vector<TokenSigningPrivateKeyPB> entries_;
  set<string> expired_entry_ids_;

  DISALLOW_COPY_AND_ASSIGN(TskEntryLoader);
};

////////////////////////////////////////////////////////////
// Background Tasks
////////////////////////////////////////////////////////////

class CatalogManagerBgTasks {
 public:
  explicit CatalogManagerBgTasks(CatalogManager *catalog_manager)
    : closing_(false),
      pending_updates_(false),
      cond_(&lock_),
      thread_(nullptr),
      catalog_manager_(catalog_manager) {
  }

  ~CatalogManagerBgTasks() {}

  Status Init();
  void Shutdown();

  void Wake() {
    std::lock_guard lock(lock_);
    pending_updates_ = true;
    cond_.Broadcast();
  }

  void Wait(int msec) {
    std::lock_guard lock(lock_);
    if (closing_) return;
    if (!pending_updates_) {
      cond_.WaitFor(MonoDelta::FromMilliseconds(msec));
    }
    pending_updates_ = false;
  }

 private:
  void Run();

  Atomic32 closing_;
  bool pending_updates_;
  mutable Mutex lock_;
  ConditionVariable cond_;
  scoped_refptr<kudu::Thread> thread_;
  CatalogManager *catalog_manager_;
};

Status CatalogManagerBgTasks::Init() {
  RETURN_NOT_OK(kudu::Thread::Create("catalog manager", "bgtasks",
                                     [this]() { this->Run(); }, &thread_));
  return Status::OK();
}

void CatalogManagerBgTasks::Shutdown() {
  if (Acquire_CompareAndSwap(&closing_, false, true) != false) {
    VLOG(2) << "CatalogManagerBgTasks already shut down";
    return;
  }

  Wake();
  if (thread_ != nullptr) {
    CHECK_OK(ThreadJoiner(thread_.get()).Join());
  }
}

void CatalogManagerBgTasks::Run() {
  MonoTime last_tspk_run;
  MonoTime last_cdc_run;
  while (!NoBarrier_Load(&closing_)) {
    {
      CatalogManager::ScopedLeaderSharedLock l(catalog_manager_);
      if (!l.catalog_status().ok()) {
        if (l.catalog_status().IsServiceUnavailable()) {
          LOG(INFO) << "Waiting for catalog manager background task thread to start: "
                    << l.catalog_status().ToString();
        } else {
          LOG(WARNING) << "Catalog manager background task thread going to sleep: "
                       << l.catalog_status().ToString();
        }
      } else if (l.leader_status().ok()) {
        // Get list of tablets not yet running.
        vector<scoped_refptr<TabletInfo>> to_process;
        catalog_manager_->ExtractTabletsToProcess(&to_process);

        if (!to_process.empty()) {
          // Transition tablet assignment state from preparing to creating, send
          // and schedule creation / deletion RPC messages, etc.
          Status s = catalog_manager_->ProcessPendingAssignments(to_process);
          if (!s.ok()) {
            // If there is an error (e.g., we are not the leader) abort this task
            // and wait until we're woken up again.
            //
            // TODO(unknown): Add tests for this in the revision that makes
            // create/alter fault tolerant.
            LOG(ERROR) << "Error processing pending assignments: " << s.ToString();
          }
        }

        if (FLAGS_enable_metadata_cleanup_for_deleted_tables_and_tablets) {
          vector<scoped_refptr<TableInfo>> deleted_tables;
          vector<scoped_refptr<TabletInfo>> deleted_tablets;
          catalog_manager_->ExtractDeletedTablesAndTablets(&deleted_tables, &deleted_tablets);
          Status s = Status::OK();
          // Clean up metadata for deleted tablets first and then clean up metadata for deleted
          // tables. This is the reverse of the order in which we load them. So for any remaining
          // tablet, the metadata of the table to which it belongs must exist.
          const time_t now = time(nullptr);
          if (!deleted_tablets.empty()) {
            s = catalog_manager_->ProcessDeletedTablets(deleted_tablets, now);
          }
          if (s.ok() && !deleted_tables.empty()) {
            s = catalog_manager_->ProcessDeletedTables(deleted_tables, now);
          }
          if (!s.ok()) {
            LOG(ERROR) << "Error processing tables/tablets deletions: " << s.ToString();
          }
        }

        // If this is the leader master, check if it's time to generate
        // and store a new TSK (Token Signing Key).
        Status s = catalog_manager_->TryGenerateNewTskUnlocked();
        if (!s.ok()) {
          const TokenSigner* signer = catalog_manager_->master_->token_signer();
          const string err_msg = "failed to refresh TSK: " + s.ToString() + ": ";
          if (l.has_term_changed()) {
            LOG(INFO) << err_msg
                      << "ignoring the error since not the leader anymore";
          } else if (signer->IsCurrentKeyValid()) {
            LOG(WARNING) << err_msg << "will try again next cycle";
          } else {
            // The TokenSigner ended up with no valid key to use. If the catalog
            // manager is still the leader, it would not be able to create valid
            // authn token signatures. It's not clear how to properly resolve
            // this situation and keep the process running. To avoid possible
            // inconsistency, let's crash the process.
            //
            // NOTE: This can only happen in a multi-master Kudu cluster. In
            //       that case, after this particular master crashes, another
            //       master will take over as leader.
            LOG(FATAL) << err_msg;
          }
        }

        // Periodically recompute and push CDC WAL retention barriers to all
        // replicas of CDC-enabled tablets.
        const MonoTime now = MonoTime::Now();
        if (!last_cdc_run.Initialized() ||
            (now - last_cdc_run).ToMilliseconds() >= FLAGS_cdc_bg_scan_interval_ms) {
          last_cdc_run = now;
          catalog_manager_->RunCDCStreamMaintenance();
        }
      } else if (l.owns_lock()) {
        // This is the case of a follower catalog manager running as a part
        // of master process. To be able to authenticate connecting clients
        // using their authn tokens, a follower master needs:
        //  * CA-signed server certificate to authenticate itself to a
        //    connecting client (otherwise the client wont try to use its token)
        //  * public parts of active TSK keys to verify token signature
        Status s = catalog_manager_->PrepareFollower(&last_tspk_run);
        if (!s.ok()) {
          LOG(WARNING) << s.ToString()
                       << ": failed to prepare follower catalog manager, will retry";
        }
      }
    }
    // Wait for a notification or a timeout expiration.
    //  - CreateTable will call Wake() to notify about the tablets to add
    //  - HandleReportedTablet/ProcessPendingAssignments will call WakeIfHasPendingUpdates()
    //    to notify about tablets creation.
    Wait(FLAGS_catalog_manager_bg_task_wait_ms);
  }
  VLOG(1) << "Catalog manager background task thread shutting down";
}

////////////////////////////////////////////////////////////
// CatalogManager
////////////////////////////////////////////////////////////

namespace {

string RequestorString(RpcContext* rpc) {
  if (rpc) {
    return rpc->requestor_string();
  } else {
    return "internal request";
  }
}

// If 's' is not OK, fills in the RPC response with the error and provided code. Returns 's'.
template<typename RespClass>
Status SetupError(Status s, RespClass* resp, MasterErrorPB::Code code) {
  if (PREDICT_FALSE(!s.ok())) {
    StatusToPB(s, resp->mutable_error()->mutable_status());
    resp->mutable_error()->set_code(code);
  }
  return s;
}

// If 's' indicates that the node is no longer the leader, setup
// Service::UnavailableError as the error, set NOT_THE_LEADER as the
// error code and return true.
template<class RespClass>
void CheckIfNoLongerLeaderAndSetupError(const Status& s, RespClass* resp) {
  // TODO (KUDU-591): This is a bit of a hack, as right now
  // there's no way to propagate why a write to a consensus configuration has
  // failed. However, since we use Status::IllegalState()/IsAborted() to
  // indicate the situation where a write was issued on a node
  // that is no longer the leader, this suffices until we
  // distinguish this cause of write failure more explicitly.
  if (s.IsIllegalState() || s.IsAborted()) {
    ignore_result(SetupError(Status::ServiceUnavailable(
          "operation requested can only be executed on a leader master, "
          "but this master is no longer the leader", s.ToString()),
        resp, MasterErrorPB::NOT_THE_LEADER));
  }
}

template<class RespClass>
Status CheckIfTableDeletedOrNotRunning(TableMetadataLock* lock, RespClass* resp) {
  if (lock->data().is_deleted()) {
    return SetupError(Status::NotFound(
          Substitute("table $0 was deleted", lock->data().name()),
          lock->data().pb.state_msg()),
        resp, MasterErrorPB::TABLE_NOT_FOUND);
  }
  if (!lock->data().is_running()) {
    return SetupError(Status::ServiceUnavailable(
          Substitute("table $0 is not running", lock->data().name())),
        resp, MasterErrorPB::TABLE_NOT_FOUND);
  }
  return Status::OK();
}

// Propagate the 'read_default' to the 'write_default' in 'col',
// and check that the client didn't specify an invalid combination of the two fields.
Status ProcessColumnPBDefaults(ColumnSchemaPB* col) {
  if (col->has_read_default_value() && !col->has_write_default_value()) {
    // We expect clients to send just the 'read_default_value' field.
    col->set_write_default_value(col->read_default_value());
  } else if (col->has_read_default_value() && col->has_write_default_value()) {
    // C++ client 1.0 and earlier sends the default in both PB fields.
    // Check that the defaults match (we never provided an API that would
    // let them be set to different values)
    if (col->read_default_value() != col->write_default_value()) {
      return Status::InvalidArgument(Substitute(
          "column '$0' has mismatched read/write defaults", col->name()));
    }
  } else if (!col->has_read_default_value() && col->has_write_default_value()) {
    // We don't expect any client to send us this, but better cover our
    // bases.
    return Status::InvalidArgument(Substitute(
        "column '$0' has write_default field set but no read_default", col->name()));
  }
  return Status::OK();
}

} // anonymous namespace

CatalogManager::CatalogManager(Master* master)
    : master_(master),
      rng_(GetRandomSeed32()),
      state_(kConstructed),
      leader_ready_term_(-1),
      hms_notification_log_event_id_(-1),
      leader_lock_(RWMutex::Priority::PREFER_WRITING),
      ipki_private_key_password_(""),
      tsk_private_key_password_(""),
      is_joining_existing_cluster_(false) {
  if (RangerAuthzProvider::IsEnabled()) {
    authz_provider_.reset(new RangerAuthzProvider(master_->fs_manager()->GetEnv(),
                                                  master_->metric_entity()));
  } else {
    authz_provider_.reset(new DefaultAuthzProvider);
  }
  CHECK_OK(ThreadPoolBuilder("leader-initialization")
           // Presently, this thread pool must contain only a single thread
           // (to correctly serialize invocations of ElectedAsLeaderCb upon
           // closely timed consecutive elections).
           .set_max_threads(1)
           .Build(&leader_election_pool_));
  ResetTableLocationsCache();
}

CatalogManager::~CatalogManager() {
  Shutdown();
}

Status CatalogManager::SetJoiningCluster(bool joining_existing_cluster) {
  // Shutdown the Catalog Manager to avoid propagating incorrect state of the system catalog
  // table as the table will be replaced via AddMaster() anyway. See KUDU-3762.
  // Before shutting down, ensure we are setting the flag from false to true before shutting down
  // the catalog manager.
  if (!is_joining_existing_cluster_ && joining_existing_cluster) {
    if (PREDICT_FALSE(!this->IsInitialized())) {
      return(Status::ServiceUnavailable(
            Substitute("Catalog manager is not initialized.")));
    }
    if (PREDICT_FALSE(this->state_ != kRunning)) {
      return(Status::ServiceUnavailable(
            Substitute("Catalog manager is not running.")));
    }
    LOG(INFO) << "Shutting down the Catalog Manager";
    this->Shutdown();
  }
  is_joining_existing_cluster_ = joining_existing_cluster;
  return Status::OK();
}

bool CatalogManager::IsJoiningCluster() const {
  return is_joining_existing_cluster_;
}
Status CatalogManager::Init(bool is_first_run) {
  {
    std::lock_guard l(state_lock_);
    CHECK_EQ(kConstructed, state_);
    state_ = kStarting;
  }

  RETURN_NOT_OK_PREPEND(InitSysCatalogAsync(is_first_run),
                        "Failed to initialize sys tables async");

  // WaitUntilRunning() must run outside of the lock as to prevent
  // deadlock. This is safe as WaitUntilRunning waits for another
  // thread to finish its work and doesn't itself depend on any state
  // within CatalogManager.

  RETURN_NOT_OK_PREPEND(sys_catalog_->WaitUntilRunning(),
                        "Failed waiting for the catalog tablet to run");

  unique_ptr<AutoRebalancerTask> task(
      new AutoRebalancerTask(this, master_->ts_manager(), master_->metric_entity()));
  RETURN_NOT_OK_PREPEND(task->Init(), "failed to initialize auto-rebalancing task");
  auto_rebalancer_ = std::move(task);

  // Leader rebalancer depends on a good replicas balance, that means we'd better enable
  // auto_rebalancing. If auto-rebalancing is disabled and leader rebalancing is enabled,
  // the algorithm can work, but the effect of leader rebalancing is limited, kudu
  // cluster cannot reach the best balanced effect.
  //
  // The algorithm can work even if auto-rebalancing is disabled, because it tries to keep
  // a propotion of leaders/followers (1 : replication_refactor - 1) for every tserver'
  // every table.

  unique_ptr<AutoLeaderRebalancerTask> leader_task(
      new AutoLeaderRebalancerTask(this, master_->ts_manager(), master_->metric_entity()));
  RETURN_NOT_OK_PREPEND(leader_task->Init(),
                        "failed thie initialize auto-leader-rebalancing task");
  auto_leader_rebalancer_ = std::move(leader_task);

  vector<HostPort> master_addresses;
  RETURN_NOT_OK(master_->GetMasterHostPorts(&master_addresses));
  if (hms::HmsCatalog::IsEnabled()) {
    string master_addresses_str = JoinMapped(
      master_addresses,
      [] (const HostPort& hostport) {
        return Substitute("$0:$1", hostport.host(), hostport.port());
      },
      ",");

    // The leader_lock_ isn't really intended for this (it's for serializing
    // new leadership initialization against regular catalog manager operations)
    // but we need to use something to protect this hms_catalog_ write vis a vis
    // the read in PrepareForLeadershipTask(), and that read is performed while
    // holding leader_lock_, so this is the path of least resistance.
    std::lock_guard leader_lock_guard(leader_lock_);

    hms_catalog_.reset(new hms::HmsCatalog(std::move(master_addresses_str)));
    RETURN_NOT_OK_PREPEND(hms_catalog_->Start(HmsClientVerifyKuduSyncConfig::VERIFY),
                          "failed to start Hive Metastore catalog");

    hms_notification_log_listener_.reset(new HmsNotificationLogListenerTask(this));
    RETURN_NOT_OK_PREPEND(hms_notification_log_listener_->Init(),
        "failed to initialize Hive Metastore notification log listener task");
  }

  RETURN_NOT_OK_PREPEND(authz_provider_->Start(), "failed to start Authz Provider");

  background_tasks_.reset(new CatalogManagerBgTasks(this));
  RETURN_NOT_OK_PREPEND(background_tasks_->Init(),
                        "Failed to initialize catalog manager background tasks");

  // Register CDC maintenance-loop health metrics on the server entity.
  // FunctionGauges read the existing atomics; AutoDetach ensures callbacks
  // cannot fire after 'this' is destroyed (cdc_metric_detacher_ is the last
  // member, so it is destructed first).
  const scoped_refptr<MetricEntity>& me = master_->metric_entity();
  cdc_barrier_releases_total_metric_ = METRIC_cdc_barrier_releases_total.Instantiate(me);
  cdc_barrier_releases_deferred_total_metric_ =
      METRIC_cdc_barrier_releases_deferred_total.Instantiate(me);
  cdc_tablet_checkpoint_expirations_metric_ =
      METRIC_cdc_tablet_checkpoint_expirations.Instantiate(me);
  cdc_tablet_checkpoint_stale_events_metric_ =
      METRIC_cdc_tablet_checkpoint_stale_events.Instantiate(me);
  METRIC_cdc_streams_active.InstantiateFunctionGauge(
      me, [this]() { return cdc_streams_active_.load(); })
      ->AutoDetach(&cdc_metric_detacher_);
  METRIC_cdc_streams_deleting.InstantiateFunctionGauge(
      me, [this]() { return cdc_streams_deleting_.load(); })
      ->AutoDetach(&cdc_metric_detacher_);
  METRIC_cdc_tablet_checkpoints_expired.InstantiateFunctionGauge(
      me, [this]() { return cdc_tablet_checkpoints_expired_.load(); })
      ->AutoDetach(&cdc_metric_detacher_);
  METRIC_cdc_tablet_checkpoints_stale.InstantiateFunctionGauge(
      me, [this]() { return cdc_tablet_checkpoints_stale_.load(); })
      ->AutoDetach(&cdc_metric_detacher_);
  METRIC_cdc_max_checkpoint_age_micros.InstantiateFunctionGauge(
      me, [this]() { return cdc_max_checkpoint_age_micros_.load(); })
      ->AutoDetach(&cdc_metric_detacher_);
  METRIC_cdc_dropped_tablets_tail_lost.InstantiateFunctionGauge(
      me, [this]() { return cdc_dropped_tablets_tail_lost_.load(); })
      ->AutoDetach(&cdc_metric_detacher_);
  METRIC_cdc_barriered_tablet_count.InstantiateFunctionGauge(
      me, [this]() { return this->cdc_barriered_tablet_count(); })
      ->AutoDetach(&cdc_metric_detacher_);
  METRIC_cdc_maintenance_last_run_micros.InstantiateFunctionGauge(
      me, [this]() { return cdc_maintenance_last_run_micros_.load(); })
      ->AutoDetach(&cdc_metric_detacher_);
  METRIC_cdc_maintenance_last_run_duration_micros.InstantiateFunctionGauge(
      me, [this]() { return cdc_maintenance_last_run_duration_micros_.load(); })
      ->AutoDetach(&cdc_metric_detacher_);
  cdc_maintenance_runs_ = METRIC_cdc_maintenance_runs.Instantiate(me);

  {
    std::lock_guard l(state_lock_);
    CHECK_EQ(kStarting, state_);
    state_ = kRunning;
  }

  return Status::OK();
}

Status CatalogManager::ElectedAsLeaderCb() {
  return leader_election_pool_->Submit([this]() { this->PrepareForLeadershipTask(); });
}

Status CatalogManager::WaitUntilCaughtUpAsLeader(const MonoDelta& timeout) {
  ConsensusStatePB cstate;
  RETURN_NOT_OK(sys_catalog_->tablet_replica()->consensus()->ConsensusState(&cstate));
  const string& uuid = master_->fs_manager()->uuid();
  if (cstate.leader_uuid() != uuid) {
    return Status::IllegalState(
        Substitute("Node $0 not leader. Raft Consensus state: $1",
                    uuid, SecureShortDebugString(cstate)));
  }

  // Wait for all ops to be committed.
  RETURN_NOT_OK(sys_catalog_->tablet_replica()->op_tracker()->WaitForAllToFinish(timeout));
  return Status::OK();
}

Status CatalogManager::InitClusterId() {
  leader_lock_.AssertAcquiredForWriting();

  string cluster_id;
  Status s = LoadClusterId(&cluster_id);
  if (s.IsNotFound()) {
    // Status::NotFound is returned if no cluster ID record is
    // found in the system catalog table. It can happen on the very first run
    // of a Kudu cluster or on upgrade from an older version that did not have
    // cluster IDs. If so, it's necessary to create and persist
    // a new cluster ID record which, if persisted, will be used for this and next runs.

    // Generate new cluster ID.
    cluster_id = GenerateId();

    // If the leadership was lost, writing into the system table fails.
    s = StoreClusterId(cluster_id);
  }

  // Once the cluster ID is loaded or stored, store it in a variable for
  // fast lookup.
  if (s.ok()) {
    std::lock_guard l(cluster_id_lock_);
    cluster_id_ = cluster_id;
  }

  return s;
}

Status CatalogManager::InitCertAuthority() {
  leader_lock_.AssertAcquiredForWriting();

  unique_ptr<PrivateKey> key;
  unique_ptr<Cert> cert;
  const Status s = LoadCertAuthorityInfo(&key, &cert);
  if (s.ok()) {
    return InitCertAuthorityWith(std::move(key), std::move(cert));
  }
  if (s.IsNotFound()) {
    // Status::NotFound is returned if no IPKI certificate authority record is
    // found in the system catalog table. It can happen on the very first run
    // of a secured Kudu cluster. If so, it's necessary to create and persist
    // a new CA record which, if persisted, will be used for this and next runs.
    //
    // The subtlety here is that first it's necessary to store the newly
    // generated IPKI CA information (the private key and the certificate) into
    // the system table and only after that initialize the master certificate
    // authority. This protects against a leadership change between the
    // generation and the usage of the newly generated IPKI CA information
    // by the master.
    //
    // An example of such 'leadership change in the middle' scenario:
    //
    // 1. The catalog manager starts generating Kudu  IPKI CA private key and
    //    corresponding certificate. This takes some time since generating
    //    a cryptographically strong private key requires many CPU cycles.
    //
    // 2. While the catalog manager is busy with generating the CA info, a new
    //    election happens in the background and the catalog manager loses its
    //    leadership role.
    //
    // 3. The catalog manager tries to write the newly generated information
    //    into the system table. There are two possible cases at the time when
    //    applying the write operation:
    //
    //      a. The catalog manager is not the system tablet's leader.
    //
    //      b. The catalog manager is the system tablet's leader.
    //         It regained its leadership role by the time the write operation
    //         is applied. That can happen if another election occurs before
    //         the write operation is applied.
    //
    // 4. Essentially, the following responses are possible for the write
    //    operation, enumerated in accordance with 3.{a,b} items above:
    //
    //      a. A failure happens and corresponding error message is logged;
    //         the failure is ignored.
    //
    //      b. In the case when the catalog manager becomes the leader again,
    //         there are two possible outcomes for the write operation:
    //
    //           i.  Success. The master completes the initialization process
    //               and proceeds to serve client requests.
    //
    //           ii. Failure. This is when the former in-the-middle leader has
    //               succeeded in writing its CA info into the system table.
    //               That could happen if the former in-the-middle leader was
    //               very fast because there were plenty of CPU resources
    //               available for CA info generation. Since the CA info record
    //               has pre-defined identifier, it's impossible to have more
    //               than one CA info record in the system table. This is due to
    //               the {record_id, record_type} uniqueness constraint.
    //
    // In case of the write operation's success (4.b.i), it's safe to proceed
    // with loading the persisted CA information into the CertAuthority run-time
    // object.
    //
    // In case of the write operation's failure (4.a, 4.b.ii), the generated
    // CA information is no longer relevant and can be safely discarded. The
    // crucial point is to not initialize the CertAuthority with non-persisted
    // information. Otherwise that information could get into the run-time
    // structures of some system components, cutting them off from communicating
    // with the rest of the system which uses the genuine CA information.
    //
    // Once the CA information is persisted in the system table, a catalog
    // manager reads and loads it into the CertAuthority every time it becomes
    // an elected leader.
    unique_ptr<PrivateKey> key(new PrivateKey);
    unique_ptr<Cert> cert(new Cert);

    // Generate new private key and corresponding CA certificate.
    RETURN_NOT_OK(MasterCertAuthority::Generate(key.get(), cert.get()));
    // If the leadership was lost, writing into the system table fails.
    RETURN_NOT_OK(StoreCertAuthorityInfo(*key, *cert));
    // Once the CA information is persisted, it's necessary to initialize
    // the certificate authority sub-component with it. The leader master
    // should not run without a CA certificate.
    return InitCertAuthorityWith(std::move(key), std::move(cert));
  }
  // If a cluster existed before KUDU-3448, or the
  // --ipki_private_key_password_cmd was not set on a cluster, the IPKI private
  // key is stored in cleartext. In this case, if the administrator adds this
  // flag to the existing cluster, we need to read the cleartext private key,
  // encrypt it, and overwrite the cleartext key with the encrypted version.
  if (s.IsRuntimeError() && !ipki_private_key_password_.empty()) {
    RETURN_NOT_OK(LoadAndEncryptCertAuthorityInfo(&key, &cert));
    return InitCertAuthorityWith(std::move(key), std::move(cert));
  }

  return s;
}

// Initialize the master's certificate authority component with the specified
// private key and certificate.
Status CatalogManager::InitCertAuthorityWith(
    unique_ptr<PrivateKey> key, unique_ptr<Cert> cert) {

  leader_lock_.AssertAcquired();

  auto* ca = master_->cert_authority();
  RETURN_NOT_OK_PREPEND(ca->Init(std::move(key), std::move(cert)),
                        "could not init master CA");
  auto* tls = master_->mutable_tls_context();
  RETURN_NOT_OK_PREPEND(tls->AddTrustedCertificate(ca->ca_cert()),
                        "could not trust master CA cert");
  // If we haven't signed our own server cert yet, do so.
  optional<security::CertSignRequest> csr = tls->GetCsrIfNecessary();
  if (csr) {
    Cert cert;
    RETURN_NOT_OK_PREPEND(ca->SignServerCSR(*csr, &cert),
                          "couldn't sign master cert with CA cert");
    RETURN_NOT_OK_PREPEND(tls->AdoptSignedCert(cert),
                          "couldn't adopt signed master cert");
  }
  return Status::OK();
}

Status CatalogManager::LoadClusterId(string* cluster_id) {
  leader_lock_.AssertAcquired();

  SysClusterIdEntryPB entry;
  RETURN_NOT_OK(sys_catalog_->GetClusterIdEntry(&entry));
  *cluster_id = entry.cluster_id();
  LOG(INFO) << "Loaded cluster ID: " << *cluster_id;

  return Status::OK();
}

Status CatalogManager::LoadCertAuthorityInfo(unique_ptr<PrivateKey>* key,
                                             unique_ptr<Cert>* cert) {
  leader_lock_.AssertAcquired();

  MAYBE_INJECT_RANDOM_LATENCY(FLAGS_catalog_manager_inject_latency_load_ca_info_ms);

  SysCertAuthorityEntryPB info;
  RETURN_NOT_OK(sys_catalog_->GetCertAuthorityEntry(&info));

  unique_ptr<PrivateKey> ca_private_key(new PrivateKey);
  unique_ptr<Cert> ca_cert(new Cert);
  if (ipki_private_key_password_.empty()) {
    RETURN_NOT_OK(ca_private_key->FromString(
        info.private_key(), DataFormat::DER));
  } else {
    RETURN_NOT_OK_PREPEND(ca_private_key->FromEncryptedString(
          info.private_key(), DataFormat::DER,
          [&](string* password){
            *password = ipki_private_key_password_;
            return Status::OK();
          }
    ), "could not decrypt private key with the password returned by the configured command");
  }

  RETURN_NOT_OK(ca_cert->FromString(
      info.certificate(), DataFormat::DER));
  // Extra sanity check.
  RETURN_NOT_OK(ca_cert->CheckKeyMatch(*ca_private_key));

  key->swap(ca_private_key);
  cert->swap(ca_cert);

  return Status::OK();
}

Status CatalogManager::LoadAndEncryptCertAuthorityInfo(unique_ptr<PrivateKey>* key,
                                                       unique_ptr<Cert>* cert) {
  leader_lock_.AssertAcquiredForWriting();

  MAYBE_INJECT_RANDOM_LATENCY(FLAGS_catalog_manager_inject_latency_load_ca_info_ms);

  SysCertAuthorityEntryPB info;
  RETURN_NOT_OK(sys_catalog_->GetCertAuthorityEntry(&info));

  unique_ptr<PrivateKey> ca_private_key(new PrivateKey);
  unique_ptr<Cert> ca_cert(new Cert);

  RETURN_NOT_OK_PREPEND(ca_private_key->FromString(info.private_key(), DataFormat::DER),
      "could not load IPKI private key");

  LOG(INFO) << "IPKI private key was stored in cleartext, attempting to encrypt it.";

  RETURN_NOT_OK_PREPEND(ca_private_key->ToEncryptedString(
        info.mutable_private_key(), DataFormat::DER,
        [&](string* password){ *password = ipki_private_key_password_;
          return Status::OK();
        }),
      "private key was stored in cleartext, reencrypting with the provided "
      "password failed.");

  LOG(INFO) << "IPKI private key successfully encrypted.";

  RETURN_NOT_OK_PREPEND(sys_catalog_->UpdateCertAuthorityEntry(info),
                        "IPKI certificate couldn't be written to syscatalog");

  RETURN_NOT_OK(ca_cert->FromString(
      info.certificate(), DataFormat::DER));
  // Extra sanity check.
  RETURN_NOT_OK(ca_cert->CheckKeyMatch(*ca_private_key));

  key->swap(ca_private_key);
  cert->swap(ca_cert);

  return Status::OK();
}

// Store cluster ID into the system table.
Status CatalogManager::StoreClusterId(const string& cluster_id) {
  leader_lock_.AssertAcquiredForWriting();

  SysClusterIdEntryPB entry;
  entry.set_cluster_id(cluster_id);
  RETURN_NOT_OK(sys_catalog_->AddClusterIdEntry(entry));
  LOG(INFO) << "Generated new cluster ID: " << cluster_id;

  return Status::OK();
}

// Store internal Kudu CA cert authority information into the system table.
Status CatalogManager::StoreCertAuthorityInfo(const PrivateKey& key,
                                              const Cert& cert) {
  leader_lock_.AssertAcquiredForWriting();

  SysCertAuthorityEntryPB info;
  if (ipki_private_key_password_.empty()) {
    RETURN_NOT_OK(key.ToString(info.mutable_private_key(), DataFormat::DER));
  } else {
    RETURN_NOT_OK(key.ToEncryptedString(info.mutable_private_key(), DataFormat::DER,
          [&](string* password){
            *password = ipki_private_key_password_;
            return Status::OK();
          }
    ));
  }
  RETURN_NOT_OK(cert.ToString(info.mutable_certificate(), DataFormat::DER));
  RETURN_NOT_OK(sys_catalog_->AddCertAuthorityEntry(info));
  LOG(INFO) << "Generated new certificate authority record";

  return Status::OK();
}

Status CatalogManager::InitTokenSigner() {
  leader_lock_.AssertAcquiredForWriting();

  set<string> expired_tsk_entry_ids;
  RETURN_NOT_OK(LoadTskEntries(&expired_tsk_entry_ids));
  RETURN_NOT_OK(TryGenerateNewTskUnlocked());
  if (!expired_tsk_entry_ids.empty()) {
    return DeleteTskEntries(expired_tsk_entry_ids);
  }
  return Status::OK();
}

void CatalogManager::PrepareForLeadershipTask() {
  {
    // Hack to block this function until InitSysCatalogAsync() is finished.
    shared_lock l(lock_);
  }
  const RaftConsensus* consensus = sys_catalog_->tablet_replica()->consensus();
  const int64_t term_before_wait = consensus->CurrentTerm();
  {
    std::lock_guard l(state_lock_);
    if (leader_ready_term_ == term_before_wait) {
      // The term hasn't changed since the last time this master was the
      // leader. It's not possible for another master to be leader for the same
      // term, so there hasn't been any actual leadership change and thus
      // there's no reason to reload the on-disk metadata.
      VLOG(2) << Substitute("Term $0 hasn't changed, ignoring dirty callback",
                            term_before_wait);
      return;
    }
  }
  Status s = WaitUntilCaughtUpAsLeader(
      MonoDelta::FromMilliseconds(FLAGS_master_failover_catchup_timeout_ms));
  if (!s.ok()) {
    WARN_NOT_OK(s, "Failed waiting for node to catch up after master election");
    // TODO: Abdicate on timeout instead of crashing.
    if (s.IsTimedOut()) {
      LOG(FATAL) << "Shutting down due to unavailability of other masters after"
                 << " election. TODO: Abdicate instead.";
    }
    return;
  }

  const int64_t term = consensus->CurrentTerm();
  if (term_before_wait != term) {
    // If we got elected leader again while waiting to catch up then we will
    // get another callback to visit the tables and tablets, so bail.
    LOG(INFO) << Substitute("Term changed from $0 to $1 while waiting for "
        "master leader catchup. Not loading sys catalog metadata",
        term_before_wait, term);
    return;
  }

  {
    // This lambda returns the result of calling the 'func', checking whether
    // the error, if any, is fatal for the leader catalog. If the returned
    // status is non-OK, the caller should bail on the leadership preparation
    // task. If the error is considered fatal, LOG(FATAL) is called.
    const auto check = [this](
        std::function<Status()> func,
        const RaftConsensus& consensus,
        int64_t start_term,
        const char* op_description) {

      leader_lock_.AssertAcquiredForWriting();
      const Status s = func();
      if (s.ok()) {
        // Not an error at all.
        return s;
      }

      {
        std::lock_guard l(state_lock_);
        if (state_ == kClosing) {
          // Errors on shutdown are not considered fatal.
          LOG(INFO) << Substitute("$0 failed due to the shutdown of the catalog: $1",
                                  op_description, s.ToString());
          return s;
        }
      }

      const int64_t term = consensus.CurrentTerm();
      if (term != start_term) {
        // If the term has changed we assume the new leader catalog is about
        // to do the necessary work in its leadership preparation task.
        LOG(INFO) << Substitute("$0 failed; change in term detected: $1 vs $2: $3",
                                op_description, start_term, term, s.ToString());
        return s;
      }

      // In all other cases non-OK status is considered fatal.
      LOG(FATAL) << Substitute("$0 failed: $1", op_description, s.ToString());
      return s; // unreachable
    };

    // Block new catalog operations, and wait for existing operations to finish.
    std::lock_guard leader_lock_guard(leader_lock_);

    static const char* const kLoadMetaOpDescription =
        "Loading table and tablet metadata into memory";
    LOG(INFO) << kLoadMetaOpDescription << "...";
    LOG_SLOW_EXECUTION(WARNING, 1000, LogPrefix() + kLoadMetaOpDescription) {
      if (!check([this]() { return this->VisitTablesAndTabletsUnlocked(); },
                 *consensus, term, kLoadMetaOpDescription).ok()) {
        return;
      }
    }

    static const char* const kClustIdInitOpDescription = "Initializing Kudu cluster ID";
    LOG(INFO) << kClustIdInitOpDescription << "...";
    LOG_SLOW_EXECUTION(WARNING, 1000, LogPrefix() + kClustIdInitOpDescription) {
      if (!check([this]() { return this->InitClusterId(); },
                 *consensus, term, kClustIdInitOpDescription).ok()) {
        return;
      }
    }

    // TODO(KUDU-1920): update this once "BYO PKI" feature is supported.
    static const char* const kCaInitOpDescription =
        "Initializing Kudu internal certificate authority";
    LOG(INFO) << kCaInitOpDescription << "...";
    LOG_SLOW_EXECUTION(WARNING, 1000, LogPrefix() + kCaInitOpDescription) {
      if (!check([this]() { return this->InitCertAuthority(); },
                 *consensus, term, kCaInitOpDescription).ok()) {
        return;
      }
    }

    static const char* const kTskOpDescription = "Loading token signing keys";
    LOG(INFO) << kTskOpDescription << "...";
    LOG_SLOW_EXECUTION(WARNING, 1000, LogPrefix() + kTskOpDescription) {
      if (!check([this]() { return this->InitTokenSigner(); },
                 *consensus, term, kTskOpDescription).ok()) {
        return;
      }
    }

    static const char* const kTServerStatesDescription =
        "Initializing in-progress tserver states";
    LOG(INFO) << kTServerStatesDescription << "...";
    LOG_SLOW_EXECUTION(WARNING, 1000, LogPrefix() + kTServerStatesDescription) {
      if (!check([this]() {
            return this->master_->ts_manager()->ReloadTServerStates(this->sys_catalog_.get());
          },
          *consensus, term, kTServerStatesDescription).ok()) {
        return;
      }
    }

    // CDC barrier updates of this term outrank those of every earlier term
    // (see NextCDCBarrierSeq()).
    DCHECK_LT(term, int64_t{1} << 31);
    cdc_barrier_seq_.store(term << 32, std::memory_order_relaxed);

    // Per-tablet checkpoint rows and stream entries are independent sys-catalog
    // record types; load the checkpoints first so the map is populated before any
    // stream-driven lookups.
    static const char* const kCDCTabletCheckpointsDescription =
        "Loading CDC per-tablet checkpoints";
    LOG(INFO) << kCDCTabletCheckpointsDescription << "...";
    LOG_SLOW_EXECUTION(WARNING, 1000,
                       LogPrefix() + kCDCTabletCheckpointsDescription) {
      if (!check([this]() { return this->LoadCDCTabletCheckpoints(); },
                 *consensus, term, kCDCTabletCheckpointsDescription).ok()) {
        return;
      }
    }

    static const char* const kCDCStreamsDescription =
        "Loading CDC streams";
    LOG(INFO) << kCDCStreamsDescription << "...";
    LOG_SLOW_EXECUTION(WARNING, 1000, LogPrefix() + kCDCStreamsDescription) {
      if (!check([this]() { return this->LoadCDCStreams(); },
                 *consensus, term, kCDCStreamsDescription).ok()) {
        return;
      }
    }

    if (hms_catalog_) {
      static const char* const kNotificationLogEventIdDescription =
          "Loading latest processed Hive Metastore notification log event ID";
      LOG(INFO) << kNotificationLogEventIdDescription << "...";
      LOG_SLOW_EXECUTION(WARNING, 1000, LogPrefix() + kNotificationLogEventIdDescription) {
        if (!check([this]() { return this->InitLatestNotificationLogEventId(); },
                   *consensus, term, kNotificationLogEventIdDescription).ok()) {
          return;
        }
      }
    }

    // Reset the cache storing information on table locations.
    ResetTableLocationsCache();
  }

  // Stamp the CDC staleness grace floor before publishing leadership readiness, so
  // the first RunCDCStreamMaintenance pass on this leader already observes it (see
  // cdc_leader_ready_micros_). Ordered before leader_ready_term_ for that reason.
  cdc_leader_ready_micros_.store(GetCurrentTimeMicros(), std::memory_order_release);

  std::lock_guard l(state_lock_);
  leader_ready_term_ = term;
}

Status CatalogManager::PrepareFollowerClusterId() {
  static const char* const kDescription =
      "loading cluster ID for follower catalog manager";

  // Load the cluster ID.
  string cluster_id;
  Status s = LoadClusterId(&cluster_id);
  if (s.ok()) {
    LOG_WITH_PREFIX(INFO) << kDescription << ": success";
    // Once the cluster ID is loaded or stored, store it in a variable for
    // fast lookup.
    std::lock_guard l(cluster_id_lock_);
    cluster_id_ = cluster_id;
  } else {
    LOG_WITH_PREFIX(WARNING) << kDescription << ": " << s.ToString();
  }
  return s;
}

Status CatalogManager::PrepareFollowerCaInfo() {
  static const char* const kDescription =
      "acquiring CA information for follower catalog manager";

  // Load the CA certificate and CA private key.
  unique_ptr<PrivateKey> key;
  unique_ptr<Cert> cert;
  Status s = LoadCertAuthorityInfo(&key, &cert).AndThen([&] {
    return InitCertAuthorityWith(std::move(key), std::move(cert));
  });
  if (s.ok()) {
    LOG_WITH_PREFIX(INFO) << kDescription << ": success";
  } else {
    LOG_WITH_PREFIX(WARNING) << kDescription << ": " << s.ToString();
  }
  return s;
}

Status CatalogManager::PrepareFollowerTokenVerifier() {
  static const char* const kDescription =
      "importing token verification keys for follower catalog manager";

  // Load public parts of the existing TSKs.
  vector<TokenSigningPublicKeyPB> keys;
  const Status s = LoadTspkEntries(&keys).AndThen([&] {
    return master_->messenger()->shared_token_verifier()->ImportKeys(keys);
  });
  if (!s.ok()) {
    LOG_WITH_PREFIX(WARNING) << kDescription << ": " << s.ToString();
    return s;
  }

  if (keys.empty()) {
    // In case if no keys are found in the system table it's necessary to retry.
    // Returning non-OK will lead the upper-level logic to call this method
    // again as soon as possible.
    return Status::NotFound("no TSK found in the system table");
  }

  LOG_WITH_PREFIX(INFO) << kDescription
                        << ": success; most recent TSK sequence number "
                        << keys.back().key_seq_num();
  return Status::OK();
}

Status CatalogManager::PrepareFollower(MonoTime* last_tspk_run) {
  leader_lock_.AssertAcquiredForReading();
  // Load the cluster ID.
  if (GetClusterId().empty()) {
    RETURN_NOT_OK(PrepareFollowerClusterId());
  }
  // Load the CA certificate and CA private key.
  if (!master_->tls_context().has_signed_cert()) {
    RETURN_NOT_OK(PrepareFollowerCaInfo());
  }
  // Import keys for authn token verification. A new TSK appear every
  // tsk_rotation_seconds, so using 1/2 of that interval to avoid edge cases.
  const auto tsk_rotation_interval =
      MonoDelta::FromSeconds(FLAGS_tsk_rotation_seconds / 2.0);
  const auto now = MonoTime::Now();
  if (!last_tspk_run->Initialized() || *last_tspk_run + tsk_rotation_interval < now) {
    RETURN_NOT_OK(PrepareFollowerTokenVerifier());
    *last_tspk_run = now;
  }
  return Status::OK();
}

Status CatalogManager::VisitTablesAndTabletsUnlocked() {
  leader_lock_.AssertAcquiredForWriting();

  // This lock is held for the entirety of the function because the calls to
  // VisitTables and VisitTablets mutate global maps.
  std::lock_guard lock(lock_);

  // Abort any outstanding tasks. All TableInfos are orphaned below, so
  // it's important to end their tasks now; otherwise Shutdown() will
  // destroy master state used by these tasks.
  vector<scoped_refptr<TableInfo>> tables;
  AppendValuesFromMap(table_ids_map_, &tables);
  AbortAndWaitForAllTasks(tables);

  // Clear the existing state.
  normalized_table_names_map_.clear();
  soft_deleted_table_names_map_.clear();
  table_ids_map_.clear();
  tablet_map_.clear();

  // Visit tables and tablets, load them into memory.
  TableLoader table_loader(this);
  RETURN_NOT_OK_PREPEND(sys_catalog_->VisitTables(&table_loader),
                        "Failed while visiting tables in sys catalog");
  TabletLoader tablet_loader(this);
  RETURN_NOT_OK_PREPEND(sys_catalog_->VisitTablets(&tablet_loader),
                        "Failed while visiting tablets in sys catalog");
  return Status::OK();
}

// This method is called by tests only.
Status CatalogManager::VisitTablesAndTablets() {
  // Block new catalog operations, and wait for existing operations to finish.
  std::lock_guard leader_lock_guard(leader_lock_);
  return VisitTablesAndTabletsUnlocked();
}

Status CatalogManager::InitSysCatalogAsync(bool is_first_run) {
  std::lock_guard l(lock_);
  unique_ptr<SysCatalogTable> new_catalog(new SysCatalogTable(
      master_, [this]() { return this->ElectedAsLeaderCb(); }));
  if (is_first_run) {
    RETURN_NOT_OK(new_catalog->CreateNew(master_->fs_manager()));
  } else {
    RETURN_NOT_OK(new_catalog->Load(master_->fs_manager()));
  }
  sys_catalog_.reset(new_catalog.release());
  return Status::OK();
}

bool CatalogManager::IsInitialized() const {
  std::lock_guard l(state_lock_);
  return state_ == kRunning;
}

RaftPeerPB::Role CatalogManager::Role() const {
  shared_ptr<consensus::RaftConsensus> consensus;
  {
    std::lock_guard l(state_lock_);
    if (state_ == kRunning) {
      consensus = sys_catalog_->tablet_replica()->shared_consensus();
    }
  }
  return consensus ? consensus->role() : RaftPeerPB::UNKNOWN_ROLE;
}

RaftConsensus::RoleAndMemberType CatalogManager::GetRoleAndMemberType() const {
  return IsInitialized() ?
      sys_catalog_->tablet_replica()->shared_consensus()->GetRoleAndMemberType() :
      std::make_pair(RaftPeerPB::UNKNOWN_ROLE, RaftPeerPB::UNKNOWN_MEMBER_TYPE);
}

void CatalogManager::Shutdown() {
  {
    std::lock_guard l(state_lock_);
    if (state_ == kClosing) {
      VLOG(2) << "CatalogManager already shut down";
      return;
    }
    state_ = kClosing;
  }

  // Shutdown the Catalog Manager background thread
  if (background_tasks_) {
    background_tasks_->Shutdown();
  }

  if (authz_provider_) {
    authz_provider_->Stop();
  }

  if (hms_catalog_) {
    hms_notification_log_listener_->Shutdown();
    hms_catalog_->Stop();
  }

  if (auto_rebalancer_) {
    auto_rebalancer_->Shutdown();
  }

  if (auto_leader_rebalancer_) {
    auto_leader_rebalancer_->Shutdown();
  }

  // Mark all outstanding table tasks as aborted and wait for them to fail.
  //
  // There may be an outstanding table visitor thread modifying the table map,
  // so we must make a copy of it before we iterate. It's OK if the visitor
  // adds more entries to the map even after we finish; it won't start any new
  // tasks for those entries.
  vector<scoped_refptr<TableInfo>> copy;
  {
    shared_lock l(lock_);
    AppendValuesFromMap(table_ids_map_, &copy);
  }
  AbortAndWaitForAllTasks(copy);

  // Shutdown the underlying consensus implementation. This aborts all pending
  // operations on the system table. In case of a multi-master Kudu cluster,
  // a deadlock might happen if the consensus implementation were active during
  // further phases: shutting down the leader election pool and the system
  // catalog.
  //
  // The mechanics behind the deadlock are as follows:
  //   * The majority of the system table's peers goes down (e.g. all non-leader
  //     masters shut down).
  //   * The ElectedAsLeaderCb task issues an operation to the system
  //     table (e.g. write newly generated TSK).
  //   * The code below calls Shutdown() on the leader election pool. That
  //     call does not return because the underlying Raft indefinitely
  //     retries to get the response for the submitted operations.
  if (sys_catalog_) {
    sys_catalog_->tablet_replica()->consensus()->Shutdown();
  }

  // Wait for any outstanding ElectedAsLeaderCb tasks to finish.
  //
  // Must be done before shutting down the catalog, otherwise its TabletReplica
  // may be destroyed while still in use by the ElectedAsLeaderCb task.
  leader_election_pool_->Shutdown();

  // Shut down the underlying storage for tables and tablets.
  if (sys_catalog_) {
    sys_catalog_->Shutdown();
  }
}

namespace {

Status ValidateLengthAndUTF8(const string& id, int32_t max_length) {
  // Id should not exceed the maximum allowed length.
  if (id.length() > max_length) {
    return Status::InvalidArgument(Substitute(
        "identifier '$0' longer than maximum permitted length $1",
        id, FLAGS_max_identifier_length));
  }

  // Id should be valid UTF8.
  const char* p = id.data();
  int rem = id.size();
  while (rem > 0) {
    Rune rune = Runeerror;
    int rune_len = charntorune(&rune, p, rem);
    if (rune == Runeerror) {
      return Status::InvalidArgument("invalid UTF8 sequence");
    }
    if (rune == 0) {
      return Status::InvalidArgument("identifier must not contain null bytes");
    }
    rem -= rune_len;
    p += rune_len;
  }

  return Status::OK();
}

// Validate a table or column name to ensure that it is a valid identifier.
Status ValidateIdentifier(const string& id) {
  if (id.empty()) {
    return Status::InvalidArgument("empty string not a valid identifier");
  }

  return ValidateLengthAndUTF8(id, FLAGS_max_identifier_length);
}

// Validate a column comment.
Status ValidateColumnComment(const string& comment) {
  if (comment.empty()) {
    return Status::OK();
  }

  return ValidateLengthAndUTF8(comment, FLAGS_max_column_comment_length);
}

// Validate a table comment.
Status ValidateTableComment(const string& comment) {
  if (comment.empty()) {
    return Status::OK();
  }

  return ValidateLengthAndUTF8(comment, FLAGS_max_table_comment_length);
}

Status ValidateOwner(const string& name) {
  if (name.empty() && !FLAGS_allow_empty_owner) {
    return Status::InvalidArgument("empty string is not a valid owner");
  }

  return ValidateLengthAndUTF8(name, FLAGS_max_owner_length);
}

// Validate the client-provided schema and name.
Status ValidateClientSchema(const optional<string>& name,
                            const optional<string>& owner,
                            const optional<string>& comment,
                            const Schema& schema) {
  if (name) {
    RETURN_NOT_OK_PREPEND(ValidateIdentifier(*name), "invalid table name");
  }
  if (owner) {
    RETURN_NOT_OK_PREPEND(ValidateOwner(*owner), "invalid owner name");
  }
  if (comment) {
    RETURN_NOT_OK_PREPEND(ValidateTableComment(*comment), "invalid table comment");
  }
  for (int i = 0; i < schema.num_columns(); i++) {
    RETURN_NOT_OK_PREPEND(ValidateIdentifier(schema.column(i).name()),
                          "invalid column name");
    RETURN_NOT_OK_PREPEND(ValidateColumnComment(schema.column(i).comment()),
                          "invalid column comment");
  }
  if (schema.num_key_columns() <= 0) {
    return Status::InvalidArgument("must specify at least one key column");
  }
  if (schema.num_columns() > FLAGS_max_num_columns) {
    return Status::InvalidArgument(Substitute(
        "number of columns $0 is greater than the permitted maximum $1",
        schema.num_columns(), FLAGS_max_num_columns));
  }
  for (int i = 0; i < schema.num_key_columns(); i++) {
    if (!IsTypeAllowableInKey(schema.column(i).type_info())) {
      return Status::InvalidArgument(
          "key column may not have type of BOOL, FLOAT, DOUBLE, or NESTED (e.g., array)");
    }
  }

  for (int i = 0; i < schema.num_columns(); i++) {
    const auto& col = schema.column(i);
    const auto* ti = col.type_info();

    // Prohibit the creation of virtual columns.
    if (ti->is_virtual()) {
      return Status::InvalidArgument(Substitute(
          "may not create virtual column of type '$0' (column '$1')",
          ti->name(), col.name()));
    }

    // An artificial constraint: disallow creating tables with array columns
    // of 128-bit integers (INT128 and DECIMAL128) since on-the-wire
    // ser/des-ing of such arrays isn't yet supported
    //
    // TODO(aserbin): remove this artificial restriction once handling 128-bit
    //                integer arrays is implemented
    if (ti->is_array()) {
      const auto* nti = ti->nested_type_info();
      DCHECK(ti);
      const auto* eti = nti->array().elem_type_info();
      if (PREDICT_FALSE(eti->type() == INT128 || eti->type() == DECIMAL128)) {
        return Status::NotSupported(Substitute(
            "columns of '$0' type are not yet supported (column '$1')",
            ti->name(), col.name()));
      }
    }

    // Check that the encodings are valid for the specified types.
    const TypeEncodingInfo* dummy;
    if (const auto s = TypeEncodingInfo::Get(ti, col.attributes().encoding, &dummy);
        PREDICT_FALSE(!s.ok())) {
      return s.CloneAndPrepend(Substitute("invalid encoding for column '$0'", col.name()));
    }
  }
  return Status::OK();
}

} // anonymous namespace

Status CatalogManager::CreateTableHelper(const CreateTableRequestPB* orig_req,
                                         CreateTableResponsePB* resp,
                                         rpc::RpcContext* rpc,
                                         const optional<string>& username) {
  leader_lock_.AssertAcquiredForReading();

  // Copy the request, so we can fill in some defaults.
  CreateTableRequestPB req = *orig_req;
  optional<string> user;

  if (rpc) {
    user.emplace(rpc->remote_user().username());
  } else {
    user = username;
  }
  // Default the owner if it isn't set.
  if (user && !req.has_owner()) {
    req.set_owner(*user);
  }

  // Do some fix-up of any defaults specified on columns.
  // Clients are only expected to pass the default value in the 'read_default'
  // field, but we need to write the schema to disk including the default
  // as both the 'read' and 'write' default. It's easier to do this fix-up
  // on the protobuf here.
  for (int i = 0; i < req.schema().columns_size(); i++) {
    auto* col = req.mutable_schema()->mutable_columns(i);
    RETURN_NOT_OK(SetupError(ProcessColumnPBDefaults(col), resp, MasterErrorPB::INVALID_SCHEMA));
  }

  bool is_user_table = req.table_type() == TableTypePB::DEFAULT_TABLE;
  const string& normalized_table_name = NormalizeTableName(req.name());
  if (is_user_table) {
    // a. Validate the user request.
    if (rpc) {
      DCHECK(user.has_value());
      RETURN_NOT_OK(SetupError(
          authz_provider_->AuthorizeCreateTable(normalized_table_name, *user, req.owner()),
          resp, MasterErrorPB::NOT_AUTHORIZED));
    }

    // If the HMS integration is enabled, wait for the notification log listener
    // to catch up. This reduces the likelihood of attempting to create a table
    // with a name that conflicts with a table that has just been deleted or
    // renamed in the HMS.
    RETURN_NOT_OK(WaitForNotificationLogListenerCatchUp(resp, rpc));
  } else {
    if (user && !master_->IsServiceUserOrSuperUser(*user)) {
      return SetupError(
          Status::NotAuthorized("must be a service user or super user to create system tables"),
          resp, MasterErrorPB::NOT_AUTHORIZED);
    }
  }

  Schema client_schema;
  RETURN_NOT_OK(SchemaFromPB(req.schema(), &client_schema));

  RETURN_NOT_OK(SetupError(ValidateClientSchema(
      normalized_table_name, req.owner(), req.comment(), client_schema),
      resp, MasterErrorPB::INVALID_SCHEMA));
  if (client_schema.has_column_ids()) {
    return SetupError(Status::InvalidArgument("user requests should not have Column IDs"),
                      resp, MasterErrorPB::INVALID_SCHEMA);
  }
  const Schema schema = client_schema.CopyWithColumnIds();

  // If the client did not set a partition schema in the create table request,
  // the default partition schema (no hash bucket components and a range
  // partitioned on the primary key columns) will be used.
  PartitionSchema partition_schema;
  PartitionSchema::RangesWithHashSchemas ranges_with_hash_schemas;
  RETURN_NOT_OK(SetupError(
      PartitionSchema::FromPB(req.partition_schema(),
                              schema,
                              &partition_schema,
                              &ranges_with_hash_schemas),
      resp, MasterErrorPB::INVALID_SCHEMA));

  // Decode split rows and range bounds.
  vector<KuduPartialRow> split_rows;
  vector<pair<KuduPartialRow, KuduPartialRow>> range_bounds;

  RowOperationsPBDecoder decoder(req.mutable_split_rows_range_bounds(),
                                 &client_schema, &schema, nullptr);
  vector<DecodedRowOperation> ops;
  RETURN_NOT_OK(decoder.DecodeOperations<DecoderMode::SPLIT_ROWS>(&ops));

  for (size_t i = 0; i < ops.size(); ++i) {
    const DecodedRowOperation& op = ops[i];
    switch (op.type) {
      case RowOperationsPB::SPLIT_ROW: {
        split_rows.push_back(*op.split_row);
        break;
      }
      case RowOperationsPB::RANGE_LOWER_BOUND:
      case RowOperationsPB::EXCLUSIVE_RANGE_LOWER_BOUND: {
        i += 1;
        if (i >= ops.size() ||
            (ops[i].type != RowOperationsPB::RANGE_UPPER_BOUND &&
             ops[i].type != RowOperationsPB::INCLUSIVE_RANGE_UPPER_BOUND)) {
          return SetupError(
              Status::InvalidArgument("missing upper range bound in create table request"),
              resp, MasterErrorPB::UNKNOWN_ERROR);
        }

        if (op.type == RowOperationsPB::EXCLUSIVE_RANGE_LOWER_BOUND) {
          RETURN_NOT_OK(partition_schema.MakeLowerBoundRangePartitionKeyInclusive(
              op.split_row.get()));
        }
        if (ops[i].type == RowOperationsPB::INCLUSIVE_RANGE_UPPER_BOUND) {
          RETURN_NOT_OK(partition_schema.MakeUpperBoundRangePartitionKeyExclusive(
              ops[i].split_row.get()));
        }
        range_bounds.emplace_back(*op.split_row, *ops[i].split_row);
        break;
      }
      default: return Status::InvalidArgument(
                   Substitute("Illegal row operation type in create table request: $0", op.type));
    }
  }

  vector<Partition> partitions;
  if (const auto& ps = req.partition_schema();
      FLAGS_enable_per_range_hash_schemas && !ps.custom_hash_schema_ranges().empty()) {
    if (!split_rows.empty()) {
      return Status::InvalidArgument(
          "both split rows and custom hash schema ranges must not be "
          "populated at the same time");
    }
    if (!range_bounds.empty()) {
      return Status::InvalidArgument(
          "both range bounds and custom hash schema ranges must not be "
          "populated at the same time");
    }
    // Create partitions based on the specified ranges and their hash schemas.
    RETURN_NOT_OK(partition_schema.CreatePartitions(
        ranges_with_hash_schemas, schema, &partitions));
  } else {
    // Create partitions based on specified partition schema and split rows.
    RETURN_NOT_OK(partition_schema.CreatePartitions(
        split_rows, range_bounds, schema, &partitions, req.allow_empty_partition()));
  }

  // Check the restriction on the same number of hash dimensions across all the
  // ranges. Also, check that the table-wide hash schema has the same number
  // of hash dimensions as all the partitions with custom hash schemas.
  //
  // TODO(aserbin): remove the restriction once the rest of the code is ready
  //                to handle range partitions with arbitrary number of hash
  //                dimensions in hash schemas
  const auto hash_dimensions_num = partition_schema.hash_schema().size();
  for (const auto& p : partitions) {
    if (p.hash_buckets().size() != hash_dimensions_num) {
      return Status::NotSupported(
          "varying number of hash dimensions per range is not yet supported");
    }
  }

  // If they didn't specify a num_replicas, set it based on the default.
  if (!req.has_num_replicas()) {
    req.set_num_replicas(FLAGS_default_num_replicas);
  }

  const auto num_replicas = req.num_replicas();
  RETURN_NOT_OK(ValidateNumberReplicas(normalized_table_name,
                                       resp, ValidateType::kCreateTable,
                                       partitions.size(), num_replicas));

  // Verify the table's extra configuration properties. On create there is no
  // stored config, so pass an empty one: the one-way constraints are no-ops and
  // only the cell-size/batch-sizing invariants are enforced on the new config.
  TableExtraConfigPB extra_config_pb;
  RETURN_NOT_OK(ExtraConfigPBFromPBMap(req.extra_configs(), &extra_config_pb));
  RETURN_NOT_OK(ValidateBatchAndCellSizing({}, extra_config_pb));

  scoped_refptr<TableInfo> table;
  {
    std::lock_guard l(lock_);
    TRACE("Acquired catalog manager lock");

    // b. Verify that the table does not exist.
    table = FindTableWithNameUnlocked(normalized_table_name);
    if (table != nullptr) {
      return SetupError(Status::AlreadyPresent(Substitute(
              "table $0 already exists with id $1", normalized_table_name, table->id())),
          resp, MasterErrorPB::TABLE_ALREADY_PRESENT);
    }

    // c. Reserve the table name if possible.
    if (!InsertIfNotPresent(&reserved_normalized_table_names_, normalized_table_name)) {
      // ServiceUnavailable will cause the client to retry the create table
      // request. We don't want to outright fail the request with
      // 'AlreadyPresent', because a table name reservation can be rolled back
      // in the case of an error. Instead, we force the client to retry at a
      // later time.
      return SetupError(Status::ServiceUnavailable(Substitute(
              "new table name $0 is already reserved", normalized_table_name)),
          resp, MasterErrorPB::TABLE_ALREADY_PRESENT);
    }
  }

  // Ensure that we drop the name reservation upon return.
  SCOPED_CLEANUP({
    std::lock_guard l(lock_);
    CHECK_EQ(1, reserved_normalized_table_names_.erase(normalized_table_name));
  });

  // d. Create the in-memory representation of the new table and its tablets.
  //    It's not yet in any global maps; that will happen in step g below.
  table = CreateTableInfo(req, schema, partition_schema, std::move(extra_config_pb));
  vector<scoped_refptr<TabletInfo>> tablets;
  auto abort_mutations = MakeScopedCleanup([&table, &tablets]() {
    table->mutable_metadata()->AbortMutation();
    for (const auto& e : tablets) {
      e->mutable_metadata()->AbortMutation();
    }
  });
  const optional<string> dimension_label =
      req.has_dimension_label() ? make_optional(req.dimension_label()) : nullopt;
  for (const Partition& partition : partitions) {
    PartitionPB partition_pb;
    partition.ToPB(&partition_pb);
    tablets.emplace_back(CreateTabletInfo(table, partition_pb, dimension_label));
  }
  TRACE("Created new table and tablet info");

  // NOTE: the table and tablets are already locked for write at this point,
  // since the CreateTableInfo/CreateTabletInfo functions leave them in that state.
  // They will get committed at the end of this function.
  // Sanity check: the tables and tablets should all be in "preparing" state.
  CHECK_EQ(SysTablesEntryPB::PREPARING, table->metadata().dirty().pb.state());
  for (const auto& tablet : tablets) {
    CHECK_EQ(SysTabletsEntryPB::PREPARING, tablet->metadata().dirty().pb.state());
  }
  table->mutable_metadata()->mutable_dirty()->pb.set_state(SysTablesEntryPB::RUNNING);

  // e. Create the table in the HMS.
  //
  // It is critical that this step happen before writing the table to the sys catalog,
  // since this step validates that the table name is available in the HMS catalog.
  if (hms_catalog_ && is_user_table) {
    CHECK(rpc);
    Status s = hms_catalog_->CreateTable(
        table->id(), normalized_table_name, GetClusterId(), req.owner(), schema, req.comment());
    if (!s.ok()) {
      s = s.CloneAndPrepend(Substitute(
          "failed to create HMS catalog entry for table $0", table->ToString()));
      LOG(WARNING) << s.ToString();
      return SetupError(std::move(s), resp, MasterErrorPB::HIVE_METASTORE_ERROR);
    }
    TRACE("Created new table in HMS catalog");
    LOG(INFO) << Substitute("created HMS catalog entry for table $0",
                            table->ToString());
  }
  // Delete the new HMS entry if we exit early.
  auto abort_hms = MakeScopedCleanup([&] {
      // TODO(dan): figure out how to test this.
      if (hms_catalog_ && is_user_table) {
        TRACE("Rolling back HMS table creation");
        auto s = hms_catalog_->DropTable(table->id(), normalized_table_name);
        if (s.ok()) {
          LOG(INFO) << Substitute(
              "deleted orphaned HMS catalog entry for table $0", table->ToString());
        } else {
          LOG(WARNING) << Substitute(
              "failed to delete orphaned HMS catalog entry for table $0: $1",
              table->ToString(), s.ToString());
        }
      }
  });

  // f. Write table and tablets to sys-catalog.
  {
    SysCatalogTable::Actions actions;
    actions.table_to_add = table;
    actions.tablets_to_add = tablets;
    Status s = sys_catalog_->Write(std::move(actions));
    if (PREDICT_FALSE(!s.ok())) {
      s = s.CloneAndPrepend("an error occurred while writing to the sys-catalog");
      LOG(WARNING) << s.ToString();
      CheckIfNoLongerLeaderAndSetupError(s, resp);
      return s;
    }
  }
  TRACE("Wrote table and tablets to system table");

  // g. Commit the in-memory state.
  abort_hms.cancel();
  table->mutable_metadata()->CommitMutation();

  for (const auto& tablet : tablets) {
    tablet->mutable_metadata()->CommitMutation();
  }
  abort_mutations.cancel();

  // h. Add the tablets to the table.
  //
  // We can't reuse the above WRITE tablet locks for this because
  // AddRemoveTablets() will read from the clean state, which is empty for
  // these brand new tablets.
  for (const auto& tablet : tablets) {
    tablet->metadata().ReadLock();
  }
  table->AddRemoveTablets(tablets, {});
  for (const auto& tablet : tablets) {
    tablet->metadata().ReadUnlock();
  }

  // i. Make the new table and tablets visible in the catalog.
  {
    std::lock_guard l(lock_);

    table_ids_map_[table->id()] = table;
    normalized_table_names_map_[normalized_table_name] = table;
    for (const auto& tablet : tablets) {
      InsertOrDie(&tablet_map_, tablet->id(), tablet);
    }
  }
  TRACE("Inserted table and tablets into CatalogManager maps");

  // Update table's schema related metrics after being created.
  table->UpdateSchemaMetrics();

  resp->set_table_id(table->id());
  VLOG(1) << "Created table " << table->ToString();
  background_tasks_->Wake();
  return Status::OK();
}

// Create a new table.
// See README file in this directory for a description of the design.
Status CatalogManager::CreateTable(const CreateTableRequestPB* orig_req,
                                   CreateTableResponsePB* resp,
                                   rpc::RpcContext* rpc) {
  LOG(INFO) << Substitute("Servicing CreateTable request from $0:\n$1",
                          RequestorString(rpc), SecureDebugString(*orig_req));
  return CreateTableHelper(orig_req, resp, rpc, std::nullopt);
}

// Create a new table.
Status CatalogManager::CreateTableWithUser(const CreateTableRequestPB* orig_req,
                                           CreateTableResponsePB* resp,
                                           const optional<string>& user) {
  LOG(INFO) << Substitute("Servicing CreateTable request from $0:\n$1",
                          user ? *user : "<default>",
                          SecureDebugString(*orig_req));
  return CreateTableHelper(orig_req, resp, nullptr, user);
}

Status CatalogManager::IsCreateTableDone(const IsCreateTableDoneRequestPB* req,
                                         IsCreateTableDoneResponsePB* resp,
                                         const optional<string>& user) {
  leader_lock_.AssertAcquiredForReading();

  // 1. Lookup the table, verify if it exists, and then check that
  //    the user is authorized to operate on the table.
  scoped_refptr<TableInfo> table;
  TableMetadataLock l;
  auto authz_func = [&] (const string& username, const string& table_name, const string& owner) {
    return SetupError(authz_provider_->AuthorizeGetTableMetadata(table_name, username,
                                                                 username == owner),
                      resp, MasterErrorPB::NOT_AUTHORIZED);
  };
  RETURN_NOT_OK(FindLockAndAuthorizeTable(*req, resp, LockMode::READ, authz_func, user,
                                          &table, &l, kNormalTableType));
  RETURN_NOT_OK(CheckIfTableDeletedOrNotRunning(&l, resp));

  // 2. Verify if the create is in-progress
  TRACE("Verify if the table creation is in progress for $0", table->ToString());
  resp->set_done(!table->IsCreateInProgress());

  return Status::OK();
}

scoped_refptr<TableInfo> CatalogManager::CreateTableInfo(
    const CreateTableRequestPB& req,
    const Schema& schema,
    const PartitionSchema& partition_schema,
    TableExtraConfigPB extra_config_pb) {
  DCHECK(schema.has_column_ids());
  scoped_refptr<TableInfo> table = new TableInfo(GenerateId());
  table->mutable_metadata()->StartMutation();
  SysTablesEntryPB *metadata = &table->mutable_metadata()->mutable_dirty()->pb;
  metadata->set_state(SysTablesEntryPB::PREPARING);
  metadata->set_name(NormalizeTableName(req.name()));
  metadata->set_version(0);
  metadata->set_next_column_id(ColumnId(schema.max_col_id() + 1));
  metadata->set_num_replicas(req.num_replicas());
  if (req.has_table_type()) {
    metadata->set_table_type(req.table_type());
  }
  // Use the Schema object passed in, since it has the column IDs already assigned,
  // whereas the user request PB does not.
  CHECK_OK(SchemaToPB(schema, metadata->mutable_schema()));
  CHECK_OK(partition_schema.ToPB(schema, metadata->mutable_partition_schema()));
  metadata->set_create_timestamp(time(nullptr));
  (*metadata->mutable_extra_config()) = std::move(extra_config_pb);
  table->RegisterMetrics(master_->metric_registry(), metadata->name());
  if (req.has_owner()) {
    metadata->set_owner(req.owner());
  }
  if (req.has_comment()) {
    metadata->set_comment(req.comment());
  }
  // Set the table limit
  if (FLAGS_enable_table_write_limit) {
    if (FLAGS_table_disk_size_limit != TableInfo::TABLE_WRITE_DEFAULT_LIMIT) {
      metadata->set_table_disk_size_limit(FLAGS_table_disk_size_limit);
    } else {
      metadata->clear_table_disk_size_limit();
    }
    if (FLAGS_table_row_count_limit != TableInfo::TABLE_WRITE_DEFAULT_LIMIT) {
      metadata->set_table_row_count_limit(FLAGS_table_row_count_limit);
    } else {
      metadata->clear_table_row_count_limit();
    }

    LOG(INFO) << Substitute("table size write limit: $0, table row write limit: $1",
                            FLAGS_table_disk_size_limit,
                            FLAGS_table_row_count_limit);
  }
  return table;
}

scoped_refptr<TabletInfo> CatalogManager::CreateTabletInfo(
    const scoped_refptr<TableInfo>& table,
    const PartitionPB& partition,
    const optional<string>& dimension_label) {
  scoped_refptr<TabletInfo> tablet(new TabletInfo(table, GenerateId()));
  tablet->mutable_metadata()->StartMutation();
  SysTabletsEntryPB* metadata = &tablet->mutable_metadata()->mutable_dirty()->pb;
  metadata->set_state(SysTabletsEntryPB::PREPARING);
  metadata->mutable_partition()->CopyFrom(partition);
  metadata->set_table_id(table->id());
  if (dimension_label) {
    metadata->set_dimension_label(*dimension_label);
  }
  return tablet;
}

scoped_refptr<TableInfo> CatalogManager::FindTableWithNameUnlocked(
    const string& table_name,
    TableInfoMapType map_type) {
  scoped_refptr<TableInfo> normal_table(FindPtrOrNull(normalized_table_names_map_,
                                        NormalizeTableName(table_name)));
  scoped_refptr<TableInfo> soft_deleted_table(FindPtrOrNull(soft_deleted_table_names_map_,
                                              NormalizeTableName(table_name)));

  if (map_type == TableInfoMapType::kAllTableType) {
    return normal_table ? normal_table : soft_deleted_table;
  }
  if (map_type == TableInfoMapType::kNormalTableType) {
    return normal_table;
  }
  if (map_type == TableInfoMapType::kSoftDeletedTableType) {
    return soft_deleted_table;
  }
  return nullptr;
}

template<typename ReqClass, typename RespClass, typename F>
Status CatalogManager::FindLockAndAuthorizeTable(
    const ReqClass& request,
    RespClass* response,
    LockMode lock_mode,
    F authz_func,
    const optional<string>& user,
    scoped_refptr<TableInfo>* table_info,
    TableMetadataLock* table_lock,
    TableInfoMapType map_type) {
  TRACE("Looking up, locking, and authorizing table");
  const TableIdentifierPB& table_identifier = request.table();

  // For authorization, depends on whether the request contains table ID/name,
  // below is the name of the table to validate against.
  // *----------------*--------------*---------------------*-----------------*
  // | HAS TABLE NAME | HAS TABLE ID | TABLE NAME/ID MATCH | AUTHZ NAME      |
  // *----------------*--------------*---------------------*-----------------*
  // | YES            | YES          | YES                 | TABLE NAME      |
  // *----------------*--------------*---------------------*-----------------*
  // | YES            | YES          | NO                  | TABLE NAME/ID   |
  // *----------------*--------------*---------------------*-----------------*
  // | YES            | NO           | N/A                 | TABLE NAME      |
  // *----------------*--------------*---------------------*-----------------*
  // | NO             | YES          | N/A                 | TABLE ID        |
  // *----------------*--------------*---------------------*-----------------*
  // | NO             | NO           | N/A                 | InvalidArgument |
  // *----------------*--------------*---------------------*-----------------*
  auto authorize = [&] (const string& name, const string& owner) {
    if (user) {
      return authz_func(*user, name, owner);
    }
    return Status::OK();
  };

  auto tnf_error = [&] {
    return SetupError(
        Status::NotFound("the table does not exist", SecureShortDebugString(table_identifier)),
        response, MasterErrorPB::TABLE_NOT_FOUND);
  };

  scoped_refptr<TableInfo> table;
  // Set to true if the client-provided table name and ID refer to different tables.
  scoped_refptr<TableInfo> table_with_mismatched_name;
  {
    shared_lock l(lock_);
    if (table_identifier.has_table_id()) {
      table = FindPtrOrNull(table_ids_map_, table_identifier.table_id());

      // If the request contains both a table ID and table name, ensure that
      // both match the same table.
      scoped_refptr<TableInfo> table_by_name =
          FindTableWithNameUnlocked(table_identifier.table_name(), map_type);
      if (table_identifier.has_table_name() &&
          table.get() != table_by_name.get()) {
        table_with_mismatched_name.swap(table_by_name);
      }
    } else if (table_identifier.has_table_name()) {
      table = FindTableWithNameUnlocked(table_identifier.table_name(), map_type);
    } else {
      return SetupError(Status::InvalidArgument("missing table ID or table name"),
                        response, MasterErrorPB::UNKNOWN_ERROR);
    }
  }

  // If the table doesn't exist, don't attempt to lock it.
  //
  // If the request contains table name and the user is authorized to operate
  // on the table, then return TABLE_NOT_FOUND error. Otherwise, return
  // NOT_AUTHORIZED error, to avoid leaking table existence.
  if (!table) {
    if (table_identifier.has_table_name()) {
      // if the table doesn't exist, we don't have ownership information to pass
      // to authorize().
      RETURN_NOT_OK(authorize(NormalizeTableName(table_identifier.table_name()), ""));
    }
    return tnf_error();
  }

  // Acquire the table lock. And validate if the operation on the table
  // found is authorized.
  TableMetadataLock lock(table.get(), lock_mode);
  string table_name = NormalizeTableName(lock.data().name());
  if (lock.data().pb.table_type() == TableTypePB::DEFAULT_TABLE) {
    RETURN_NOT_OK(authorize(table_name, lock.data().owner()));
  } else {
    if (user && !master_->IsServiceUserOrSuperUser(*user)) {
      return Status::NotAuthorized("must be a service user or super user to access system tables");
    }
  }

  // If the table name and table ID refer to different tables, for example,
  //   1. the ID maps to table A.
  //   2. the name maps to table B.
  //
  // Authorize user against both tables, then return TABLE_NOT_FOUND error to
  // avoid leaking table existence.
  if (table_with_mismatched_name) {
    TableMetadataLock lock_table_by_name(table_with_mismatched_name.get(), lock_mode);
    RETURN_NOT_OK(authorize(NormalizeTableName(lock_table_by_name.data().name()),
                            lock_table_by_name.data().owner()));
    return SetupError(
        Status::NotFound(
            Substitute("the table ID refers to a different table '$0' than '$1'",
                       table_name, table_identifier.table_name()),
            SecureShortDebugString(table_identifier)),
        response, MasterErrorPB::TABLE_NOT_FOUND);
  }

  if (table_identifier.has_table_name() &&
      NormalizeTableName(table_identifier.table_name()) != table_name) {
    // We've encountered the table while it's in the process of being renamed;
    // pretend it doesn't yet exist.
    return tnf_error();
  }

  *table_info = std::move(table);
  *table_lock = std::move(lock);
  return Status::OK();
}

Status CatalogManager::SoftDeleteTableRpc(const DeleteTableRequestPB& req,
                                          DeleteTableResponsePB* resp,
                                          rpc::RpcContext* rpc) {
  LOG(INFO) << Substitute("Servicing SoftDeleteTable request from $0:\n$1",
                          RequestorString(rpc), SecureShortDebugString(req));

  bool is_soft_deleted_table = false;
  bool is_expired_table = false;
  Status s = GetTableStates(req.table(), kAllTableType, &is_soft_deleted_table, &is_expired_table);
  // The only error is NotFound, deal it after authorize by DeleteTableRpc(...) function.
  if (s.IsNotFound()) {
    return DeleteTableRpc(req, resp, rpc);
  }

  DCHECK(s.ok());

  // The 'reserve_seconds' is specified by the client, means the request coming from a newer
  // Kudu client with the precise value for 'reserve_seconds', and the field's value from the
  // request should be taken as-is regardless of the current setting of the
  // '--default_deleted_table_reserve_seconds' flag at the server side.
  //
  // If the 'reserve_seconds' is not specified by the client, means the behavior of DeleteRPC is
  // controlled by the '--default_deleted_table_reserve_seconds' flag.
  bool enable_soft_delete_on_client = req.has_reserve_seconds() && req.reserve_seconds() != 0;
  bool enable_soft_delete_on_master = FLAGS_default_deleted_table_reserve_seconds != 0;
  bool delete_without_reserving = (req.has_reserve_seconds() && req.reserve_seconds() == 0) ||
                                (!req.has_reserve_seconds() && !enable_soft_delete_on_master);
  // Soft-delete a soft-deleted table is not allowed.
  if (is_soft_deleted_table &&
      // soft-delete has enabled
      (enable_soft_delete_on_client || enable_soft_delete_on_master) &&
      !delete_without_reserving) {
    return SetupError(
        Status::InvalidArgument(Substitute("soft_deleted table $0 should not be soft deleted again",
                                            req.table().table_name())),
        resp, MasterErrorPB::TABLE_SOFT_DELETED);
  }

  if (delete_without_reserving) {
    return DeleteTableRpc(req, resp, rpc);
  }

  DCHECK(!is_soft_deleted_table);
  return SoftDeleteTable(req, resp, rpc);
}

Status CatalogManager::SoftDeleteTable(const DeleteTableRequestPB& req,
                                       DeleteTableResponsePB* resp,
                                       rpc::RpcContext* rpc) {
  leader_lock_.AssertAcquiredForReading();

  // TODO(kedeng) : soft_deleted state need sync to HMS.
  //                We disable soft-delete related functions when HMS is enabled.
  if (hms::HmsCatalog::IsEnabled()) {
    return SetupError(Status::NotSupported("SoftDeleteTable is not supported when HMS is enabled."),
                      resp, MasterErrorPB::UNKNOWN_ERROR);
  }

  optional<string> user;
  if (rpc) {
    user.emplace(rpc->remote_user().username());
  }

  // 1. Look up the table, lock it, and then check that the user is authorized
  //    to operate on the table. Last, mark it as soft_deleted.
  scoped_refptr<TableInfo> table;
  TableMetadataLock l;
  auto authz_func = [&] (const string& username, const string& table_name, const string& owner) {
    return SetupError(authz_provider_->AuthorizeDropTable(table_name, username, username == owner),
                      resp, MasterErrorPB::NOT_AUTHORIZED);
  };
  RETURN_NOT_OK(FindLockAndAuthorizeTable(req, resp, LockMode::WRITE, authz_func, user,
                                          &table, &l));
  if (l.data().is_deleted()) {
    return SetupError(Status::NotFound("the table was deleted", l.data().pb.state_msg()),
        resp, MasterErrorPB::TABLE_NOT_FOUND);
  }

  TRACE("Modifying in-memory table state");
  const auto state_msg = Substitute("table soft-deleted at $0", LocalTimeAsString());
  // soft delete state change
  l.mutable_data()->set_state(SysTablesEntryPB::SOFT_DELETED, state_msg);
  l.mutable_data()->set_delete_timestamp(WallTime_Now());
  uint32_t reserve_seconds = req.reserve_seconds() == 0 ?
      FLAGS_default_deleted_table_reserve_seconds : req.reserve_seconds();
  l.mutable_data()->set_soft_deleted_reserved_seconds(reserve_seconds);

  // 2. Look up the tablets, lock them, and mark them as soft deleted.
  {
    TRACE("Locking tablets");
    vector<scoped_refptr<TabletInfo>> tablets;
    TabletMetadataGroupLock lock(LockMode::RELEASED);
    table->GetAllTablets(&tablets);
    lock.AddMutableInfos(tablets);
    lock.Lock(LockMode::WRITE);

    for (const auto& t : tablets) {
      t->mutable_metadata()->mutable_dirty()->set_state(
          SysTabletsEntryPB::SOFT_DELETED, state_msg);
    }

    // 3. Update sys-catalog with the removed table and tablet state.
    TRACE("Updating table and tablets from system table");
    {
      SysCatalogTable::Actions actions;
      actions.table_to_update = table;
      actions.tablets_to_update.assign(tablets.begin(), tablets.end());
      Status s = sys_catalog_->Write(std::move(actions));
      if (PREDICT_FALSE(!s.ok())) {
        s = s.CloneAndPrepend("an error occurred while updating the sys-catalog");
        LOG(WARNING) << s.ToString();
        CheckIfNoLongerLeaderAndSetupError(s, resp);
        return s;
      }
    }

    // 4. Move the table from normal map to soft_deleted map.
    {
      TRACE("Moving table from normal map to soft_deleted map");
      RETURN_NOT_OK(MoveToSoftDeletedContainer(req));
    }

    // 5. Commit the dirty tablet state.
    lock.Commit();
  }

  // 6. Commit the dirty table state.
  TRACE("Committing in-memory state");
  l.Commit();

  // 7. Disable compaction for soft-deleted table.
  TRACE("Disable compaction for soft-deleted table");
  RETURN_NOT_OK(DisableCompactionForSoftDeletedTable(req, rpc));

  VLOG(1) << "Soft deleted table " << table->ToString();
  return Status::OK();
}

Status CatalogManager::DisableCompactionForSoftDeletedTable(const DeleteTableRequestPB& req,
                                                            rpc::RpcContext* rpc) {
  AlterTableRequestPB alter_req;
  alter_req.mutable_table()->CopyFrom(req.table());
  (*alter_req.mutable_new_extra_configs())[kTableDisableCompaction] = "true";
  AlterTableResponsePB alter_resp;
  // Soft deleted tables cannot set extra configs so we should do this with
  // 'alter_type' set to kForceToSoftDeleted.
  Status s = AlterTableRpc(alter_req, &alter_resp, rpc,
                           /* alter_type */ AlterType::kForceToSoftDeleted);
  if (!s.ok()) {
    s = s.CloneAndPrepend("an error occurred while disable compaction for soft deleted table.");
    LOG(WARNING) << s.ToString();
    return s;
  }

  // After the extra config set, we need change the table state to 'soft-deleted'.
  // But AlterTableRpc is an asynchronous operation, and we cannot wait here for the operation
  // to complete, as it will cause the soft deletion to timeout. Ultimately, it was decided to
  // restore the table's state to the 'SOFT_DELETED' state in HandleTabletSchemaVersionReport.

  return Status::OK();
}

Status CatalogManager::EnableCompactionforRecalledTable(const RecallDeletedTableRequestPB& req,
                                                        rpc::RpcContext* rpc) {
  AlterTableRequestPB alter_req;
  alter_req.mutable_table()->CopyFrom(req.table());
  (*alter_req.mutable_new_extra_configs())[kTableDisableCompaction] = "false";
  AlterTableResponsePB alter_resp;
  // Soft deleted tables cannot set extra configs so we should do this with
  // 'alter_type' set to kForceToSoftDeleted.
  Status s = AlterTableRpc(alter_req, &alter_resp, rpc,
                           /* alter_type */ AlterType::kForceToSoftDeleted);
  if (!s.ok()) {
    s = s.CloneAndPrepend("an error occurred while enable compaction for soft deleted table.");
    LOG(WARNING) << s.ToString();
    return s;
  }

  // The state of the recalled soft-deleted table is normal 'RUNNING' state, so there is no need
  // to process the state of the table here.

  return Status::OK();
}

Status CatalogManager::DeleteTableHelper(const DeleteTableRequestPB& req,
                                         DeleteTableResponsePB* resp,
                                         rpc::RpcContext* rpc,
                                         const optional<string>& username) {
  leader_lock_.AssertAcquiredForReading();

  optional<string> user;
  if (rpc) {
    user.emplace(rpc->remote_user().username());
  } else {
    user = username;
  }

  // If the HMS integration is enabled and the table should be deleted in the HMS,
  // then don't directly remove the table from the Kudu catalog. Instead, delete
  // the table from the HMS and wait for the notification log listener to apply
  // the corresponding event to the catalog. By 'serializing' the drop through
  // the HMS, race conditions are avoided.
  if (hms_catalog_ && req.modify_external_catalogs()) {
    // Wait for the notification log listener to catch up. This reduces the
    // likelihood of attempting to delete a table which has just been deleted or
    // renamed in the HMS.
    RETURN_NOT_OK(WaitForNotificationLogListenerCatchUp(resp, rpc));

    // Look up the table, lock it and then check that the user is authorized
    // to operate on the table.
    scoped_refptr<TableInfo> table;
    TableMetadataLock l;
    auto authz_func = [&](const string& username, const string& table_name, const string& owner) {
      return SetupError(authz_provider_->AuthorizeDropTable(table_name, username,
                                                            username == owner),
                        resp, MasterErrorPB::NOT_AUTHORIZED);
    };
    RETURN_NOT_OK(FindLockAndAuthorizeTable(
        req, resp, LockMode::READ, authz_func, user, &table, &l));
    if (l.data().is_deleted()) {
      return SetupError(Status::NotFound("the table was deleted", l.data().pb.state_msg()),
          resp, MasterErrorPB::TABLE_NOT_FOUND);
    }

    // Drop the table from the HMS.
    auto s = hms_catalog_->DropTable(table->id(), l.data().name());
    if (PREDICT_TRUE(s.ok())) {
      LOG(INFO) << Substitute(
          "deleted HMS catalog entry for table $0", table->ToString());
    } else {
      LOG(WARNING) << Substitute(
          "failed to delete HMS catalog entry for table $0: $1",
          table->ToString(), s.ToString());
    }
    RETURN_NOT_OK(SetupError(
        std::move(s), resp, MasterErrorPB::HIVE_METASTORE_ERROR));

    // Unlock the table, and wait for the notification log listener to handle
    // the delete table event.
    l.Unlock();
    return WaitForNotificationLogListenerCatchUp(resp, rpc);
  }

  // If the HMS integration isn't enabled or the deletion should only happen in Kudu,
  // then delete the table directly from the Kudu catalog.
  return DeleteTable(req, resp, /*hms_notification_log_event_id=*/nullopt, user);
}

Status CatalogManager::DeleteTableRpc(const DeleteTableRequestPB& req,
                                      DeleteTableResponsePB* resp,
                                      rpc::RpcContext* rpc) {
  LOG(INFO) << Substitute("Servicing DeleteTable request from $0:\n$1",
                          RequestorString(rpc),
                          SecureShortDebugString(req));
  return DeleteTableHelper(req, resp, rpc, /*username=*/nullopt);
}

Status CatalogManager::DeleteTableWithUser(const DeleteTableRequestPB& req,
                                           DeleteTableResponsePB* resp,
                                           const optional<string>& user) {
  LOG(INFO) << Substitute("Servicing DeleteTable request from $0:\n$1",
                          user ? *user : "<default>", SecureShortDebugString(req));
  return DeleteTableHelper(req, resp, /*rpc=*/nullptr, user);
}

Status CatalogManager::DeleteTableHms(const string& table_name,
                                      const string& table_id,
                                      int64_t notification_log_event_id) {
  LOG(INFO) << "Deleting table " << table_name
            << " [id=" << table_id
            << "] in response to Hive Metastore notification log event "
            << notification_log_event_id;

  DeleteTableRequestPB req;
  DeleteTableResponsePB resp;
  req.mutable_table()->set_table_name(table_name);
  req.mutable_table()->set_table_id(table_id);

  // Use empty user to skip the authorization validation since the operation
  // originates from catalog manager. Moreover, this avoids duplicate effort,
  // because we already perform authorization before making any changes to the HMS.
  RETURN_NOT_OK(DeleteTable(req, &resp, notification_log_event_id, /*user=*/nullopt));

  // Update the cached HMS notification log event ID, if it changed.
  DCHECK_GT(notification_log_event_id, hms_notification_log_event_id_);
  hms_notification_log_event_id_ = notification_log_event_id;

  return Status::OK();
}

Status CatalogManager::DeleteTable(const DeleteTableRequestPB& req,
                                   DeleteTableResponsePB* resp,
                                   optional<int64_t> hms_notification_log_event_id,
                                   const optional<string>& user) {
  leader_lock_.AssertAcquiredForReading();

  // 1. Look up the table, lock it, and then check that the user is authorized
  //    to operate on the table. Last, mark it as removed.
  scoped_refptr<TableInfo> table;
  TableMetadataLock l;
  auto authz_func = [&] (const string& username, const string& table_name, const string& owner) {
    return SetupError(authz_provider_->AuthorizeDropTable(table_name, username, username == owner),
                      resp, MasterErrorPB::NOT_AUTHORIZED);
  };
  RETURN_NOT_OK(FindLockAndAuthorizeTable(
      req, resp, LockMode::WRITE, authz_func, user, &table, &l));
  if (l.data().is_deleted()) {
    return SetupError(Status::NotFound("the table was deleted", l.data().pb.state_msg()),
        resp, MasterErrorPB::TABLE_NOT_FOUND);
  }

  TRACE("Modifying in-memory table state");
  const time_t timestamp = time(nullptr);
  string deletion_msg = "Table deleted at " + TimestampAsString(timestamp);
  l.mutable_data()->set_state(SysTablesEntryPB::REMOVED, deletion_msg);
  l.mutable_data()->pb.set_delete_timestamp(timestamp);
  l.mutable_data()->pb.set_soft_deleted_reserved_seconds(req.reserve_seconds());

  // 2. Look up the tablets, lock them, and mark them as deleted.
  {
    TRACE("Locking tablets");
    vector<scoped_refptr<TabletInfo>> tablets;
    TabletMetadataGroupLock lock(LockMode::RELEASED);
    table->GetAllTablets(&tablets);
    lock.AddMutableInfos(tablets);
    lock.Lock(LockMode::WRITE);

    for (const auto& t : tablets) {
      t->mutable_metadata()->mutable_dirty()->set_state(
          SysTabletsEntryPB::DELETED, deletion_msg);
      t->mutable_metadata()->mutable_dirty()->pb.set_delete_timestamp(timestamp);
    }

    // 3. Update sys-catalog with the removed table and tablet state.
    TRACE("Removing table and tablets from system table");
    {
      SysCatalogTable::Actions actions;
      actions.hms_notification_log_event_id =
          std::move(hms_notification_log_event_id);
      actions.table_to_update = table;
      actions.tablets_to_update.assign(tablets.begin(), tablets.end());
      Status s = sys_catalog_->Write(std::move(actions));
      if (PREDICT_FALSE(!s.ok())) {
        s = s.CloneAndPrepend("an error occurred while updating the sys-catalog");
        LOG(WARNING) << s.ToString();
        CheckIfNoLongerLeaderAndSetupError(s, resp);
        return s;
      }
    }

    // 4. Remove the table from the by-name map.
    {
      TRACE("Removing table from by-name map");
      std::lock_guard l_map(lock_);
      if ((normalized_table_names_map_.erase(NormalizeTableName(l.data().name())) != 1) &&
          (soft_deleted_table_names_map_.erase(NormalizeTableName(l.data().name())) != 1)) {
        LOG(FATAL) << "Could not remove table " << table->ToString()
                   << " from map in response to DeleteTable request: "
                   << SecureShortDebugString(req);
      }
      table->UnregisterMetrics();
    }

    // 5. Commit the dirty tablet state.
    lock.Commit();
  }

  // 6. Commit the dirty table state.
  TRACE("Committing in-memory state");
  l.Commit();

  // 7. Abort any extant tasks belonging to the table.
  TRACE("Aborting table tasks");
  table->AbortTasks();

  // 8. Send a DeleteTablet() request to each tablet replica in the table.
  SendDeleteTableRequest(table, deletion_msg);

  // 9. Invalidate/purge corresponding entries in the table locations cache.
  if (table_locations_cache_) {
    table_locations_cache_->Remove(table->id());
  }

  // 10. Condemn any CDC stream that referenced this table. The table is
  //     now committed REMOVED (is_deleted()), so this eagerly marks such streams
  //     DELETING; the next RunCDCStreamMaintenance pass reaps them (releasing
  //     their retention barriers and removing their rows). Best-effort here --
  //     the same scan runs at the start of every maintenance pass as a durable,
  //     failover-safe backstop, so a transient failure now is retried there.
  MarkDeletingStreamsForDroppedTables();

  VLOG(1) << "Deleted table " << table->ToString();
  return Status::OK();
}

Status CatalogManager::RecallDeletedTableRpc(const RecallDeletedTableRequestPB& req,
                                             RecallDeletedTableResponsePB* resp,
                                             rpc::RpcContext* rpc) {
  LOG(INFO) << Substitute("Servicing RecallDeletedTableRpc request from $0:\n$1",
                          RequestorString(rpc), SecureShortDebugString(req));
  RETURN_NOT_OK(RecallDeletedTable(req, resp, rpc));

  if (req.has_new_table_name()) {
    AlterTableRequestPB alter_req;
    alter_req.mutable_table()->CopyFrom(req.table());
    alter_req.set_new_table_name(req.new_table_name());

    AlterTableResponsePB alter_resp;
    Status s = AlterTableRpc(alter_req, &alter_resp, rpc,
                             /* alter_type */ AlterType::kForceToSoftDeleted);
    if (!s.ok()) {
      s = s.CloneAndPrepend("an error occurred while renaming the recalled table.");
      LOG(WARNING) << s.ToString();
      return s;
    }
  }

  // Enable compaction for recall deleted table.
  TRACE("Enable compaction for recall deleted table");
  RETURN_NOT_OK(EnableCompactionforRecalledTable(req, rpc));

  return Status::OK();
}

Status CatalogManager::RecallDeletedTable(const RecallDeletedTableRequestPB& req,
                                          RecallDeletedTableResponsePB* resp,
                                          rpc::RpcContext* rpc) {
  bool is_soft_deleted_table = false;
  bool is_expired_table = false;
  Status s = GetTableStates(req.table(), kAllTableType, &is_soft_deleted_table, &is_expired_table);
  if (s.ok() && !(is_soft_deleted_table || is_expired_table)) {
    return SetupError(Status::NotFound(Substitute(
                      "the table $0 soft-deleted state $1, expired state $2, can't recall",
                      req.table().table_id(), is_soft_deleted_table, is_expired_table)),
                      resp, MasterErrorPB::TABLE_NOT_FOUND);
  }

  leader_lock_.AssertAcquiredForReading();

  // TODO(kedeng) : normal state need sync to HMS
  optional<string> user;
  if (rpc) {
    user.emplace(rpc->remote_user().username());
  }

  // 1. Look up the table, lock it, and then check that the user is authorized
  //    to operate on the table. Last, mark it as normal.
  scoped_refptr<TableInfo> table;
  TableMetadataLock l;
  auto authz_func = [&] (const string& username, const string& table_name, const string& owner) {
    return SetupError(authz_provider_->AuthorizeDropTable(table_name, username, username == owner),
                      resp, MasterErrorPB::NOT_AUTHORIZED);
  };
  RETURN_NOT_OK(FindLockAndAuthorizeTable(req, resp, LockMode::WRITE, authz_func, user,
                                          &table, &l, kSoftDeletedTableType));

  TRACE("Recall delete table modifying in-memory table state");
  const time_t timestamp = time(nullptr);
  string recalled_msg = "Table recalled at " + TimestampAsString(timestamp);
  l.mutable_data()->set_state(SysTablesEntryPB::RUNNING, recalled_msg);
  l.mutable_data()->set_delete_timestamp(0);
  l.mutable_data()->set_soft_deleted_reserved_seconds(UINT32_MAX);

  // 2. Look up the tablets, lock them, and mark them as normal.
  {
    TRACE("Locking tablets");
    vector<scoped_refptr<TabletInfo>> tablets;
    TabletMetadataGroupLock lock(LockMode::RELEASED);
    table->GetAllTablets(&tablets);
    lock.AddMutableInfos(tablets);
    lock.Lock(LockMode::WRITE);

    for (const auto& t : tablets) {
      t->mutable_metadata()->mutable_dirty()->set_state(
          SysTabletsEntryPB::RUNNING, recalled_msg);
      t->mutable_metadata()->mutable_dirty()->pb.set_delete_timestamp(0);
    }

    // 3. Update sys-catalog with the recalled table and tablet state.
    TRACE("Updating table and tablets from system table");
    {
      SysCatalogTable::Actions actions;
      actions.table_to_update = table;
      actions.tablets_to_update.assign(tablets.begin(), tablets.end());
      s = sys_catalog_->Write(std::move(actions));
      if (PREDICT_FALSE(!s.ok())) {
        s = s.CloneAndPrepend("an error occurred while updating the sys-catalog");
        LOG(WARNING) << s.ToString();
        CheckIfNoLongerLeaderAndSetupError(s, resp);
        return s;
      }
    }

    // 4. Remove the table from soft_deleted map to normal map.
    {
      TRACE("Moving table from soft_deleted map to normal map");
      RETURN_NOT_OK(MoveToNormalContainer(req));
    }

    // 5. Commit the dirty tablet state.
    lock.Commit();
  }

  // 6. Commit the dirty table state.
  TRACE("Committing in-memory state");
  l.Commit();

  VLOG(1) << "Recall deleted table " << req.table().table_name();
  return Status::OK();
}

Status CatalogManager::ApplyAlterSchemaSteps(
    const SysTablesEntryPB& current_pb,
    const vector<AlterTableRequestPB::Step>& steps,
    Schema* new_schema,
    ColumnId* next_col_id,
    bool* needs_range_bounds_refresh) {
  const SchemaPB& current_schema_pb = current_pb.schema();
  Schema cur_schema;
  RETURN_NOT_OK(SchemaFromPB(current_schema_pb, &cur_schema));

  SchemaBuilder builder(cur_schema);
  if (current_pb.has_next_column_id()) {
    builder.set_next_column_id(ColumnId(current_pb.next_column_id()));
  }

  for (const auto& step : steps) {
    switch (step.type()) {
      case AlterTableRequestPB::ADD_COLUMN: {
        if (!step.has_add_column()) {
          return Status::InvalidArgument("ADD_COLUMN missing column info");
        }

        ColumnSchemaPB new_col_pb = step.add_column().schema();
        if (new_col_pb.has_id()) {
          return Status::InvalidArgument("column $0: client should not specify column ID",
                                         SecureShortDebugString(new_col_pb));
        }
        RETURN_NOT_OK(ProcessColumnPBDefaults(&new_col_pb));

        // Can't accept a NOT NULL column without a default.
        ColumnSchemaBuilder csb;
        RETURN_NOT_OK(ColumnSchemaBuilderFromPB(new_col_pb, &csb));
        const auto new_col = csb.Build();
        if (!new_col.is_nullable() && !new_col.has_read_default()) {
          return Status::InvalidArgument(
              Substitute("column `$0`: NOT NULL columns must have a default", new_col.name()));
        }

        RETURN_NOT_OK(builder.AddColumn(new_col, false));
        break;
      }

      case AlterTableRequestPB::DROP_COLUMN: {
        if (!step.has_drop_column()) {
          return Status::InvalidArgument("DROP_COLUMN missing column info");
        }

        if (builder.is_key_column(step.drop_column().name())) {
          return Status::InvalidArgument("cannot remove a key column",
                                         step.drop_column().name());
        }

        RETURN_NOT_OK(builder.RemoveColumn(step.drop_column().name()));
        break;
      }
      // Remains for backwards compatibility.
      case AlterTableRequestPB::RENAME_COLUMN: {
        if (!step.has_rename_column()) {
          return Status::InvalidArgument("RENAME_COLUMN missing column info");
        }

        RETURN_NOT_OK(builder.RenameColumn(
                        step.rename_column().old_name(),
                        step.rename_column().new_name()));
        break;
      }
      case AlterTableRequestPB::ALTER_COLUMN: {
        if (!step.has_alter_column()) {
          return Status::InvalidArgument("ALTER_COLUMN missing column info");
        }
        const ColumnSchemaDelta col_delta = ColumnSchemaDeltaFromPB(step.alter_column().delta());
        RETURN_NOT_OK(builder.ApplyColumnSchemaDelta(col_delta));
        break;
      }
      default: {
        return Status::InvalidArgument("Invalid alter schema step type",
                                       SecureShortDebugString(step));
      }
    }
  }
  *new_schema = builder.Build();
  *next_col_id = builder.next_column_id();

  // KUDU-3577: check if the serialized representation of range partition keys
  // has changed after updating the schema -- the size of the 'column_is_set'
  // and the 'nullable' bitmaps might change upon adding or dropping columns
  *needs_range_bounds_refresh =
      !current_pb.partition_schema().custom_hash_schema_ranges().empty() &&
      (new_schema->has_nullables() != cur_schema.has_nullables() ||
       BitmapSize(new_schema->num_columns()) != BitmapSize(cur_schema.num_columns()));

  return Status::OK();
}

Status CatalogManager::ApplyAlterPartitioningSteps(
    const scoped_refptr<TableInfo>& table,
    const Schema& client_schema,
    const vector<AlterTableRequestPB::Step>& steps,
    TableMetadataLock* l,
    vector<scoped_refptr<TabletInfo>>* tablets_to_add,
    vector<scoped_refptr<TabletInfo>>* tablets_to_drop,
    bool* partition_schema_updated) {
  DCHECK(l);
  DCHECK(tablets_to_add);
  DCHECK(tablets_to_drop);
  DCHECK(partition_schema_updated);

  // Get the table's schema as it's known to the catalog manager.
  Schema schema;
  RETURN_NOT_OK(SchemaFromPB(l->data().pb.schema(), &schema));
  // Build current PartitionSchema for the table.
  PartitionSchema partition_schema;
  RETURN_NOT_OK(PartitionSchema::FromPB(
      l->data().pb.partition_schema(), schema, &partition_schema));
  TableInfo::TabletInfoMap existing_tablets = table->tablet_map();
  TableInfo::TabletInfoMap new_tablets;
  auto abort_mutations = MakeScopedCleanup([&new_tablets]() {
    for (const auto& e : new_tablets) {
      e.second->mutable_metadata()->AbortMutation();
    }
  });

  vector<PartitionSchema::HashSchema> range_hash_schemas;
  size_t partition_schema_updates = 0;
  for (const auto& step : steps) {
    CHECK(step.type() == AlterTableRequestPB::ADD_RANGE_PARTITION ||
          step.type() == AlterTableRequestPB::DROP_RANGE_PARTITION);
    const auto& range_bounds =
        step.type() == AlterTableRequestPB::ADD_RANGE_PARTITION
        ? step.add_range_partition().range_bounds()
        : step.drop_range_partition().range_bounds();
    RowOperationsPBDecoder decoder(&range_bounds, &client_schema, &schema, nullptr);
    vector<DecodedRowOperation> ops;
    RETURN_NOT_OK(decoder.DecodeOperations<DecoderMode::SPLIT_ROWS>(&ops));

    if (ops.size() != 2) {
      return Status::InvalidArgument(
          "expected two row operations for alter range partition step",
          SecureShortDebugString(step));
    }

    if ((ops[0].type != RowOperationsPB::RANGE_LOWER_BOUND &&
         ops[0].type != RowOperationsPB::EXCLUSIVE_RANGE_LOWER_BOUND) ||
        (ops[1].type != RowOperationsPB::RANGE_UPPER_BOUND &&
         ops[1].type != RowOperationsPB::INCLUSIVE_RANGE_UPPER_BOUND)) {
      return Status::InvalidArgument(
          "expected a lower bound and upper bound row op for alter range partition step",
          Substitute("$0, $1", ops[0].ToString(schema), ops[1].ToString(schema)));
    }

    if (ops[0].type == RowOperationsPB::EXCLUSIVE_RANGE_LOWER_BOUND) {
      RETURN_NOT_OK(partition_schema.MakeLowerBoundRangePartitionKeyInclusive(
            ops[0].split_row.get()));
    }
    if (ops[1].type == RowOperationsPB::INCLUSIVE_RANGE_UPPER_BOUND) {
      RETURN_NOT_OK(partition_schema.MakeUpperBoundRangePartitionKeyExclusive(
            ops[1].split_row.get()));
    }

    vector<Partition> partitions;
    const pair<KuduPartialRow, KuduPartialRow> range_bound =
        { *ops[0].split_row, *ops[1].split_row };
    const auto& table_wide_hash_schema = partition_schema.hash_schema();
    if (step.type() == AlterTableRequestPB::ADD_RANGE_PARTITION) {
      // Clients are free to send in information on a new partition to add
      // in a format that's used to add partitions with custom hash schemas
      // even if the hash schema for the new range is the same as the table-wide
      // hash schema. At this point it's necessary to have a clear separation
      // between ranges with custom hash schemas and ranges with the table-wide
      // hash schemas since the code below adds different records into
      // the system catalog table depending on the actual hash schema for the
      // newly added range.
      //
      // So, let's figure out whether the partition being added has a hash
      // schema that differs from the table-wide hash schema.
      bool has_custom_hash_schema = false;
      PartitionSchema::HashSchema range_hash_schema;
      if (FLAGS_enable_per_range_hash_schemas &&
          step.add_range_partition().has_custom_hash_schema()) {
        const auto& custom_hash_schema_pb =
            step.add_range_partition().custom_hash_schema().hash_schema();
        RETURN_NOT_OK(PartitionSchema::ExtractHashSchemaFromPB(
          schema, custom_hash_schema_pb, &range_hash_schema));
        has_custom_hash_schema = table_wide_hash_schema != range_hash_schema;
      }

      if (!has_custom_hash_schema) {
        RETURN_NOT_OK(partition_schema.CreatePartitions(
            {}, { range_bound }, schema, &partitions));
      } else {
        if (table_wide_hash_schema.size() != range_hash_schema.size()) {
          return Status::NotSupported(
              "varying number of hash dimensions per range is not yet supported");
        }
        const Schema schema = client_schema.CopyWithColumnIds();
        RETURN_NOT_OK(PartitionSchema::ValidateHashSchema(schema, range_hash_schema));
        RETURN_NOT_OK(partition_schema.CreatePartitionsForRange(
            range_bound, range_hash_schema, schema, &partitions));

        // Add information on the new range with custom hash schema into the
        // PartitionSchema for the table stored in the system catalog.
        auto* p = l->mutable_data()->pb.mutable_partition_schema();
        auto* range = p->add_custom_hash_schema_ranges();
        RowOperationsPBEncoder encoder(range->mutable_range_bounds());
        encoder.Add(RowOperationsPB::RANGE_LOWER_BOUND, range_bound.first);
        encoder.Add(RowOperationsPB::RANGE_UPPER_BOUND, range_bound.second);
        for (const auto& hash_dimension : range_hash_schema) {
          auto* hash_dimension_pb = range->add_hash_schema();
          hash_dimension_pb->set_num_buckets(hash_dimension.num_buckets);
          hash_dimension_pb->set_seed(hash_dimension.seed);
          for (const auto& column_id : hash_dimension.column_ids) {
            hash_dimension_pb->add_columns()->set_id(column_id);
          }
        }
        ++partition_schema_updates;
      }
    } else {
      DCHECK_EQ(AlterTableRequestPB::DROP_RANGE_PARTITION, step.type());
      if (!FLAGS_enable_per_range_hash_schemas ||
          !partition_schema.HasCustomHashSchemas()) {
        RETURN_NOT_OK(partition_schema.CreatePartitions(
            {}, { range_bound }, schema, &partitions));
      } else {
        const Schema schema = client_schema.CopyWithColumnIds();
        PartitionSchema::HashSchema range_hash_schema;
        RETURN_NOT_OK(partition_schema.GetHashSchemaForRange(
            range_bound.first, schema, &range_hash_schema));
        RETURN_NOT_OK(partition_schema.CreatePartitionsForRange(
            range_bound, range_hash_schema, schema, &partitions));

        // The information on a range with the table-wide hash schema is not
        // present in the PartitionSchemaPB that the system catalog stores.
        // Only information on ranges with custom hash schemas is stored there.
        if (range_hash_schema != table_wide_hash_schema) {
          // If the range being dropped has a custom hash schema, update the
          // partition schema information stored in the system catalog table.
          RETURN_NOT_OK(partition_schema.DropRange(
              range_bound.first, range_bound.second, schema));
          PartitionSchemaPB ps_pb;
          RETURN_NOT_OK(partition_schema.ToPB(schema, &ps_pb));
          // Make sure exactly one range is gone.
          DCHECK_EQ(ps_pb.custom_hash_schema_ranges_size() + 1,
                    l->data().pb.partition_schema().custom_hash_schema_ranges_size());
          *(l->mutable_data()->pb.mutable_partition_schema()) = std::move(ps_pb);
          ++partition_schema_updates;
        }
      }
    }

    switch (step.type()) {
      case AlterTableRequestPB::ADD_RANGE_PARTITION: {
        for (const Partition& partition : partitions) {
          const auto& lower_bound = partition.begin();
          const auto& upper_bound = partition.end();

          // Check that the new tablet does not overlap with any of the existing
          // tablets. Since the elements of 'existing_tablets' are ordered by
          // the tablets' lower bounds, the iterator points at the tablet
          // directly *after* the lower bound or to existing_tablets.end()
          // if such a tablet does not exist.
          const auto existing_iter = existing_tablets.upper_bound(lower_bound);
          if (existing_iter != existing_tablets.end()) {
            TabletMetadataLock metadata(existing_iter->second.get(),
                                        LockMode::READ);
            const auto& p = metadata.data().pb.partition();
            const auto p_begin = Partition::StringToPartitionKey(
                p.partition_key_start(), p.hash_buckets_size());
            // Check for the overlapping ranges.
            if (upper_bound.empty() || p_begin < upper_bound) {
              return Status::InvalidArgument(
                  "new range partition conflicts with existing one",
                  partition_schema.RangePartitionDebugString(*ops[0].split_row,
                                                             *ops[1].split_row));
            }
          }
          // This is the case when there is an existing tablet with the lower
          // bound being less or equal to the lower bound of the new tablet to
          // create. This cannot be the case of an empty 'existing_tablets'
          // container (otherwise, existing_tablets.end() would be equal to
          // existing_tablets.begin()), so it's safe to decrement the iterator
          // (i.e. call std::prev() on it) and de-reference it.
          if (existing_iter != existing_tablets.begin()) {
            TabletMetadataLock metadata(std::prev(existing_iter)->second.get(),
                                        LockMode::READ);
            const auto& p = metadata.data().pb.partition();
            const auto p_begin = Partition::StringToPartitionKey(
                p.partition_key_start(), p.hash_buckets_size());
            const auto p_end = Partition::StringToPartitionKey(
                p.partition_key_end(), p.hash_buckets_size());
            // Check for the exact match of ranges.
            if (lower_bound == p_begin && upper_bound == p_end) {
              return Status::AlreadyPresent(
                  "range partition already exists",
                  partition_schema.RangePartitionDebugString(*ops[0].split_row,
                                                             *ops[1].split_row));
            }
            // Check for the overlapping ranges.
            if (p_end.empty() || p_end > lower_bound) {
              return Status::InvalidArgument(
                  "new range partition conflicts with existing one",
                  partition_schema.RangePartitionDebugString(*ops[0].split_row,
                                                             *ops[1].split_row));
            }
          }

          // Check that the new tablet doesn't overlap with any other new tablets.
          auto new_iter = new_tablets.upper_bound(lower_bound);
          if (new_iter != new_tablets.end()) {
            // Check for the overlapping ranges.
            const auto& p = new_iter->second->mutable_metadata()->dirty().pb.partition();
            const auto p_begin = Partition::StringToPartitionKey(
                p.partition_key_start(), p.hash_buckets_size());
            if (upper_bound.empty() || p_begin < upper_bound) {
              return Status::InvalidArgument(
                  "new range partition conflicts with another newly added one",
                  partition_schema.RangePartitionDebugString(*ops[0].split_row,
                                                             *ops[1].split_row));
            }
          }
          if (new_iter != new_tablets.begin()) {
            const auto& p = std::prev(new_iter)->second->mutable_metadata()->dirty().pb.partition();
            const auto p_begin = Partition::StringToPartitionKey(
                p.partition_key_start(), p.hash_buckets_size());
            const auto p_end = Partition::StringToPartitionKey(
                p.partition_key_end(), p.hash_buckets_size());
            // Check for the exact match of ranges.
            if (lower_bound == p_begin && upper_bound == p_end) {
              return Status::AlreadyPresent(
                  "new range partition duplicates another newly added one",
                  partition_schema.RangePartitionDebugString(*ops[0].split_row,
                                                             *ops[1].split_row));
            }
            // Check for the overlapping ranges.
            if (p_end.empty() || p_end > lower_bound) {
              return Status::InvalidArgument(
                  "new range partition conflicts with another newly added one",
                  partition_schema.RangePartitionDebugString(*ops[0].split_row,
                                                             *ops[1].split_row));
            }
          }

          const optional<string> dimension_label =
              step.add_range_partition().has_dimension_label()
                  ? make_optional(step.add_range_partition().dimension_label())
                  : nullopt;
          PartitionPB partition_pb;
          partition.ToPB(&partition_pb);
          new_tablets.emplace(lower_bound,
                              CreateTabletInfo(table, partition_pb, dimension_label));
        }
        break;
      }

      case AlterTableRequestPB::DROP_RANGE_PARTITION: {
        for (const Partition& partition : partitions) {
          const auto& lower_bound = partition.begin();
          const auto& upper_bound = partition.end();

          // Iter points to the tablet if it exists, or the next tablet, or the end.
          auto existing_iter = existing_tablets.lower_bound(lower_bound);
          auto new_iter = new_tablets.lower_bound(lower_bound);

          bool found_existing = false;
          bool found_new = false;

          if (existing_iter != existing_tablets.end()) {
            TabletMetadataLock metadata(existing_iter->second.get(), LockMode::READ);
            const auto& p = metadata.data().pb.partition();
            const auto p_begin = Partition::StringToPartitionKey(
                p.partition_key_start(), p.hash_buckets_size());
            const auto p_end = Partition::StringToPartitionKey(
                p.partition_key_end(), p.hash_buckets_size());
            found_existing = p_begin == lower_bound && p_end == upper_bound;
          }
          if (new_iter != new_tablets.end()) {
            const auto& p = new_iter->second->mutable_metadata()->dirty().pb.partition();
            const auto p_begin = Partition::StringToPartitionKey(
                p.partition_key_start(), p.hash_buckets_size());
            const auto p_end = Partition::StringToPartitionKey(
                p.partition_key_end(), p.hash_buckets_size());
            found_new = p_begin == lower_bound && p_end == upper_bound;
          }

          DCHECK(!found_existing || !found_new);
          if (found_existing) {
            tablets_to_drop->emplace_back(existing_iter->second);
            existing_tablets.erase(existing_iter);
          } else if (found_new) {
            new_iter->second->mutable_metadata()->AbortMutation();
            new_tablets.erase(new_iter);
          } else {
            return Status::InvalidArgument("no range partition to drop",
                partition_schema.RangePartitionDebugString(*ops[0].split_row,
                                                           *ops[1].split_row));
          }
        }
        break;
      }
      default: {
        return Status::InvalidArgument("unknown alter table range partitioning step",
                                       SecureShortDebugString(step));
      }
    }
  }

  for (auto& tablet : new_tablets) {
    tablets_to_add->emplace_back(std::move(tablet.second));
  }
  abort_mutations.cancel();
  *partition_schema_updated = partition_schema_updates > 0;
  return Status::OK();
}

Status CatalogManager::AlterTableHelper(const AlterTableRequestPB& req,
                                        AlterTableResponsePB* resp,
                                        rpc::RpcContext* rpc,
                                        const optional<string>& username,
                                        AlterType alter_type) {
  Status s;
  if (alter_type == AlterType::kNormal) {
    bool is_soft_deleted_table = false;
    bool is_expired_table = false;
    s = GetTableStates(req.table(), kAllTableType, &is_soft_deleted_table, &is_expired_table);
    // Alter soft_deleted table is not allowed, unless we have a reason to force a alter,
    // such as turning off compaction for a soft-deleted table.
    if (s.ok() && is_soft_deleted_table) {
      return SetupError(
          Status::InvalidArgument(Substitute("soft_deleted table $0 should not be altered",
                                             req.table().table_name())),
          resp, MasterErrorPB::TABLE_SOFT_DELETED);
    }
  }

  leader_lock_.AssertAcquiredForReading();

  if (req.modify_external_catalogs()) {
    // If the HMS integration is enabled, wait for the notification log listener
    // to catch up. This reduces the likelihood of attempting to apply an
    // alteration to a table which has just been renamed or deleted through the HMS.
    RETURN_NOT_OK(WaitForNotificationLogListenerCatchUp(resp, rpc));
  }

  optional<const string> user;
  if (rpc) {
    user.emplace(rpc->remote_user().username());
  } else if (username) {
    user.emplace(*username);
  }
  // If the HMS integration is enabled, the alteration includes a table
  // rename and the table should be altered in the HMS, then don't directly
  // rename the table in the Kudu catalog. Instead, rename the table
  // in the HMS and wait for the notification log listener to apply
  // that event to the catalog. By 'serializing' the rename through the
  // HMS, race conditions are avoided.
  if (hms_catalog_ && req.has_new_table_name() && req.modify_external_catalogs()) {
    // Look up the table, lock it and then check that the user is authorized
    // to operate on the table.
    scoped_refptr<TableInfo> table;
    TableMetadataLock l;
    string normalized_new_table_name = NormalizeTableName(req.new_table_name());
    auto authz_func = [&](const string& username,
                          const string& table_name,
                          const string& owner) {
      return SetupError(authz_provider_->AuthorizeAlterTable(table_name,
                                                             normalized_new_table_name,
                                                             username, username == owner),
                        resp, MasterErrorPB::NOT_AUTHORIZED);
    };
    RETURN_NOT_OK(FindLockAndAuthorizeTable(
        req, resp, LockMode::READ, authz_func, user, &table, &l));
    RETURN_NOT_OK(CheckIfTableDeletedOrNotRunning(&l, resp));

    // The HMS allows renaming a table to the same name (ALTER TABLE t RENAME TO t),
    // however Kudu does not, so we must enforce this constraint ourselves before
    // altering the table in the HMS. The comparison is on the non-normalized
    // table names, since we want to allow changing the case of a table name.
    if (l.data().name() == normalized_new_table_name) {
      return SetupError(
          Status::AlreadyPresent(Substitute("table $0 already exists with id $1",
              normalized_new_table_name, table->id())),
          resp, MasterErrorPB::TABLE_ALREADY_PRESENT);
    }

    Schema schema;
    RETURN_NOT_OK(SchemaFromPB(l.data().pb.schema(), &schema));

    // Rename the table in the HMS.
    s = hms_catalog_->AlterTable(table->id(),
                                 l.data().name(),
                                 normalized_new_table_name,
                                 GetClusterId(),
                                 l.data().owner(),
                                 schema,
                                 l.data().comment());
    if (PREDICT_TRUE(s.ok())) {
      LOG(INFO) << Substitute("renamed table $0 in HMS: new name $1",
                              table->ToString(), normalized_new_table_name);
    } else {
      LOG(WARNING) << Substitute(
          "failed to rename table $0 in HMS: new name $1: $2",
          table->ToString(), normalized_new_table_name, s.ToString());
    }
    RETURN_NOT_OK(SetupError(
        std::move(s), resp, MasterErrorPB::HIVE_METASTORE_ERROR));

    // Unlock the table, and wait for the notification log listener to handle
    // the alter table event.
    l.Unlock();
    RETURN_NOT_OK(WaitForNotificationLogListenerCatchUp(resp, rpc));

    // Finally, apply the remaining schema and partitioning alterations to the
    // local catalog. Since Kudu holds the canonical version of table schemas
    // and partitions the HMS is not updated first.
    //
    // Note that we pass empty user to AlterTable() to skip the authorization
    // validation since we already perform authorization before making any
    // changes to the HMS. Moreover, even though a table renaming could happen
    // before the remaining schema and partitioning alterations taking place,
    // it is ideal from the users' point of view, to not authorize against the
    // new table name arose from other RPCs.
    AlterTableRequestPB r(req);
    r.mutable_table()->clear_table_name();
    r.mutable_table()->set_table_id(table->id());
    r.clear_new_table_name();

    return AlterTable(r, resp,
                      /*hms_notification_log_event_id=*/nullopt,
                      /*user=*/nullopt);
  }

  return AlterTable(req, resp, /*hms_notification_log_event_id=*/nullopt, user);
}

Status CatalogManager::AlterTableRpc(const AlterTableRequestPB& req,
                                     AlterTableResponsePB* resp,
                                     rpc::RpcContext* rpc,
                                     AlterType alter_type) {
  LOG(INFO) << Substitute("Servicing AlterTable request from $0:\n$1",
                          RequestorString(rpc), SecureShortDebugString(req));
  return AlterTableHelper(req, resp, rpc, nullopt, alter_type);
}

Status CatalogManager::AlterTableWithUser(const AlterTableRequestPB& req,
                                         AlterTableResponsePB* resp,
                                         const optional<string>& user,
                                         AlterType alter_type) {
  LOG(INFO) << Substitute("Servicing AlterTable request from $0:\n$1",
                          user ? *user : "<default>", SecureShortDebugString(req));
  return AlterTableHelper(req, resp, nullptr, user, alter_type);
}

Status CatalogManager::AlterTableHms(const string& table_id,
                                     const string& table_name,
                                     const optional<string>& new_table_name,
                                     const optional<string>& new_table_owner,
                                     const optional<string>& new_table_comment,
                                     int64_t notification_log_event_id) {
  AlterTableRequestPB req;
  AlterTableResponsePB resp;
  req.mutable_table()->set_table_id(table_id);
  req.mutable_table()->set_table_name(table_name);
  if (new_table_name) {
    req.set_new_table_name(*new_table_name);
  }
  if (new_table_owner) {
    req.set_new_table_owner(*new_table_owner);
  }
  if (new_table_comment) {
    req.set_new_table_comment(*new_table_comment);
  }

  // Use empty user to skip the authorization validation since the operation
  // originates from catalog manager. Moreover, this avoids duplicate effort,
  // because we already perform authorization before making any changes to the HMS.
  RETURN_NOT_OK(AlterTable(req, &resp, notification_log_event_id, /*user=*/nullopt));

  // Update the cached HMS notification log event ID.
  DCHECK_GT(notification_log_event_id, hms_notification_log_event_id_);
  hms_notification_log_event_id_ = notification_log_event_id;

  return Status::OK();
}

Status CatalogManager::AlterTable(const AlterTableRequestPB& req,
                                  AlterTableResponsePB* resp,
                                  optional<int64_t> hms_notification_log_event_id,
                                  const optional<string>& user) {
  leader_lock_.AssertAcquiredForReading();

  // 1. Group the steps into schema altering steps and partition altering steps.
  vector<AlterTableRequestPB::Step> alter_schema_steps;
  vector<AlterTableRequestPB::Step> alter_partitioning_steps;
  for (const auto& step : req.alter_schema_steps()) {
    switch (step.type()) {
      case AlterTableRequestPB::ADD_COLUMN:
      case AlterTableRequestPB::DROP_COLUMN:
      case AlterTableRequestPB::RENAME_COLUMN:
      case AlterTableRequestPB::ALTER_COLUMN: {
        alter_schema_steps.emplace_back(step);
        break;
      }
      case AlterTableRequestPB::ADD_RANGE_PARTITION:
      case AlterTableRequestPB::DROP_RANGE_PARTITION: {
        alter_partitioning_steps.emplace_back(step);
        break;
      }
      case AlterTableRequestPB::UNKNOWN: {
        return Status::InvalidArgument("Invalid alter step type", SecureShortDebugString(step));
      }
    }
  }

  // Pre-check the modifications' validity:
  // Alterations done by admin should not be combined with other table alterations.
  bool table_limit_change = req.has_disk_size_limit() ||
                            req.has_row_count_limit();
  bool other_schema_change = req.has_new_table_name() ||
                             req.has_new_table_owner() ||
                             !req.new_extra_configs().empty() ||
                             !alter_schema_steps.empty() ||
                             !alter_partitioning_steps.empty();
  if (table_limit_change && !FLAGS_enable_table_write_limit) {
    return SetupError(Status::NotSupported(
                      "altering table limit is not supported because "
                      "--enable_table_write_limit is not enabled"),
                      resp, MasterErrorPB::UNKNOWN_ERROR);
  }
  if (table_limit_change && other_schema_change) {
    return SetupError(Status::ConfigurationError(
                      "altering table limit cannot be combined with other alterations"),
                      resp, MasterErrorPB::UNKNOWN_ERROR);
  }

  // 2. Lookup the table, verify if it exists, lock it for modification, and then
  //    checks that the user is authorized to operate on the table.
  scoped_refptr<TableInfo> table;
  TableMetadataLock l;
  auto authz_func = [&] (const string& username,
                         const string& table_name,
                         const string& owner) {
    const string new_table = req.has_new_table_name() ?
        NormalizeTableName(req.new_table_name()) : table_name;
    // Change owner requires higher level of privilege (ALL WITH GRANT OPTION,
    // or ALL + delegate admin) than other types of alter operations, so if a
    // single alter contains an owner change as well as other changes, it's
    // sufficient to authorize only the owner change.
    if (req.has_new_table_owner()) {
      return SetupError(authz_provider_->AuthorizeChangeOwner(table_name, username,
                                                              username == owner),
                        resp, MasterErrorPB::NOT_AUTHORIZED);
    }
    if (req.has_disk_size_limit() || req.has_row_count_limit()) {
      // Table limit is used to stop writing from the table owner,
      // so, the owner is disallowed to change the table limit.
      if (user && !master_->IsServiceUserOrSuperUser(*user)) {
        return SetupError(
              Status::NotAuthorized("must be a service user or "
              "a super user to modify table limit"),
              resp, MasterErrorPB::NOT_AUTHORIZED);
      }
    }
    return SetupError(authz_provider_->AuthorizeAlterTable(table_name, new_table, username,
                                                           username == owner),
                      resp, MasterErrorPB::NOT_AUTHORIZED);
  };
  RETURN_NOT_OK(FindLockAndAuthorizeTable(
      req, resp, LockMode::WRITE, authz_func, user, &table, &l));
  if (l.data().is_deleted()) {
    return SetupError(
        Status::NotFound("the table was deleted", l.data().pb.state_msg()),
        resp, MasterErrorPB::TABLE_NOT_FOUND);
  }
  l.mutable_data()->pb.set_alter_timestamp(time(nullptr));

  string normalized_table_name = NormalizeTableName(l.data().name());
  *resp->mutable_table_id() = table->id();

  // Set the table limit.
  if (table_limit_change) {
    if (req.has_disk_size_limit()) {
      if (req.disk_size_limit() == TableInfo::TABLE_WRITE_DEFAULT_LIMIT) {
        l.mutable_data()->pb.clear_table_disk_size_limit();
        LOG(INFO) << Substitute("Resetting table $0 disk_size_limit to the default setting",
                                normalized_table_name);
      } else if (req.disk_size_limit() >= 0) {
        l.mutable_data()->pb.set_table_disk_size_limit(req.disk_size_limit());
        LOG(INFO) << Substitute("Setting table $0 disk_size_limit to $1",
                                 normalized_table_name, req.disk_size_limit());
      } else {
        return SetupError(Status::InvalidArgument("disk size limit must "
            "be greater than or equal to -1"),
            resp, MasterErrorPB::UNKNOWN_ERROR);
      }
    }
    if (req.has_row_count_limit()) {
      if (req.row_count_limit() == TableInfo::TABLE_WRITE_DEFAULT_LIMIT) {
        l.mutable_data()->pb.clear_table_row_count_limit();
        LOG(INFO) << Substitute("Resetting table $0 row_count_limit to the default setting",
                                normalized_table_name);
      } else if (req.row_count_limit() >= 0) {
        l.mutable_data()->pb.set_table_row_count_limit(req.row_count_limit());
        LOG(INFO) << Substitute("Setting table $0 row_count_limit to $1",
                                 normalized_table_name, req.row_count_limit());
      } else {
        return SetupError(Status::InvalidArgument("row count limit must "
            "be greater than or equal to -1"),
            resp, MasterErrorPB::UNKNOWN_ERROR);
      }
    }
  }

  // 3. Calculate and validate new schema for the on-disk state, not persisted yet.
  Schema new_schema;
  ColumnId next_col_id = ColumnId(l.data().pb.next_column_id());

  // Apply the alter steps. Note that there may be no steps, in which case this
  // is essentialy a no-op. It's still important to execute because
  // ApplyAlterSchemaSteps populates 'new_schema', which is used below.
  TRACE("Apply alter schema");

  // KUDU-3577: 'needs_range_bounds_refresh' reflects whether it's necessary
  // to re-encode information on partition boundaries for ranges with custom
  // hash schemas in the system catalog
  bool needs_range_bounds_refresh = false;
  RETURN_NOT_OK(SetupError(
        ApplyAlterSchemaSteps(l.data().pb,
                              alter_schema_steps,
                              &new_schema,
                              &next_col_id,
                              &needs_range_bounds_refresh),
        resp, MasterErrorPB::INVALID_SCHEMA));

  DCHECK_NE(next_col_id, 0);
  DCHECK_EQ(new_schema.find_column_by_id(next_col_id),
            static_cast<int>(Schema::kColumnNotFound));

  // Just validate the schema, not the name, owner, or comment (validated below).
  RETURN_NOT_OK(SetupError(
        ValidateClientSchema(nullopt, nullopt, nullopt, new_schema),
        resp, MasterErrorPB::INVALID_SCHEMA));

  // 4. Validate and try to acquire the new table name.
  string normalized_new_table_name = NormalizeTableName(req.new_table_name());
  if (req.has_new_table_name()) {
    // Validate the new table name.
    RETURN_NOT_OK(SetupError(
          ValidateIdentifier(req.new_table_name()).CloneAndPrepend("invalid table name"),
          resp, MasterErrorPB::INVALID_SCHEMA));

    std::lock_guard catalog_lock(lock_);
    TRACE("Acquired catalog manager lock");

    // Verify that a table does not already exist with the new name. This
    // also disallows no-op renames (ALTER TABLE a RENAME TO a).
    //
    // Special case: if this is a rename of a table from a non-normalized to
    // normalized name (ALTER TABLE A RENAME to a), then allow it.
    scoped_refptr<TableInfo> other_table = FindPtrOrNull(normalized_table_names_map_,
                                                         normalized_new_table_name);
    if (other_table &&
        !(table.get() == other_table.get() && l.data().name() != normalized_new_table_name)) {
      return SetupError(
          Status::AlreadyPresent(Substitute("table $0 already exists with id $1",
              normalized_new_table_name, other_table->id())),
          resp, MasterErrorPB::TABLE_ALREADY_PRESENT);
    }

    // Reserve the new table name if possible.
    if (!InsertIfNotPresent(&reserved_normalized_table_names_, normalized_new_table_name)) {
      // ServiceUnavailable will cause the client to retry the create table
      // request. We don't want to outright fail the request with
      // 'AlreadyPresent', because a table name reservation can be rolled back
      // in the case of an error. Instead, we force the client to retry at a
      // later time.
      return SetupError(Status::ServiceUnavailable(Substitute(
              "table name $0 is already reserved", normalized_new_table_name)),
          resp, MasterErrorPB::TABLE_ALREADY_PRESENT);
    }

    l.mutable_data()->pb.set_name(normalized_new_table_name);
  }

  // Ensure that we drop our reservation upon return.
  SCOPED_CLEANUP({
    if (req.has_new_table_name()) {
      std::lock_guard l(lock_);
      CHECK_EQ(1, reserved_normalized_table_names_.erase(normalized_new_table_name));
    }
  });

  // 5. Alter the table owner.
  if (req.has_new_table_owner()) {
    RETURN_NOT_OK(SetupError(
          ValidateOwner(req.new_table_owner()).CloneAndAppend("invalid owner name"),
          resp, MasterErrorPB::INVALID_SCHEMA));

    l.mutable_data()->pb.set_owner(req.new_table_owner());
  }

  // 6. Alter the table comment.
  if (req.has_new_table_comment()) {
    RETURN_NOT_OK(SetupError(
        ValidateTableComment(req.new_table_comment()).CloneAndPrepend("invalid table comment"),
        resp, MasterErrorPB::INVALID_SCHEMA));
    l.mutable_data()->pb.set_comment(req.new_table_comment());
  }

  // 7. Alter table partitioning.
  vector<scoped_refptr<TabletInfo>> tablets_to_add;
  vector<scoped_refptr<TabletInfo>> tablets_to_drop;
  bool partition_schema_updated = false;
  if (!alter_partitioning_steps.empty()) {
    TRACE("Apply alter partitioning");
    Schema client_schema;
    RETURN_NOT_OK(SetupError(SchemaFromPB(req.schema(), &client_schema),
        resp, MasterErrorPB::UNKNOWN_ERROR));
    RETURN_NOT_OK(SetupError(ApplyAlterPartitioningSteps(
        table, client_schema, alter_partitioning_steps, &l,
        &tablets_to_add, &tablets_to_drop, &partition_schema_updated),
                             resp, MasterErrorPB::UNKNOWN_ERROR));
  }

  // 8. Alter table's replication factor.
  bool num_replicas_changed = false;
  if (req.has_num_replicas()) {
    int num_replicas = req.num_replicas();
    RETURN_NOT_OK(ValidateNumberReplicas(normalized_table_name,
                                         resp, ValidateType::kAlterTable,
                                         nullopt, num_replicas));
    if (num_replicas != l.data().pb.num_replicas()) {
      num_replicas_changed = true;
      l.mutable_data()->pb.set_num_replicas(num_replicas);
    }
  }

  // 9. Alter table's extra configuration properties.
  if (!req.new_extra_configs().empty()) {
    TRACE("Apply alter extra-config");
    // Capture the stored config before overwriting it, so one-way constraints
    // can be enforced against the change.
    const TableExtraConfigPB old_extra_config = l.data().pb.extra_config();
    Map<string, string> new_extra_configs;
    RETURN_NOT_OK(ExtraConfigPBToPBMap(old_extra_config, &new_extra_configs));
    // Merge table's extra configuration properties.
    for (const auto& config : req.new_extra_configs()) {
      new_extra_configs[config.first] = config.second;
    }
    TableExtraConfigPB new_extra_config;
    RETURN_NOT_OK(ExtraConfigPBFromPBMap(new_extra_configs, &new_extra_config));
    // Validate the batch-sizing / cell-limit constraints only when this alter
    // actually changes one of them. Otherwise a previously-valid stored
    // override would be re-rejected against the master's current flags on every
    // unrelated alter -- including the internal soft-delete/recall alters that
    // set only kudu.table.disable_compaction.
    if (ContainsKey(req.new_extra_configs(), kTableOverrideCellLimitBytes) ||
        ContainsKey(req.new_extra_configs(), kTableBatchSizing)) {
      RETURN_NOT_OK(
          ValidateBatchAndCellSizing(old_extra_config, new_extra_config));
    }
    *l.mutable_data()->pb.mutable_extra_config() = std::move(new_extra_config);
  }

  // Set to true if columns are altered, added or dropped.
  const bool has_schema_changes = !alter_schema_steps.empty();
  // Set to true if there are schema changes, the table is renamed,
  // or if any other table properties changed.
  const bool has_metadata_changes = has_schema_changes ||
      req.has_new_table_name() || req.has_new_table_owner() ||
      !req.new_extra_configs().empty() || req.has_disk_size_limit() ||
      req.has_row_count_limit() || req.has_new_table_comment() ||
      num_replicas_changed;
  // Set to true if there are partitioning changes.
  const bool has_partitioning_changes = !alter_partitioning_steps.empty() ||
      partition_schema_updated;
  // Set to true if metadata changes need to be applied to existing tablets.
  const bool has_metadata_changes_for_existing_tablets =
    has_metadata_changes && table->num_tablets() > tablets_to_drop.size();

  // Skip empty requests...
  if (!has_metadata_changes && !has_partitioning_changes) {
    return Status::OK();
  }

  // 10. Serialize the schema and increment the version number.
  if (needs_range_bounds_refresh) {
    // KUDU-3577: if necessary, re-encode the information on partition
    // boundaries for ranges with custom hash schemas
    Schema cur_schema;  // the current table schema before being altered
    RETURN_NOT_OK(SchemaFromPB(l.data().pb.schema(), &cur_schema));
    PartitionSchema partition_schema;
    RETURN_NOT_OK(PartitionSchema::FromPB(
        l.data().pb.partition_schema(), cur_schema, &partition_schema));
    RETURN_NOT_OK(partition_schema.ToPB(
        new_schema, l.mutable_data()->pb.mutable_partition_schema()));
  }
  if (has_metadata_changes_for_existing_tablets && !l.data().pb.has_fully_applied_schema()) {
    l.mutable_data()->pb.mutable_fully_applied_schema()->CopyFrom(l.data().pb.schema());
  }
  if (has_schema_changes) {
    CHECK_OK(SchemaToPB(new_schema, l.mutable_data()->pb.mutable_schema()));
  }
  if (has_metadata_changes) {
    l.mutable_data()->pb.set_version(l.mutable_data()->pb.version() + 1);
    l.mutable_data()->pb.set_next_column_id(next_col_id);
  }
  if (!tablets_to_add.empty() || has_metadata_changes_for_existing_tablets) {
    // If some tablet schemas need to be updated or there are any new tablets,
    // set the table state to ALTERING, so that IsAlterTableDone RPCs will wait
    // for the schema updates and tablets to be running.
    l.mutable_data()->set_state(SysTablesEntryPB::ALTERING,
                                Substitute("Alter Table version=$0 ts=$1",
                                           l.mutable_data()->pb.version(),
                                           LocalTimeAsString()));
  }

  const time_t timestamp = time(nullptr);
  const string deletion_msg = "Partition dropped at " + TimestampAsString(timestamp);
  TabletMetadataGroupLock tablets_to_add_lock(LockMode::WRITE);
  TabletMetadataGroupLock tablets_to_drop_lock(LockMode::RELEASED);

  // 11. Update sys-catalog with the new table schema and tablets to add/drop.
  TRACE("Updating metadata on disk");
  {
    SysCatalogTable::Actions actions;
    actions.hms_notification_log_event_id =
        std::move(hms_notification_log_event_id);
    if (!tablets_to_add.empty() || has_metadata_changes) {
      // If anything modified the table's persistent metadata, then sync it to the sys catalog.
      actions.table_to_update = table;
    }
    actions.tablets_to_add = tablets_to_add;

    tablets_to_add_lock.AddMutableInfos(tablets_to_add);
    tablets_to_drop_lock.AddMutableInfos(tablets_to_drop);
    tablets_to_drop_lock.Lock(LockMode::WRITE);
    for (auto& tablet : tablets_to_drop) {
      tablet->mutable_metadata()->mutable_dirty()->set_state(
          SysTabletsEntryPB::DELETED, deletion_msg);
      tablet->mutable_metadata()->mutable_dirty()->pb.set_delete_timestamp(timestamp);
    }
    actions.tablets_to_update = tablets_to_drop;

    Status s = sys_catalog_->Write(std::move(actions));
    if (PREDICT_FALSE(!s.ok())) {
      s = s.CloneAndPrepend("an error occurred while updating the sys-catalog");
      LOG(WARNING) << s.ToString();
      CheckIfNoLongerLeaderAndSetupError(s, resp);
      return s;
    }
  }

  // 12. Commit the in-memory state.
  TRACE("Committing alterations to in-memory state");
  // Decide which dropped tablets to keep for CDC before the drop is visible,
  // so that neither a maintenance pass nor a tablet report treats them as gone
  // in between.
  vector<bool> retained_for_cdc;
  retained_for_cdc.reserve(tablets_to_drop.size());
  for (const auto& tablet : tablets_to_drop) {
    retained_for_cdc.push_back(RetainDroppedTabletForCDC(tablet->id()));
  }
  {
    // Commit new tablet in-memory state. This doesn't require taking the global
    // lock since the new tablets are not yet visible, because they haven't been
    // added to the table or tablet index.
    tablets_to_add_lock.Commit();

    // Take the global catalog manager lock in order to modify the global table
    // and tablets indices.
    std::lock_guard lock(lock_);
    if (req.has_new_table_name()) {
      if (normalized_table_names_map_.erase(normalized_table_name) != 1) {
        LOG(FATAL) << "Could not remove table " << table->ToString()
                   << " from map in response to AlterTable request: "
                   << SecureShortDebugString(req);
      }
      InsertOrDie(&normalized_table_names_map_, normalized_new_table_name, table);

      // Alter the table name in the attributes of the metrics.
      table->UpdateMetricsAttrs(normalized_new_table_name);
    }

    // Insert new tablets into the global tablet map. After this, the tablets
    // will be visible in GetTabletLocations RPCs.
    for (const auto& tablet : tablets_to_add) {
      InsertOrDie(&tablet_map_, tablet->id(), tablet);
    }
  }

  // Add and remove new tablets from the table. This makes the tablets visible
  // to GetTableLocations RPCs. This doesn't need to happen under the global
  // lock, since:
  //  * clients can not know the new tablet IDs, so GetTabletLocations RPCs
  //    are impossible.
  //  * the new tablets can not heartbeat yet, since they don't get created
  //    until further down.
  //
  // We acquire new READ locks for tablets_to_add because we've already
  // committed our WRITE locks above, and reordering the operations such that
  // the WRITE locks could be reused would open a short window wherein
  // uninitialized tablet state is published to the world.
  for (const auto& tablet : tablets_to_add) {
    tablet->metadata().ReadLock();
  }
  table->AddRemoveTablets(tablets_to_add, tablets_to_drop);
  for (const auto& tablet : tablets_to_add) {
    tablet->metadata().ReadUnlock();
  }

  // Commit state change for dropped tablets. This comes after removing the
  // tablets from their associated tables so that if a GetTableLocations or
  // GetTabletLocations returns a deleted tablet, the retry will never include
  // the tablet again.
  tablets_to_drop_lock.Commit();
  if (PREDICT_FALSE(FLAGS_catalog_manager_inject_latency_drop_partition_ms > 0) &&
      !tablets_to_drop.empty()) {
    SleepFor(MonoDelta::FromMilliseconds(FLAGS_catalog_manager_inject_latency_drop_partition_ms));
  }

  // CDC: eagerly register new tablets with any active streams that cover this
  // table. This is done AFTER the sys_catalog write (tablets are durable) and
  // after table->AddRemoveTablets (tablets visible to GetTableLocations). The
  // checkpoint rows therefore exist before any client can observe the new
  // partition and write to it, ensuring WAL retention from op_index=0 before
  // the first op is written. The barrier RPC itself is a no-op at this point
  // (the tablet has no consensus state yet: SendAlterTableRequest runs below),
  // but the maintenance loop sends it once the tablet is running.
  // Best-effort: RegisterNewTabletsWithCDCStreams logs failures and continues;
  // ReconcileNewPartitionsForCDCStreams self-heals on the next pass, including
  // after master failover.
  //
  // The injection flag allows tests to suppress the eager path to exercise only
  // the maintenance-loop self-heal (ReconcileNewPartitionsForCDCStreams).
  if (!tablets_to_add.empty() &&
      !FLAGS_cdc_skip_eager_partition_register_for_tests) {
    RegisterNewTabletsWithCDCStreams(table->id(), tablets_to_add);
  }

  // If there are schema changes or the owner or comment changed, then update the
  // entry in the Hive Metastore. This is done on a best-effort basis, since Kudu
  // is the source of truth for table schema information, and the table has already
  // been altered in the Kudu catalog via the successful sys-table write above.
  if (hms_catalog_ && (has_schema_changes ||
      req.has_new_table_owner() || req.has_new_table_comment())) {
    // Sanity check: if there are schema changes then this is necessarily not a
    // table rename, since we split out the rename portion into its own
    // 'transaction' which is serialized through the HMS.
    DCHECK(!req.has_new_table_name());
    auto s = hms_catalog_->AlterTable(
        table->id(), normalized_table_name, normalized_table_name,
        GetClusterId(), l.mutable_data()->owner(), new_schema, l.mutable_data()->comment());
    if (PREDICT_TRUE(s.ok())) {
      LOG(INFO) << Substitute(
          "altered HMS schema for table $0", table->ToString());
    } else {
      LOG(WARNING) << Substitute(
          "failed to alter HMS schema for table $0, "
          "HMS schema information will be stale: $1",
          table->ToString(), s.ToString());
    }
  }

  if (!tablets_to_add.empty() || has_metadata_changes || partition_schema_updated) {
    l.Commit();
  } else {
    l.Unlock();
  }

  SendAlterTableRequest(table);
  for (size_t i = 0; i < tablets_to_drop.size(); ++i) {
    const auto& tablet = tablets_to_drop[i];
    if (retained_for_cdc[i]) {
      SendCDCDroppedTabletFence(tablet->id());
      continue;
    }
    TabletMetadataLock l(tablet.get(), LockMode::READ);
    SendDeleteTabletRequest(tablet, l, deletion_msg);
  }

  // 13. Invalidate/purge corresponding entries in the table locations cache.
  if (table_locations_cache_ &&
      (!tablets_to_add.empty() || !tablets_to_drop.empty())) {
    table_locations_cache_->Remove(table->id());
  }

  // Update table's schema related metrics after being altered.
  table->UpdateSchemaMetrics();

  background_tasks_->Wake();
  return Status::OK();
}

Status CatalogManager::IsAlterTableDone(const IsAlterTableDoneRequestPB* req,
                                        IsAlterTableDoneResponsePB* resp,
                                        const optional<string>& user) {
  leader_lock_.AssertAcquiredForReading();

  // 1. Lookup the table, verify if it exists, and then check that
  //    the user is authorized to operate on the table.
  scoped_refptr<TableInfo> table;
  TableMetadataLock l;
  auto authz_func = [&] (const string& username, const string& table_name, const string& owner) {
    return SetupError(authz_provider_->AuthorizeGetTableMetadata(table_name, username,
                                                                 username == owner),
                      resp, MasterErrorPB::NOT_AUTHORIZED);
  };
  RETURN_NOT_OK(FindLockAndAuthorizeTable(
      *req, resp, LockMode::READ, authz_func, user, &table, &l, kNormalTableType));
  RETURN_NOT_OK(CheckIfTableDeletedOrNotRunning(&l, resp));

  // 2. Verify if the alter is in-progress
  TRACE("Verify if there is an alter operation in progress for $0", table->ToString());
  resp->set_schema_version(l.data().pb.version());
  resp->set_done(l.data().pb.state() != SysTablesEntryPB::ALTERING);

  return Status::OK();
}

Status CatalogManager::GetTableSchema(const GetTableSchemaRequestPB* req,
                                      GetTableSchemaResponsePB* resp,
                                      const optional<string>& user,
                                      const TokenSigner* token_signer,
                                      TableInfoMapType map_type) {
  leader_lock_.AssertAcquiredForReading();

  // Lookup the table, verify if it exists, and then check that
  // the user is authorized to operate on the table.
  scoped_refptr<TableInfo> table;
  TableMetadataLock l;

  auto authz_func = [&] (const string& username, const string& table_name, const string& owner) {
    return SetupError(authz_provider_->AuthorizeGetTableMetadata(table_name, username,
                                                                 username == owner),
                      resp, MasterErrorPB::NOT_AUTHORIZED);
  };
  RETURN_NOT_OK(FindLockAndAuthorizeTable(*req, resp, LockMode::READ, authz_func, user,
                                          &table, &l, map_type));
  RETURN_NOT_OK(CheckIfTableDeletedOrNotRunning(&l, resp));

  // If fully_applied_schema is set, use it, since an alter is in progress.
  CHECK(!l.data().pb.has_fully_applied_schema() ||
        (l.data().pb.state() == SysTablesEntryPB::ALTERING));
  const SchemaPB& schema_pb = l.data().pb.has_fully_applied_schema() ?
      l.data().pb.fully_applied_schema() : l.data().pb.schema();

  if (token_signer && user) {
    TablePrivilegePB table_privilege;
    table_privilege.set_table_id(table->id());
    RETURN_NOT_OK(SetupError(authz_provider_->FillTablePrivilegePB(l.data().name(), *user,
                                                         *user == l.data().owner(),
                                                         schema_pb, &table_privilege),
                   resp, MasterErrorPB::UNKNOWN_ERROR));
    if (FLAGS_enable_table_write_limit &&
        PREDICT_FALSE(IsTableWriteDisabled(table, l.data().name()))) {
      table_privilege.clear_insert_privilege();
      table_privilege.clear_update_privilege();
    }
    security::SignedTokenPB authz_token;
    RETURN_NOT_OK(token_signer->GenerateAuthzToken(
        *user, std::move(table_privilege), &authz_token));
    *resp->mutable_authz_token() = std::move(authz_token);
  }
  resp->mutable_schema()->CopyFrom(schema_pb);
  resp->set_num_replicas(l.data().pb.num_replicas());
  resp->set_table_id(table->id());
  resp->mutable_partition_schema()->CopyFrom(l.data().pb.partition_schema());
  resp->set_table_name(l.data().pb.name());
  resp->set_owner(l.data().pb.owner());
  resp->set_comment(l.data().pb.comment());

  return ExtraConfigPBToPBMap(l.data().pb.extra_config(), resp->mutable_extra_configs());
}

Status CatalogManager::ListInFlightTables(const ListInFlightTablesRequestPB* /*req*/,
                                          ListInFlightTablesResponsePB* resp) {
  for (const auto& table_entry : table_ids_map_) {
    scoped_refptr<TableInfo> table = table_entry.second;
    TableMetadataLock table_lock(table.get(), LockMode::READ);
    if (table_lock.data().is_deleted()) {
      continue;
    }
    vector<scoped_refptr<TabletInfo>> tablets;
    table->GetAllTablets(&tablets);
    uint32 num_tablets_in_flight = 0;
    for (const auto& tablet : tablets) {
      TabletMetadataLock tablet_lock(tablet.get(), LockMode::READ);
      if (tablet_lock.data().is_creating()) {
        num_tablets_in_flight++;
      }
    }
    // Creating a table has 2 steps. The first step is to create the metadata
    // of the table in the catalog manager and after that the status of the table
    // will be 'RUNNING'. The second step is to create all replicas of the table
    // asynchronously.
    // The table is in the process of being created or altered when the number
    // of in-flight tablets is not 0.
    if (num_tablets_in_flight == 0) {
      continue;
    }

    ListInFlightTablesResponsePB::TableInfo* table_info = resp->add_tables();
    table_info->set_id(table->id());
    table_info->set_name(table_lock.data().name());
    table_info->set_num_tablets(tablets.size());
    table_info->set_num_tablets_in_flight(num_tablets_in_flight);
    table_info->set_state(table_lock.data().pb.state());
  }
  return Status::OK();
}

Status CatalogManager::ListTables(const ListTablesRequestPB* req,
                                  ListTablesResponsePB* resp,
                                  const optional<string>& user) {
  leader_lock_.AssertAcquiredForReading();

  vector<scoped_refptr<TableInfo>> tables_info;
  {
    bool show_soft_deleted = false;
    if (req->has_show_soft_deleted()) {
      show_soft_deleted = req->show_soft_deleted();
    }
    shared_lock l(lock_);
    if (show_soft_deleted) {
      for (const auto& entry : soft_deleted_table_names_map_) {
        tables_info.emplace_back(entry.second);
      }
    } else {
      for (const auto& entry : normalized_table_names_map_) {
        tables_info.emplace_back(entry.second);
      }
    }
  }
  unordered_set<int> table_types;
  for (auto idx = 0; idx < req->type_filter_size(); ++idx) {
    table_types.emplace(req->type_filter(idx));
  }
  if (table_types.empty()) {
    // The default behavior is to list only user tables (that's backwards
    // compatible).
    table_types.emplace(TableTypePB::DEFAULT_TABLE);
  }
  unordered_map<string, scoped_refptr<TableInfo>> table_info_by_name;
  unordered_map<string, bool> table_owner_map;
  for (const auto& table_info : tables_info) {
    TableMetadataLock ltm(table_info.get(), LockMode::READ);
    const auto& table_data = ltm.data();
    // Don't list tables that aren't running
    if (!table_data.is_running()) {
      continue;
    }
    // The table type might be unset in the data stored in the system catalog.
    const auto table_type = table_data.pb.has_table_type()
        ? table_data.pb.table_type() : TableTypePB::DEFAULT_TABLE;
    if (!ContainsKey(table_types, table_type)) {
      continue;
    }

    const string& table_name = table_data.name();
    const string& owner = table_data.owner();
    if (req->has_name_filter()) {
      size_t found = table_name.find(req->name_filter());
      if (found == string::npos) {
        continue;
      }
    }
    InsertOrUpdate(&table_info_by_name, table_name, table_info);
    if (user) {
      EmplaceIfNotPresent(&table_owner_map, table_name, owner == *user);
    }
  }

  MAYBE_INJECT_FIXED_LATENCY(FLAGS_catalog_manager_inject_latency_list_authz_ms);
  bool checked_table_names = false;
  if (user) {
    RETURN_NOT_OK(authz_provider_->AuthorizeListTables(
        *user, &table_owner_map, &checked_table_names));
  }

  // If we checked privileges, do another pass over the tables to filter out
  // any that may have been altered while authorizing.
  if (checked_table_names) {
    for (const auto& table_owner_pair : table_owner_map) {
      const auto& table_name = table_owner_pair.first;
      const auto& table_info = FindOrDie(table_info_by_name, table_name);
      TableMetadataLock ltm(table_info.get(), LockMode::READ);
      if (!ltm.data().is_running()) continue;

      // If we have a different table name than expected, there was a table
      // rename and we shouldn't show the table.
      if (table_name != ltm.data().name()) {
        continue;
      }
      FillListTablesResponse(table_name, table_info, ltm.data().pb.num_replicas(),
                             req->list_tablet_with_partition(), resp);
    }
  } else {
    // Otherwise, pass all tables through.
    for (const auto& name_and_table_info : table_info_by_name) {
      const auto& table_name = name_and_table_info.first;
      const auto& table_info = name_and_table_info.second;
      TableMetadataLock ltm(table_info.get(), LockMode::READ);
      FillListTablesResponse(table_name, table_info, ltm.data().pb.num_replicas(),
                             req->list_tablet_with_partition(), resp);
    }
  }
  return Status::OK();
}

void CatalogManager::FillListTablesResponse(const string& table_name,
                                            const scoped_refptr<TableInfo>& table_info,
                                            int replica_num,
                                            bool list_tablet_with_partition,
                                            ListTablesResponsePB* resp) {
  ListTablesResponsePB::TableInfo* table = resp->add_tables();
  table->set_id(table_info->id());
  table->set_name(table_name);
  table->set_live_row_count(table_info->GetMetrics()->live_row_count->value());
  table->set_num_tablets(table_info->num_tablets());
  table->set_num_replicas(replica_num);
  if (list_tablet_with_partition) {
    const auto& tablet_map = table_info->tablet_map();
    for (const auto& tablet : tablet_map) {
      ListTablesResponsePB::TabletWithPartition* tablet_with_partition =
          table->add_tablet_with_partition();
      TabletMetadataLock t(tablet.second.get(), LockMode::READ);
      tablet_with_partition->set_tablet_id(tablet.second->id());
      tablet_with_partition->mutable_partition()->CopyFrom(
          tablet.second->metadata().state().pb.partition());
    }
  }
}
Status CatalogManager::GetTableStatistics(const GetTableStatisticsRequestPB* req,
                                          GetTableStatisticsResponsePB* resp,
                                          const optional<string>& user) {
  leader_lock_.AssertAcquiredForReading();

  scoped_refptr<TableInfo> table;
  TableMetadataLock l;
  auto authz_func = [&] (const string& username, const string& table_name, const string& owner) {
      return SetupError(authz_provider_->AuthorizeGetTableStatistics(table_name, username,
                                                                     username == owner),
                        resp, MasterErrorPB::NOT_AUTHORIZED);
  };
  RETURN_NOT_OK(FindLockAndAuthorizeTable(*req, resp, LockMode::READ, authz_func, user,
                                          &table, &l));

  if (PREDICT_FALSE(FLAGS_mock_table_metrics_for_testing)) {
    if (FLAGS_catalog_manager_support_on_disk_size) {
      resp->set_on_disk_size(FLAGS_on_disk_size_for_testing);
    }
    if (FLAGS_catalog_manager_support_live_row_count) {
      resp->set_live_row_count(FLAGS_live_row_count_for_testing);
    }
  } else {
    if (table->GetMetrics()->TableSupportsOnDiskSize()) {
      resp->set_on_disk_size(table->GetMetrics()->on_disk_size->value());
    }
    if (table->GetMetrics()->TableSupportsLiveRowCount()) {
      resp->set_live_row_count(table->GetMetrics()->live_row_count->value());
    }
  }
  if (FLAGS_enable_table_write_limit) {
    if (l.data().pb.has_table_disk_size_limit()) {
      resp->set_disk_size_limit(l.data().pb.table_disk_size_limit());
    } else {
      resp->set_disk_size_limit(TableInfo::TABLE_WRITE_DEFAULT_LIMIT);
    }
    if (l.data().pb.has_table_row_count_limit()) {
      resp->set_row_count_limit(l.data().pb.table_row_count_limit());
    } else {
      resp->set_row_count_limit(TableInfo::TABLE_WRITE_DEFAULT_LIMIT);
    }
  }

  if (req->include_tablet_statistics()) {
    const auto tablet_map = table->tablet_map();
    for (const auto& entry : tablet_map) {
      const auto& tablet = entry.second;
      TabletMetadataLock tablet_lock(tablet.get(), LockMode::READ);
      if (tablet_lock.data().is_deleted()) {
        continue;
      }

      auto* tablet_stats = resp->add_tablet_statistics();
      tablet_stats->set_tablet_id(tablet->id());
      const auto stats = tablet->GetStats();
      if (stats.has_on_disk_size()) {
        tablet_stats->set_on_disk_size(stats.on_disk_size());
      }
      if (stats.has_live_row_count()) {
        tablet_stats->set_live_row_count(stats.live_row_count());
      }
    }
  }

  return Status::OK();
}

bool CatalogManager::IsTableWriteDisabled(const scoped_refptr<TableInfo>& table,
                                          const string& table_name) {
  uint64_t table_disk_size = 0;
  uint64_t table_rows = 0;
  if (table->GetMetrics()->TableSupportsOnDiskSize()) {
    table_disk_size = table->GetMetrics()->on_disk_size->value();
  }
  if (table->GetMetrics()->TableSupportsLiveRowCount()) {
    table_rows = table->GetMetrics()->live_row_count->value();
  }
  bool disallow_write = false;
  int64_t table_disk_size_limit = TableInfo::TABLE_WRITE_DEFAULT_LIMIT;
  int64_t table_rows_limit = TableInfo::TABLE_WRITE_DEFAULT_LIMIT;
  {
    // Release the table_lock in time
    TableMetadataLock table_lock(table.get(), LockMode::READ);
    const auto& pb = table_lock.data().pb;

    // If we are approaching the limit target of the table, we treat it
    // as limit reached, because here depends on authz token to disable
    // writing, and authz token has a fixed expiration time. We cannot
    // disable write immediately.
    if (pb.has_table_disk_size_limit()) {
      table_disk_size_limit = pb.table_disk_size_limit();
      disallow_write = static_cast<double>(table_disk_size) >=
          (static_cast<double>(table_disk_size_limit) * FLAGS_table_write_limit_ratio);
    }
    if (pb.has_table_row_count_limit()) {
      table_rows_limit = pb.table_row_count_limit();
      disallow_write |= static_cast<double>(table_rows) >=
          (static_cast<double>(table_rows_limit) * FLAGS_table_write_limit_ratio);
    }
  }

  if (disallow_write) {
    // The writing into the table is disallowed.
    LOG(INFO) << Substitute("table $0 row count is $1, on disk size is $2, "
                            "row count limit is $3, size limit is $4, "
                            "table_write_limit_ratio is $5, writing is forbidden",
                            table_name,
                            table_rows,
                            table_disk_size,
                            table_rows_limit,
                            table_disk_size_limit,
                            FLAGS_table_write_limit_ratio);
  }
  return disallow_write;
}

Status CatalogManager::GetTableInfo(const string& table_id, scoped_refptr<TableInfo> *table) {
  leader_lock_.AssertAcquiredForReading();

  shared_lock l(lock_);
  *table = FindPtrOrNull(table_ids_map_, table_id);
  return Status::OK();
}

void CatalogManager::GetTableInfoByName(const string& table_name,
                                        scoped_refptr<TableInfo> *table) {
  leader_lock_.AssertAcquiredForReading();

  shared_lock l(lock_);
  *table = FindPtrOrNull(normalized_table_names_map_, table_name);
}

void CatalogManager::GetAllTables(vector<scoped_refptr<TableInfo>>* tables) {
  leader_lock_.AssertAcquiredForReading();

  tables->clear();
  shared_lock l(lock_);
  AppendValuesFromMap(table_ids_map_, tables);
}

void CatalogManager::GetNormalizedTables(vector<scoped_refptr<TableInfo>>* tables) {
  leader_lock_.AssertAcquiredForReading();

  tables->clear();
  shared_lock l(lock_);
  AppendValuesFromMap(normalized_table_names_map_, tables);
}

void CatalogManager::GetAllTabletsForTests(vector<scoped_refptr<TabletInfo>>* tablets) {
  leader_lock_.AssertAcquiredForReading();

  tablets->clear();
  shared_lock l(lock_);
  AppendValuesFromMap(tablet_map_, tablets);
}

Status CatalogManager::TableNameExists(const string& table_name, bool* exists) {
  leader_lock_.AssertAcquiredForReading();

  shared_lock l(lock_);
  scoped_refptr<TableInfo> table = FindTableWithNameUnlocked(table_name);
  *exists = (table != nullptr);
  return Status::OK();
}

namespace {

// Returns true if 'report' for 'tablet' should cause it to transition to RUNNING.
//
// Note: do not use the consensus state in 'report'; use 'cstate' instead.
bool ShouldTransitionTabletToRunning(const scoped_refptr<TabletInfo>& tablet,
                                     const ReportedTabletPB& report,
                                     const ConsensusStatePB& cstate) {
  // Does the master think the tablet is running?
  if (tablet->metadata().state().is_running()) return false;

  // Does the report indicate that the tablet is running?
  if (report.state() != tablet::RUNNING) return false;

  // In many tests, we disable leader election, so newly created tablets
  // will never elect a leader on their own. In this case, we transition
  // to RUNNING as soon as we get a single report.
  if (!FLAGS_catalog_manager_wait_for_new_tablets_to_elect_leader) {
    return true;
  }

  // Otherwise, we only transition to RUNNING once there is a leader that is a
  // member of the committed configuration.
  return !cstate.leader_uuid().empty() &&
      IsRaftConfigMember(cstate.leader_uuid(), cstate.committed_config());
}

} // anonymous namespace

Status CatalogManager::GetTabletReplica(const string& tablet_id,
                                        scoped_refptr<TabletReplica>* replica) const {
  // Note: CatalogManager has only one table, 'sys_catalog', with only
  // one tablet.
  shared_lock l(lock_);
  if (!sys_catalog_) {
    return Status::ServiceUnavailable("Systable not yet initialized");
  }
  if (sys_catalog_->tablet_id() == tablet_id) {
    *replica = sys_catalog_->tablet_replica();
  } else {
    return Status::NotFound(Substitute("no SysTable exists with tablet_id $0 in CatalogManager",
                                       tablet_id));
  }
  return Status::OK();
}

void CatalogManager::GetTabletReplicas(vector<scoped_refptr<TabletReplica>>* replicas) const {
  // Note: CatalogManager has only one table, 'sys_catalog', with only
  // one tablet.
  shared_lock l(lock_);
  if (!sys_catalog_) {
    return;
  }
  replicas->push_back(sys_catalog_->tablet_replica());
}

const NodeInstancePB& CatalogManager::NodeInstance() const {
  return master_->instance_pb();
}

void CatalogManager::StartTabletCopy(
    const StartTabletCopyRequestPB* /* req */,
    std::function<void(const Status&, TabletServerErrorPB::Code)> cb) {
  cb(Status::NotSupported("Tablet Copy not yet implemented for the master tablet"),
     TabletServerErrorPB::UNKNOWN_ERROR);
}

// Interface used by RetryingTSRpcTask to pick the tablet server to
// send the next RPC to.
class TSPicker {
 public:
  TSPicker() {}
  virtual ~TSPicker() {}

  // Sets *ts_uuid to the uuid of the tserver to contact for the next RPC.
  virtual Status PickReplica(string* ts_uuid) = 0;

 private:
  DISALLOW_COPY_AND_ASSIGN(TSPicker);
};

// Implementation of TSPicker which sends to a specific tablet server,
// identified by its UUID.
class PickSpecificUUID : public TSPicker {
 public:
  explicit PickSpecificUUID(string ts_uuid)
      : ts_uuid_(std::move(ts_uuid)) {}

  Status PickReplica(string* ts_uuid) override {
    // Just a straight passthrough.
    *ts_uuid = ts_uuid_;
    return Status::OK();
  }

 private:
  const string ts_uuid_;

  DISALLOW_COPY_AND_ASSIGN(PickSpecificUUID);
};

// Implementation of TSPicker which locates the current leader replica,
// and sends the RPC to that server.
class PickLeaderReplica : public TSPicker {
 public:
  explicit PickLeaderReplica(scoped_refptr<TabletInfo> tablet) :
      tablet_(std::move(tablet)) {
  }

  Status PickReplica(string* ts_uuid) override {
    TabletMetadataLock l(tablet_.get(), LockMode::READ);

    string err_msg;
    if (!l.data().pb.has_consensus_state()) {
      // The tablet is still in the PREPARING state and has no replicas.
      err_msg = Substitute("Tablet $0 has no consensus state",
                           tablet_->id());
    } else if (l.data().pb.consensus_state().leader_uuid().empty()) {
      // The tablet may be in the midst of a leader election.
      err_msg = Substitute("Tablet $0 consensus state has no leader",
                           tablet_->id());
    } else {
      *ts_uuid = l.data().pb.consensus_state().leader_uuid();
      return Status::OK();
    }
    return Status::NotFound("No leader found", err_msg);
  }

 private:
  const scoped_refptr<TabletInfo> tablet_;
};

// A background task which continuously retries sending an RPC to a tablet server.
//
// The target tablet server is refreshed before each RPC by consulting the provided
// TSPicker implementation.
// Each created RetryingTSRpcTask should be added to TableInfo::pending_tasks_ by
// calling TableInfo::AddTask(), so 'table' must remain valid for the lifetime of
// this class.
class RetryingTSRpcTask : public MonitoredTask {
 public:
  RetryingTSRpcTask(Master* master,
                    unique_ptr<TSPicker> replica_picker,
                    TableInfo* table)
    : master_(master),
      replica_picker_(std::move(replica_picker)),
      table_(table),
      start_ts_(MonoTime::Now()),
      deadline_(start_ts_ + MonoDelta::FromMilliseconds(FLAGS_unresponsive_ts_rpc_timeout_ms)),
      attempt_(0),
      state_(kStateRunning) {
  }

  // Send the subclass RPC request.
  Status Run();

  // Abort this task.
  void Abort() override {
    MarkAborted();
  }

  State state() const override {
    return static_cast<State>(NoBarrier_Load(&state_));
  }

  // Return the id of the tablet that is the subject of the async request.
  virtual const string& tablet_id() const = 0;

  MonoTime start_timestamp() const override { return start_ts_; }
  MonoTime completion_timestamp() const override { return end_ts_; }
  TableInfo* table() const { return table_; }

 protected:
  // Send an RPC request and register a callback.
  // The implementation must return true if the callback was registered, and
  // false if an error occurred and no callback will occur.
  virtual bool SendRequest(int attempt) = 0;

  // Handle the response from the RPC request. On success, MarkSuccess() must
  // be called to mutate the state_ variable. If retry is desired, then
  // no state change is made. Retries will automatically be attempted as long
  // as the state is kStateRunning and deadline_ has not yet passed.
  //
  // Runs on the reactor thread, so must not block or perform any IO.
  virtual void HandleResponse(int attempt) = 0;

  // Overridable log prefix with reasonable default.
  virtual string LogPrefix() const {
    return Substitute("$0: ", description());
  }

  // Transition from running -> complete.
  void MarkComplete() {
    NoBarrier_CompareAndSwap(&state_, kStateRunning, kStateComplete);
  }

  // Transition from running -> aborted.
  void MarkAborted() {
    NoBarrier_CompareAndSwap(&state_, kStateRunning, kStateAborted);
  }

  // Transition from running -> failed.
  void MarkFailed() {
    NoBarrier_CompareAndSwap(&state_, kStateRunning, kStateFailed);
  }

  // Callback meant to be invoked from asynchronous RPC service proxy calls.
  //
  // Runs on a reactor thread, so should not block or do any IO.
  void RpcCallback();

  Master * const master_;
  const unique_ptr<TSPicker> replica_picker_;
  // RetryingTSRpcTask is owned by 'TableInfo', so the backpointer should be raw.
  TableInfo* table_;

  MonoTime start_ts_;
  MonoTime end_ts_;
  MonoTime deadline_;

  int attempt_;
  rpc::RpcController rpc_;
  TSDescriptor* target_ts_desc_;
  shared_ptr<tserver::TabletServerAdminServiceProxy> ts_proxy_;
  shared_ptr<consensus::ConsensusServiceProxy> consensus_proxy_;

 private:
  // Reschedules the current task after a backoff delay.
  // Returns false if the task was not rescheduled due to reaching the maximum
  // timeout or because the task is no longer in a running state.
  // Returns true if rescheduling the task was successful.
  bool RescheduleWithBackoffDelay();

  // Callback for Reactor delayed task mechanism. Called either when it is time
  // to execute the delayed task (with status == OK) or when the task
  // is cancelled, i.e. when the scheduling timer is shut down (status != OK).
  void RunDelayedTask(const Status& status);

  // Clean up request and release resources. May call 'delete this'.
  void UnregisterAsyncTask();

  // Find a new replica and construct the RPC proxy.
  Status ResetTSProxy();

  // Use state() and MarkX() accessors.
  AtomicWord state_;
};

Status RetryingTSRpcTask::Run() {
  if (PREDICT_FALSE(FLAGS_catalog_manager_fail_ts_rpcs)) {
    MarkFailed();
    UnregisterAsyncTask(); // May delete this.
    return Status::RuntimeError("Async RPCs configured to fail");
  }

  // Calculate and set the timeout deadline.
  MonoTime timeout = MonoTime::Now() + MonoDelta::FromMilliseconds(FLAGS_master_ts_rpc_timeout_ms);
  const MonoTime& deadline = std::min(timeout, deadline_);
  rpc_.Reset();
  rpc_.set_deadline(deadline);

  // Increment the counter of the attempts to run the task.
  ++attempt_;

  Status s = ResetTSProxy();
  if (s.ok()) {
    if (SendRequest(attempt_)) {
      return Status::OK();
    }
  } else {
    s = s.CloneAndPrepend("failed to reset TS proxy");
  }

  if (!RescheduleWithBackoffDelay()) {
    MarkFailed();
    UnregisterAsyncTask();  // May call 'delete this'.
  }
  return s;
}

void RetryingTSRpcTask::RpcCallback() {
  const auto& s = rpc_.status();
  if (s.ok()) {
    if (state() != kStateAborted) {
      HandleResponse(attempt_); // Modifies state_.
    }
  } else {
    DCHECK(!s.IsRemoteError() || (s.IsRemoteError() && rpc_.error_response()));
    if (s.IsRemoteError() &&
        rpc_.error_response() &&
        rpc_.error_response()->unsupported_feature_flags_size() > 0 &&
        !FLAGS_catalog_manager_retry_tserver_task_on_unsupported_feature_flags) {
      // Once marked as failed, the task is unregistered below.
      MarkFailed();
      LOG(WARNING) << Substitute(
          "TS $0: $1 RPC failed for tablet $2, no further retry: $3",
          target_ts_desc_->ToString(), type_name(), tablet_id(), s.ToString());
    } else {
      KLOG_EVERY_N_SECS(WARNING, 1) << Substitute(
          "TS $0: $1 RPC failed for tablet $2: $3",
          target_ts_desc_->ToString(), type_name(), tablet_id(), s.ToString());
    }
  }

  // Schedule a retry if the RPC call was not successful and the task's overall
  // status is still 'running'.
  if (RescheduleWithBackoffDelay()) {
    return;
  }

  UnregisterAsyncTask();  // May call 'delete this'.
}

bool RetryingTSRpcTask::RescheduleWithBackoffDelay() {
  if (state() != kStateRunning) return false;
  MonoTime now = MonoTime::Now();
  // We assume it might take 10ms to process the request in the best case,
  // fail if we have less than that amount of time remaining.
  int64_t millis_remaining = (deadline_ - now).ToMilliseconds() - 10;
  // Exponential backoff with jitter.
  int64_t base_delay_ms;
  if (attempt_ <= 12) {
    base_delay_ms = 1 << (attempt_ + 3);  // 1st retry delayed 2^4 ms, 2nd 2^5, etc.
  } else {
    base_delay_ms = 60 * 1000; // cap at 1 minute
  }
  int64_t jitter_ms = rand() % 50;              // Add up to 50ms of additional random delay.
  int64_t delay_millis = std::min<int64_t>(base_delay_ms + jitter_ms, millis_remaining);

  if (delay_millis <= 0) {
    LOG(WARNING) << "Request timed out: " << description();
    MarkFailed();
    return false;
  }
  VLOG(1) << Substitute("Scheduling retry of $0 with a delay of $1 ms (attempt = $2)",
                        description(), delay_millis, attempt_);
  master_->messenger()->ScheduleOnReactor(
      [this](const Status& s) { this->RunDelayedTask(s); },
      MonoDelta::FromMilliseconds(delay_millis));
  return true;
}

void RetryingTSRpcTask::RunDelayedTask(const Status& status) {
  if (!status.ok()) {
    LOG(WARNING) << Substitute("Async tablet task $0 failed was cancelled: $1",
                               description(), status.ToString());
    UnregisterAsyncTask();   // May delete this.
    return;
  }

  string desc = description();  // Save in case we need to log after deletion.
  Status s = Run();             // May delete this.
  if (!s.ok()) {
    KLOG_EVERY_N_SECS(WARNING, 1) << Substitute("Async tablet task $0 failed: $1",
                                                desc, s.ToString());
  }
}

void RetryingTSRpcTask::UnregisterAsyncTask() {
  end_ts_ = MonoTime::Now();
  table_->RemoveTask(tablet_id(), this);
}

Status RetryingTSRpcTask::ResetTSProxy() {
  // TODO: if there is no replica available, should we still keep the task running?
  string ts_uuid;
  // TODO: don't pick replica we can't lookup???
  RETURN_NOT_OK(replica_picker_->PickReplica(&ts_uuid));
  shared_ptr<TSDescriptor> ts_desc;
  if (!master_->ts_manager()->LookupTSByUUID(ts_uuid, &ts_desc)) {
    return Status::NotFound(Substitute("Could not find TS for UUID $0",
                                        ts_uuid));
  }

  // This assumes that TSDescriptors are never deleted by the master,
  // so the task need not take ownership of the returned pointer.
  target_ts_desc_ = ts_desc.get();

  // We may be called by a reactor thread, and creating proxies may trigger DNS
  // resolution.
  //
  // TODO(adar): make the DNS resolution asynchronous.
  ThreadRestrictions::ScopedAllowWait allow_wait;

  shared_ptr<tserver::TabletServerAdminServiceProxy> ts_proxy;
  RETURN_NOT_OK(target_ts_desc_->GetTSAdminProxy(master_->messenger(), &ts_proxy));
  ts_proxy_.swap(ts_proxy);

  shared_ptr<consensus::ConsensusServiceProxy> consensus_proxy;
  RETURN_NOT_OK(target_ts_desc_->GetConsensusProxy(master_->messenger(), &consensus_proxy));
  consensus_proxy_.swap(consensus_proxy);

  rpc_.Reset();
  return Status::OK();
}

// RetryingTSRpcTask subclass which always retries the same tablet server,
// identified by its UUID.
class RetrySpecificTSRpcTask : public RetryingTSRpcTask {
 public:
  RetrySpecificTSRpcTask(Master* master,
                         const string& permanent_uuid,
                         TableInfo* table)
    : RetryingTSRpcTask(master,
                        unique_ptr<TSPicker>(new PickSpecificUUID(permanent_uuid)),
                        table),
      permanent_uuid_(permanent_uuid) {
  }

 protected:
  const string permanent_uuid_;
};

// Fire off the async create tablet.
// This requires that the new tablet info is locked for write, and the
// consensus configuration information has been filled into the 'dirty' data.
class AsyncCreateReplica : public RetrySpecificTSRpcTask {
 public:

  // The tablet lock must be acquired for reading before making this call.
  AsyncCreateReplica(Master* master,
                     const string& permanent_uuid,
                     const scoped_refptr<TabletInfo>& tablet,
                     const TabletMetadataLock& tablet_lock)
      : RetrySpecificTSRpcTask(master, permanent_uuid, tablet->table().get()),
        tablet_id_(tablet->id()),
        schema_has_nested_columns_(false) {
    deadline_ = start_ts_ + MonoDelta::FromMilliseconds(FLAGS_tablet_creation_timeout_ms);

    TableMetadataLock table_lock(tablet->table().get(), LockMode::READ);
    req_.set_dest_uuid(permanent_uuid);
    req_.set_table_id(tablet->table()->id());
    req_.set_tablet_id(tablet->id());
    req_.mutable_partition()->CopyFrom(tablet_lock.data().pb.partition());
    req_.set_table_name(table_lock.data().pb.name());
    req_.mutable_schema()->CopyFrom(table_lock.data().pb.schema());
    req_.mutable_partition_schema()->CopyFrom(
        table_lock.data().pb.partition_schema());
    req_.mutable_config()->CopyFrom(
        tablet_lock.data().pb.consensus_state().committed_config());
    req_.mutable_extra_config()->CopyFrom(
        table_lock.data().pb.extra_config());
    req_.set_dimension_label(tablet_lock.data().pb.dimension_label());
    req_.set_table_type(table_lock.data().pb.table_type());

    Schema schema;
    const auto s = SchemaFromPB(req_.schema(), &schema);
    if (PREDICT_TRUE(s.ok())) {
      schema_has_nested_columns_ = schema.has_nested_columns();
    } else {
      KLOG_EVERY_N_SECS(WARNING, 60) << Substitute(
          "could not convert table's $0 schema from PB: $1", req_.table_id(), s.ToString());
    }
  }

  string type_name() const override { return "CreateTablet"; }

  string description() const override {
    return "CreateTablet RPC for tablet " + tablet_id_ + " on TS " + permanent_uuid_;
  }

 protected:
  const string& tablet_id() const override { return tablet_id_; }

  void HandleResponse(int attempt) override {
    if (!resp_.has_error()) {
      MarkComplete();
    } else {
      Status s = StatusFromPB(resp_.error().status());
      if (s.IsAlreadyPresent()) {
        LOG(INFO) << Substitute("CreateTablet RPC for tablet $0 on TS $1 "
            "returned already present: $2", tablet_id_,
            target_ts_desc_->ToString(), s.ToString());
        MarkComplete();
      } else {
        KLOG_EVERY_N_SECS(WARNING, 1) <<
            Substitute("CreateTablet RPC for tablet $0 on TS $1 failed: $2",
                       tablet_id_, target_ts_desc_->ToString(), s.ToString());
      }
    }
  }

  bool SendRequest(int attempt) override {
    VLOG(1) << Substitute("Sending $0 request to $1 (attempt $2): $3",
                          type_name(), target_ts_desc_->ToString(), attempt,
                          SecureDebugString(req_));
    if (schema_has_nested_columns_) {
      DCHECK(!ContainsKey(rpc_.required_server_features(),
                          TabletServerFeatures::ARRAY_1D_COLUMN_TYPE));
      rpc_.RequireServerFeature(TabletServerFeatures::ARRAY_1D_COLUMN_TYPE);
    }
    ts_proxy_->CreateTabletAsync(req_, &resp_, &rpc_,
                                 [this]() { this->RpcCallback(); });
    return true;
  }

 private:
  const string tablet_id_;
  tserver::CreateTabletRequestPB req_;
  tserver::CreateTabletResponsePB resp_;
  bool schema_has_nested_columns_;
};

// Send a DeleteTablet() RPC request.
class AsyncDeleteReplica : public RetrySpecificTSRpcTask {
 public:
  AsyncDeleteReplica(Master* master,
                     const string& permanent_uuid,
                     TableInfo* table,
                     string tablet_id,
                     TabletDataState delete_type,
                     optional<int64_t> cas_config_opid_index_less_or_equal,
                     string reason)
      : RetrySpecificTSRpcTask(master, permanent_uuid, table),
        tablet_id_(std::move(tablet_id)),
        delete_type_(delete_type),
        cas_config_opid_index_less_or_equal_(std::move(cas_config_opid_index_less_or_equal)),
        reason_(std::move(reason)) {}

  string type_name() const override {
    return Substitute("DeleteTablet:$0", TabletDataState_Name(delete_type_));
  }

  string description() const override {
    return "DeleteTablet RPC for tablet " + tablet_id_ + " on TS " + permanent_uuid_;
  }

 protected:
  const string& tablet_id() const override { return tablet_id_; }

  void HandleResponse(int attempt) override {
    if (resp_.has_error()) {
      Status status = StatusFromPB(resp_.error().status());

      // Do not retry on a fatal error
      TabletServerErrorPB::Code code = resp_.error().code();
      switch (code) {
        case TabletServerErrorPB::TABLET_NOT_FOUND:
          LOG(WARNING) << Substitute("TS $0: delete failed for tablet $1 "
              "because the tablet was not found. No further retry: $2",
              target_ts_desc_->ToString(), tablet_id_, status.ToString());
          MarkComplete();
          break;
        // Do not retry on a CAS error
        case TabletServerErrorPB::CAS_FAILED:
          LOG(WARNING) << Substitute("TS $0: delete failed for tablet $1 "
              "because of a CAS failure. No further retry: $2",
              target_ts_desc_->ToString(), tablet_id_, status.ToString());
          MarkFailed();
          break;
        case TabletServerErrorPB::ALREADY_INPROGRESS:
          LOG(WARNING) << Substitute("TS $0: delete failed for tablet $1 "
            "because tablet deleting was already in progress. No further retry: $2",
            target_ts_desc_->ToString(), tablet_id_, status.ToString());
          MarkComplete();
          break;
        case TabletServerErrorPB::WRONG_SERVER_UUID:
          LOG(WARNING) << Substitute("TS $0: delete failed for tablet $1 "
            "because the server uuid is wrong. No further retry: $2",
            target_ts_desc_->ToString(), tablet_id_, status.ToString());
          MarkFailed();
          break;
        default:
          KLOG_EVERY_N_SECS(WARNING, 1) <<
              Substitute("TS $0: delete failed for tablet $1 with error code $2: $3",
                         target_ts_desc_->ToString(), tablet_id_,
                         TabletServerErrorPB::Code_Name(code), status.ToString());
          break;
      }
    } else {
      if (table_) {
        LOG(INFO) << Substitute("TS $0: tablet $1 (table $2) successfully deleted",
                                target_ts_desc_->ToString(), tablet_id_, table_->ToString());
      } else {
        LOG(WARNING) << Substitute("TS $0: tablet $1 did not belong to a known table, "
            "but was successfully deleted", target_ts_desc_->ToString(), tablet_id_);
      }
      MarkComplete();
      VLOG(1) << Substitute("TS $0: delete complete on tablet $1",
                            target_ts_desc_->ToString(), tablet_id_);
    }
  }

  bool SendRequest(int attempt) override {
    tserver::DeleteTabletRequestPB req;
    req.set_dest_uuid(permanent_uuid_);
    req.set_tablet_id(tablet_id_);
    req.set_reason(reason_);
    req.set_delete_type(delete_type_);
    if (cas_config_opid_index_less_or_equal_) {
      req.set_cas_config_opid_index_less_or_equal(*cas_config_opid_index_less_or_equal_);
    }

    VLOG(1) << Substitute("Sending $0 request to $1 (attempt $2): $3",
                          type_name(), target_ts_desc_->ToString(), attempt,
                          SecureDebugString(req));
    ts_proxy_->DeleteTabletAsync(req, &resp_, &rpc_,
                                 [this]() { this->RpcCallback(); });
    return true;
  }

  const string tablet_id_;
  const TabletDataState delete_type_;
  const optional<int64_t> cas_config_opid_index_less_or_equal_;
  const string reason_;
  tserver::DeleteTabletResponsePB resp_;
};

// Push a CDC WAL retention barrier to a specific tablet replica. Sent to every
// replica of a CDC tablet so retention holds across leader changes and follower
// log GC. Best-effort: a missing replica (TABLET_NOT_FOUND) is treated as done.
// A replica that already applied a newer update reports this one as
// superseded, which fails the task without a retry. A tablet server without
// the CDC feature fails the task right away. The maintenance pass sends the
// barrier again, so the task gives up after two passes (but not before the
// usual RPC timeout) rather than after --unresponsive_ts_rpc_timeout_ms.
class AsyncUpdateCDCRetentionBarrier : public RetrySpecificTSRpcTask {
 public:
  AsyncUpdateCDCRetentionBarrier(Master* master,
                                 const string& permanent_uuid,
                                 TableInfo* table,
                                 string tablet_id,
                                 int64_t min_retained_op_index,
                                 uint64_t history_safe_time_micros,
                                 int64_t barrier_seq,
                                 const string& release_consumer_stream_id = "",
                                 bool skip_barrier_update = false,
                                 bool tablet_dropped = false)
      : RetrySpecificTSRpcTask(master, permanent_uuid, table),
        tablet_id_(std::move(tablet_id)) {
    req_.set_dest_uuid(permanent_uuid);
    req_.set_tablet_id(tablet_id_);
    req_.set_min_retained_op_index(min_retained_op_index);
    if (history_safe_time_micros > 0) {
      req_.set_history_safe_time_micros(history_safe_time_micros);
    }
    if (barrier_seq > 0) {
      req_.set_barrier_seq(barrier_seq);
    }
    if (!release_consumer_stream_id.empty()) {
      req_.set_release_consumer_stream_id(release_consumer_stream_id);
    }
    if (skip_barrier_update) {
      req_.set_skip_barrier_update(true);
    }
    if (tablet_dropped) {
      req_.set_tablet_dropped(true);
    }
    const int64_t timeout_ms = std::min<int64_t>(
        FLAGS_unresponsive_ts_rpc_timeout_ms,
        std::max<int64_t>(2LL * FLAGS_cdc_bg_scan_interval_ms, FLAGS_master_ts_rpc_timeout_ms));
    deadline_ = start_ts_ + MonoDelta::FromMilliseconds(timeout_ms);
  }

  string type_name() const override { return "UpdateCDCRetentionBarrier"; }

  string description() const override {
    return "UpdateCDCRetentionBarrier RPC for tablet " + tablet_id_ +
        " on TS " + permanent_uuid_;
  }

 protected:
  const string& tablet_id() const override { return tablet_id_; }

  void HandleResponse(int /*attempt*/) override {
    if (!resp_.has_error()) {
      if (resp_.superseded()) {
        // Not applied: the replica has a newer update, possibly from a newer
        // leader master. Retrying the same sequence cannot succeed; a later
        // pass sends the barrier again with a new sequence.
        KLOG_EVERY_N_SECS(INFO, 60) << Substitute(
            "UpdateCDCRetentionBarrier RPC for tablet $0 on TS $1 was "
            "superseded by a newer update (barrier_seq $2)",
            tablet_id_, target_ts_desc_->ToString(), req_.barrier_seq());
        MarkFailed();
        return;
      }
      MarkComplete();
      return;
    }
    // A replica that does not (yet) host the tablet is benign; the next scan
    // will retry once it exists.
    if (resp_.error().code() == TabletServerErrorPB::TABLET_NOT_FOUND) {
      MarkComplete();
      return;
    }
    KLOG_EVERY_N_SECS(WARNING, 60) << Substitute(
        "UpdateCDCRetentionBarrier RPC for tablet $0 on TS $1 failed: $2",
        tablet_id_, target_ts_desc_->ToString(),
        StatusFromPB(resp_.error().status()).ToString());
  }

  bool SendRequest(int /*attempt*/) override {
    rpc_.RequireServerFeature(TabletServerFeatures::CDC);
    ts_proxy_->UpdateCDCRetentionBarrierAsync(
        req_, &resp_, &rpc_, [this]() { this->RpcCallback(); });
    return true;
  }

 private:
  const string tablet_id_;
  tserver::UpdateCDCRetentionBarrierRequestPB req_;
  tserver::UpdateCDCRetentionBarrierResponsePB resp_;
};

// Send the "Alter Table" with the latest table schema to the leader replica
// for the tablet.
// Keeps retrying until we get an "ok" response.
//  - Alter completed
//  - Tablet has already a newer version
//    (which may happen in case of concurrent alters, or in case a previous attempt timed
//     out but was actually applied).
class AsyncAlterTable : public RetryingTSRpcTask {
 public:
  AsyncAlterTable(Master *master,
                  scoped_refptr<TabletInfo> tablet)
    : RetryingTSRpcTask(master,
                        unique_ptr<TSPicker>(new PickLeaderReplica(tablet)),
                        tablet->table().get()),
      tablet_(std::move(tablet)) {
  }

  string type_name() const override { return "AlterTable"; }

  string description() const override {
    return Substitute("AlterTable RPC for tablet $0 (table $1, current schema version=$2)",
                      tablet_->id(), table_->ToString(), table_->schema_version());
  }

 private:
  const string& tablet_id() const override { return tablet_->id(); }

  void HandleResponse(int /*attempt*/) override {
    if (resp_.has_error()) {
      Status status = StatusFromPB(resp_.error().status());

      // Do not retry on a fatal error
      switch (resp_.error().code()) {
        case TabletServerErrorPB::TABLET_NOT_FOUND:
        case TabletServerErrorPB::MISMATCHED_SCHEMA:
        case TabletServerErrorPB::TABLET_HAS_A_NEWER_SCHEMA:
          LOG(WARNING) << Substitute("TS $0: alter failed for tablet $1,"
              "no further retry: $2", target_ts_desc_->ToString(),
              tablet_->ToString(), status.ToString());
          MarkComplete();
          break;
        default:
          KLOG_EVERY_N_SECS(WARNING, 1) <<
              Substitute("TS $0: alter failed for tablet $1: $2",
                         target_ts_desc_->ToString(), tablet_->ToString(),
                         status.ToString());
          break;
      }
    } else {
      MarkComplete();
      VLOG(1) << Substitute("TS $0: alter complete on tablet $1",
                            target_ts_desc_->ToString(), tablet_->ToString());
    }

    if (state() != kStateComplete) {
      VLOG(1) << "Still waiting for other tablets to finish ALTER";
    }
  }

  bool SendRequest(int attempt) override {
    TableMetadataLock l(tablet_->table().get(), LockMode::READ);

    tserver::AlterSchemaRequestPB req;
    req.set_dest_uuid(target_ts_desc_->permanent_uuid());
    req.set_tablet_id(tablet_->id());
    req.set_new_table_name(l.data().pb.name());
    req.set_schema_version(l.data().pb.version());
    req.mutable_schema()->CopyFrom(l.data().pb.schema());
    req.mutable_new_extra_config()->CopyFrom(l.data().pb.extra_config());

    l.Unlock();

    // A sanity check: the ARRAY_1D_COLUMN_TYPE service feature shouldn't be
    // there yet, even if the schema has nested columns; the feature is added
    // below in the latter case.
    DCHECK(!ContainsKey(rpc_.required_server_features(),
                        TabletServerFeatures::ARRAY_1D_COLUMN_TYPE));
    Schema schema;
    const auto s = SchemaFromPB(req.schema(), &schema);
    if (PREDICT_FALSE(!s.ok())) {
      KLOG_EVERY_N_SECS(WARNING, 60) << Substitute(
          "could not convert tablet's $0 schema from PB: $1",
          req.tablet_id(), s.ToString());
    } else if (schema.has_nested_columns()) {
      // Require corresponding service features at the tablet server.
      rpc_.RequireServerFeature(TabletServerFeatures::ARRAY_1D_COLUMN_TYPE);
    }
    VLOG(1) << Substitute("Sending $0 request to $1 (attempt $2): $3",
                          type_name(), target_ts_desc_->ToString(), attempt,
                          SecureDebugString(req));
    ts_proxy_->AlterSchemaAsync(req, &resp_, &rpc_,
                                [this]() { this->RpcCallback(); });
    return true;
  }

  scoped_refptr<TabletInfo> tablet_;
  tserver::AlterSchemaResponsePB resp_;
};

class AsyncChangeConfigTask : public RetryingTSRpcTask {
 public:
  AsyncChangeConfigTask(Master* master,
                        scoped_refptr<TabletInfo> tablet,
                        ConsensusStatePB cstate,
                        consensus::ChangeConfigType change_config_type);

  string description() const override;

 protected:
  void HandleResponse(int attempt) override;
  bool CheckOpIdIndex();

  const scoped_refptr<TabletInfo> tablet_;
  const ConsensusStatePB cstate_;
  const consensus::ChangeConfigType change_config_type_;

  consensus::ChangeConfigResponsePB resp_;

 private:
  const string& tablet_id() const override { return tablet_->id(); }
};

AsyncChangeConfigTask::AsyncChangeConfigTask(Master* master,
                                             scoped_refptr<TabletInfo> tablet,
                                             ConsensusStatePB cstate,
                                             consensus::ChangeConfigType change_config_type)
    : RetryingTSRpcTask(master,
                        unique_ptr<TSPicker>(new PickLeaderReplica(tablet)),
                        tablet->table().get()),
      tablet_(std::move(tablet)),
      cstate_(std::move(cstate)),
      change_config_type_(change_config_type) {
    deadline_ = MonoTime::Max(); // Never time out.
  }

string AsyncChangeConfigTask::description() const {
  return Substitute("$0 RPC for tablet $1 with cas_config_opid_index $2",
                    type_name(),
                    tablet_->id(),
                    cstate_.committed_config().opid_index());
}

void AsyncChangeConfigTask::HandleResponse(int attempt) {
  if (!resp_.has_error()) {
    MarkComplete();
    LOG_WITH_PREFIX(INFO) << Substitute("$0 succeeded (attempt $1)",
                                        type_name(), attempt);
    return;
  }

  Status status = StatusFromPB(resp_.error().status());

  // Do not retry on a CAS error, otherwise retry forever or until cancelled.
  switch (resp_.error().code()) {
    case TabletServerErrorPB::CAS_FAILED:
      LOG_WITH_PREFIX(WARNING) << Substitute("$0 failed with leader $1 "
          "due to CAS failure; no further retry: $2",
          type_name(), target_ts_desc_->ToString(),
          status.ToString());
      MarkFailed();
      break;
    default:
      KLOG_EVERY_N_SECS(WARNING, 1) << LogPrefix() <<
          Substitute("$0 failed with leader $1 due to error $2; will retry: $3",
                     type_name(), target_ts_desc_->ToString(),
                     TabletServerErrorPB::Code_Name(resp_.error().code()),
                     status.ToString());
      break;
  }
}

bool AsyncChangeConfigTask::CheckOpIdIndex() {
  int64_t latest_index;
  {
    TabletMetadataLock tablet_lock(tablet_.get(), LockMode::READ);
    latest_index = tablet_lock.data().pb.consensus_state()
        .committed_config().opid_index();
  }
  if (latest_index > cstate_.committed_config().opid_index()) {
    LOG_WITH_PREFIX(INFO) << Substitute("aborting the task: "
        "latest config opid_index $0; task opid_index $1",
        latest_index, cstate_.committed_config().opid_index());
    MarkAborted();
    return false;
  }
  return true;
}

class AsyncAddReplicaTask : public AsyncChangeConfigTask {
 public:
  AsyncAddReplicaTask(Master* master,
                      scoped_refptr<TabletInfo> tablet,
                      ConsensusStatePB cstate,
                      RaftPeerPB::MemberType member_type,
                      ThreadSafeRandom* rng);

  string type_name() const override;

 protected:
  bool SendRequest(int attempt) override;

 private:
  const RaftPeerPB::MemberType member_type_;

  // Used to make random choices in replica selection.
  ThreadSafeRandom* rng_;
};

AsyncAddReplicaTask::AsyncAddReplicaTask(Master* master,
                                         scoped_refptr<TabletInfo> tablet,
                                         ConsensusStatePB cstate,
                                         RaftPeerPB::MemberType member_type,
                                         ThreadSafeRandom* rng)
    : AsyncChangeConfigTask(master, std::move(tablet), std::move(cstate),
                            consensus::ADD_PEER),
      member_type_(member_type),
      rng_(rng) {
}

string AsyncAddReplicaTask::type_name() const {
  return Substitute("ChangeConfig:$0:$1",
                    consensus::ChangeConfigType_Name(change_config_type_),
                    RaftPeerPB::MemberType_Name(member_type_));
}

bool AsyncAddReplicaTask::SendRequest(int attempt) {
  // Bail if we're retrying in vain.
  if (!CheckOpIdIndex()) {
    return false;
  }

  Status s;
  shared_ptr<TSDescriptor> extra_replica;
  {
    // Select the replica we wish to add to the config.
    // Do not include current members of the config.
    const auto& config = cstate_.committed_config();
    TSDescriptorVector existing;
    for (auto i = 0; i < config.peers_size(); ++i) {
      shared_ptr<TSDescriptor> desc;
      if (master_->ts_manager()->LookupTSByUUID(config.peers(i).permanent_uuid(),
                                                &desc)) {
        existing.emplace_back(std::move(desc));
      }
    }

    TSDescriptorVector ts_descs;
    master_->ts_manager()->GetDescriptorsAvailableForPlacement(&ts_descs);

    // Get the dimension, table id, and range start key of the tablet.
    optional<string> dimension = nullopt;
    optional<string> table_id = nullopt;
    optional<string> range_key_start = nullopt;
    {
      TabletMetadataLock l(tablet_.get(), LockMode::READ);
      if (tablet_->metadata().state().pb.has_dimension_label()) {
        dimension = tablet_->metadata().state().pb.dimension_label();
      }
      if (FLAGS_enable_range_replica_placement) {
        Partition partition;
        if (tablet_->metadata().state().pb.has_partition()) {
          const auto& tablet_partition = tablet_->metadata().state().pb.partition();
          Partition::FromPB(tablet_partition, &partition);
        }
        range_key_start = partition.begin().range_key();
        VLOG(1) << Substitute("range_key_start is set to $0", range_key_start.value());
        table_id = tablet_->metadata().state().pb.table_id();
        VLOG(1) << Substitute("table_id is set to $0", table_id.value());
      }
    }

    // Some tablet servers hosting the current members of the config
    // (see the 'existing' populated above) might be presumably dead.
    // Inclusion of a presumably dead tablet server into 'existing' is OK:
    // PlacementPolicy::PlaceExtraTabletReplica() does not require elements of
    // 'existing' to be a subset of 'ts_descs', and 'ts_descs' contains only
    // alive tablet servers. Essentially, the list of candidate tablet servers
    // to host the extra replica is 'ts_descs' after blacklisting all elements
    // common with 'existing'.
    PlacementPolicy policy(std::move(ts_descs), rng_);
    s = policy.PlaceExtraTabletReplica(
        std::move(existing), dimension, range_key_start, table_id, &extra_replica);
  }
  if (PREDICT_FALSE(!s.ok())) {
    auto msg = Substitute("no extra replica candidate found for tablet $0: $1",
                          tablet_->ToString(), s.ToString());
    // Check whether it's a situation when a replacement replica cannot be found
    // due to an inconsistency in cluster configuration. If the tablet has the
    // replication factor of N, and the cluster is using the N->(N+1)->N
    // replica management scheme (see --raft_prepare_replacement_before_eviction
    // flag), at least N+1 tablet servers should be registered to find a place
    // for an extra replica.
    const auto num_tservers_registered = master_->ts_manager()->GetCount();

    auto replication_factor = 0;
    {
      TableMetadataLock l(tablet_->table().get(), LockMode::READ);
      replication_factor = tablet_->table()->metadata().state().pb.num_replicas();
    }
    DCHECK_GE(replication_factor, 1);
    const auto num_tservers_needed =
        FLAGS_raft_prepare_replacement_before_eviction ? replication_factor + 1
                                                       : replication_factor;
    if (num_tservers_registered < num_tservers_needed) {
      msg += Substitute(
          ": the total number of registered tablet servers ($0) does not allow "
          "for adding an extra replica; consider bringing up more "
          "to have at least $1 tablet servers up and running",
          num_tservers_registered, num_tservers_needed);
    }
    KLOG_EVERY_N_SECS(WARNING, 60) << LogPrefix() << msg;
    return false;
  }

  DCHECK(extra_replica);
  consensus::ChangeConfigRequestPB req;
  req.set_dest_uuid(target_ts_desc_->permanent_uuid());
  req.set_tablet_id(tablet_->id());
  req.set_type(consensus::ADD_PEER);
  req.set_cas_config_opid_index(cstate_.committed_config().opid_index());
  RaftPeerPB* peer = req.mutable_server();
  peer->set_permanent_uuid(extra_replica->permanent_uuid());
  if (FLAGS_raft_prepare_replacement_before_eviction &&
      member_type_ == RaftPeerPB::NON_VOTER) {
    peer->mutable_attrs()->set_promote(true);
  }
  ServerRegistrationPB peer_reg;
  DCHECK_OK(extra_replica->GetRegistration(&peer_reg));
  CHECK_GT(peer_reg.rpc_addresses_size(), 0);
  *peer->mutable_last_known_addr() = peer_reg.rpc_addresses(0);
  peer->set_member_type(member_type_);
  VLOG(1) << Substitute("Sending $0 request to $1 (attempt $2): $3",
                        type_name(), target_ts_desc_->ToString(), attempt,
                        SecureDebugString(req));
  consensus_proxy_->ChangeConfigAsync(req, &resp_, &rpc_,
                                      [this]() { this->RpcCallback(); });
  return true;
}

class AsyncEvictReplicaTask : public AsyncChangeConfigTask {
 public:
  AsyncEvictReplicaTask(Master *master,
                        scoped_refptr<TabletInfo> tablet,
                        ConsensusStatePB cstate,
                        string peer_uuid_to_evict);

  string type_name() const override;

 protected:
  bool SendRequest(int attempt) override;

 private:
  const string peer_uuid_to_evict_;
};

AsyncEvictReplicaTask::AsyncEvictReplicaTask(Master* master,
                                             scoped_refptr<TabletInfo> tablet,
                                             ConsensusStatePB cstate,
                                             string peer_uuid_to_evict)
    : AsyncChangeConfigTask(master, std::move(tablet), std::move(cstate),
                            consensus::REMOVE_PEER),
      peer_uuid_to_evict_(std::move(peer_uuid_to_evict)) {
}

string AsyncEvictReplicaTask::type_name() const {
  return Substitute("ChangeConfig:$0",
                    consensus::ChangeConfigType_Name(change_config_type_));
}

bool AsyncEvictReplicaTask::SendRequest(int attempt) {
  // Bail if we're retrying in vain.
  if (!CheckOpIdIndex()) {
    return false;
  }

  consensus::ChangeConfigRequestPB req;
  req.set_dest_uuid(target_ts_desc_->permanent_uuid());
  req.set_tablet_id(tablet_->id());
  req.set_type(consensus::REMOVE_PEER);
  req.set_cas_config_opid_index(cstate_.committed_config().opid_index());
  RaftPeerPB* peer = req.mutable_server();
  peer->set_permanent_uuid(peer_uuid_to_evict_);
  VLOG(1) << Substitute("Sending $0 request to $1 (attempt $2): $3",
                        type_name(), target_ts_desc_->ToString(), attempt,
                        SecureDebugString(req));
  consensus_proxy_->ChangeConfigAsync(req, &resp_, &rpc_,
                                      [this]() { this->RpcCallback(); });
  return true;
}

// Task to make a leader replica marked with the 'replace' attribute step down
// so that the catalog manager can evict it (Raft cannot evict a leader). See
// ShouldStepDownLeaderForReplacement().
//
// The task targets the specific replica captured at creation time; if that
// replica is no longer the leader when the RPC is sent, the task completes
// without doing anything, so it never steps down an unrelated, healthy leader.
class AsyncLeaderStepDownForReplacementTask : public RetryingTSRpcTask {
 public:
  AsyncLeaderStepDownForReplacementTask(Master* master,
                                        scoped_refptr<TabletInfo> tablet,
                                        string leader_uuid);

  string type_name() const override;
  string description() const override;

 protected:
  bool SendRequest(int attempt) override;
  void HandleResponse(int attempt) override;

 private:
  const string& tablet_id() const override { return tablet_->id(); }

  const scoped_refptr<TabletInfo> tablet_;
  const string leader_uuid_;

  LeaderStepDownResponsePB resp_;
};

AsyncLeaderStepDownForReplacementTask::AsyncLeaderStepDownForReplacementTask(
    Master* master,
    scoped_refptr<TabletInfo> tablet,
    string leader_uuid)
    : RetryingTSRpcTask(master,
                        unique_ptr<TSPicker>(new PickSpecificUUID(leader_uuid)),
                        tablet->table().get()),
      tablet_(std::move(tablet)),
      leader_uuid_(std::move(leader_uuid)) {
}

string AsyncLeaderStepDownForReplacementTask::type_name() const {
  return "LeaderStepDownForReplacement";
}

string AsyncLeaderStepDownForReplacementTask::description() const {
  return Substitute("$0 RPC for tablet $1 (leader $2)",
                    type_name(), tablet_->id(), leader_uuid_);
}

bool AsyncLeaderStepDownForReplacementTask::SendRequest(int attempt) {
  // If the targeted replica is no longer the leader, bail out to avoid asking a
  // different, possibly healthy, leader to step down.
  {
    TabletMetadataLock l(tablet_.get(), LockMode::READ);
    const auto& current_leader =
        l.data().pb.consensus_state().leader_uuid();
    if (current_leader != leader_uuid_) {
      LOG_WITH_PREFIX(INFO) << Substitute(
          "replica $0 is no longer the leader (current leader: '$1'); "
          "no leader step-down needed", leader_uuid_, current_leader);
      MarkComplete();
      return false;
    }
  }

  LeaderStepDownRequestPB req;
  req.set_dest_uuid(leader_uuid_);
  req.set_tablet_id(tablet_->id());
  req.set_mode(LeaderStepDownMode::GRACEFUL);
  VLOG(1) << Substitute("Sending $0 request to $1 (attempt $2): $3",
                        type_name(), target_ts_desc_->ToString(), attempt,
                        SecureDebugString(req));
  consensus_proxy_->LeaderStepDownAsync(req, &resp_, &rpc_,
                                        [this]() { this->RpcCallback(); });
  return true;
}

void AsyncLeaderStepDownForReplacementTask::HandleResponse(int attempt) {
  if (!resp_.has_error()) {
    MarkComplete();
    LOG_WITH_PREFIX(INFO) << Substitute(
        "$0 succeeded (attempt $1)", type_name(), attempt);
    return;
  }

  const Status status = StatusFromPB(resp_.error().status());
  switch (resp_.error().code()) {
    case TabletServerErrorPB::NOT_THE_LEADER:
      // Not the leader anymore: goal achieved (it can now be evicted), so stop.
      LOG_WITH_PREFIX(INFO) << Substitute(
          "target replica $0 is no longer the leader; no further retry: $1",
          leader_uuid_, status.ToString());
      MarkComplete();
      break;
    default:
      // Transient errors (e.g. ServiceUnavailable while a transfer is already
      // in progress); leave the task running so it is retried until its deadline.
      KLOG_EVERY_N_SECS(WARNING, 1) << LogPrefix() << Substitute(
          "$0 failed with leader $1 due to error $2; will retry: $3",
          type_name(), target_ts_desc_->ToString(),
          TabletServerErrorPB::Code_Name(resp_.error().code()),
          status.ToString());
      break;
  }
}

Status CatalogManager::ProcessTabletReport(
    TSDescriptor* ts_desc,
    const TabletReportPB& full_report,
    TabletReportUpdatesPB* full_report_update,
    RpcContext* rpc) {
  int num_tablets = full_report.updated_tablets_size();
  TRACE_EVENT2("master", "ProcessTabletReport",
               "requestor", rpc->requestor_string(),
               "num_tablets", num_tablets);
  TRACE_COUNTER_INCREMENT(TC_REPORTED_TABLETS, num_tablets);

  leader_lock_.AssertAcquiredForReading();

  VLOG(2) << Substitute("Received tablet report from $0:\n$1",
                        RequestorString(rpc), SecureDebugString(full_report));

  // TODO(todd): on a full tablet report, we may want to iterate over the
  // tablets we think the server should have, compare vs the ones being
  // reported, and somehow mark any that have been "lost" (eg somehow the
  // tablet metadata got corrupted or something).

  // Maps a tablet ID to its corresponding tablet report (owned by 'full_report').
  unordered_map<string, const ReportedTabletPB*> reports;

  // Maps a tablet ID to its corresponding tablet report update (owned by
  // 'full_report_update').
  unordered_map<string, ReportedTabletUpdatesPB*> updates;

  // Maps a tablet ID to its corresponding TabletInfo.
  unordered_map<string, scoped_refptr<TabletInfo>> tablet_infos;

  // Keeps track of all RPCs that should be sent when we're done.
  vector<scoped_refptr<RetryingTSRpcTask>> rpcs;

  // Locks the referenced tables (for READ) and tablets (for WRITE).
  //
  // We must hold the tablets' locks while writing to the catalog table, and
  // since they're locked for WRITE, we have to lock them en masse in order to
  // avoid deadlocking.
  //
  // We have more freedom with the table locks: we could acquire them en masse,
  // or we could acquire, use, and release them one at a time. So why do we
  // acquire en masse? Because it reduces the overall number of lock
  // acquisitions by reusing locks for tablets belonging to the same table, and
  // although one-at-a-time acquisition would reduce table lock contention when
  // writing, table writes are very rare events.
  TableMetadataGroupLock tables_lock(LockMode::RELEASED);
  TabletMetadataGroupLock tablets_lock(LockMode::RELEASED);

  // 1. Set up local state.
  full_report_update->mutable_tablets()->Reserve(num_tablets);
  {
    // We only need to acquire lock_ for the tablet_map_ access, but since it's
    // acquired exclusively so rarely, it's probably cheaper to acquire and
    // hold it for all tablets here than to acquire/release it for each tablet.
    shared_lock l(lock_);
    for (const ReportedTabletPB& report : full_report.updated_tablets()) {
      const string& tablet_id = report.tablet_id();

      // 1a. Prepare an update entry for this tablet. Every tablet in the
      // report gets one, even if there's no change to it.
      ReportedTabletUpdatesPB* update = full_report_update->add_tablets();
      update->set_tablet_id(tablet_id);

      // 1b. Find the tablet, deleting/skipping it if it can't be found.
      scoped_refptr<TabletInfo> tablet = FindPtrOrNull(tablet_map_, tablet_id);
      if (!tablet) {
        // It'd be unsafe to ask the tserver to delete this tablet without first
        // replicating something to our followers (i.e. to guarantee that we're
        // the leader). For example, if we were a rogue master, we might be
        // deleting a tablet created by a new master accidentally. Though masters
        // don't always retain metadata for deleted tablets forever, a tablet
        // may be unknown in the event of a serious misconfiguration, such as a
        // tserver heartbeating to the wrong cluster. Therefore, it should be
        // reasonable to ignore it and wait for an operator fix the situation.
        LOG(WARNING) << "Ignoring report from unknown tablet " << tablet_id;
        continue;
      }

      // 1c. Found the tablet, update local state. If multiple tablets with the
      // same ID are in the report, all but the last one will be ignored.
      reports[tablet_id] = &report;
      updates[tablet_id] = update;
      tablet_infos[tablet_id] = tablet;
      tables_lock.AddInfo(*tablet->table().get());
      tablets_lock.AddMutableInfo(tablet.get());
    }
  }

  // 2. Lock the affected tables and tablets.
  tables_lock.Lock(LockMode::READ);
  tablets_lock.Lock(LockMode::WRITE);

  // 3. Process each tablet. This may not be in the order that the tablets
  // appear in 'full_report', but that has no bearing on correctness.
  vector<scoped_refptr<TabletInfo>> mutated_tablets;
  unordered_set<string> mutated_table_ids;
  unordered_set<string> uuids_ignored_for_underreplication =
      master_->ts_manager()->GetUuidsToIgnoreForUnderreplication();
  for (const auto& e : tablet_infos) {
    const string& tablet_id = e.first;
    const scoped_refptr<TabletInfo>& tablet = e.second;
    const scoped_refptr<TableInfo>& table = tablet->table();
    const ReportedTabletPB& report = *FindOrDie(reports, tablet_id);
    ReportedTabletUpdatesPB* update = FindOrDie(updates, tablet_id);
    bool tablet_was_mutated = false;

    // 4. Delete the tablet if it (or its table) have been deleted, unless it
    // is a dropped tablet kept for CDC (see RetainDroppedTabletForCDC()).
    if (tablet->metadata().state().is_deleted() ||
        table->metadata().state().is_deleted()) {
      if (!table->metadata().state().is_deleted() &&
          IsCDCRetainedDroppedTablet(tablet_id)) {
        continue;
      }
      const string& msg = tablet->metadata().state().pb.state_msg();
      update->set_state_msg(msg);
      VLOG(1) << Substitute("Got report from deleted tablet $0 ($1)", tablet->ToString(), msg);

      // TODO(unknown): Cancel tablet creation, instead of deleting, in cases
      // where that might be possible (tablet creation timeout & replacement).
      rpcs.emplace_back(new AsyncDeleteReplica(
          master_, ts_desc->permanent_uuid(), table.get(), tablet_id,
          TABLET_DATA_DELETED, nullopt, msg));
      continue;
    }

    // 5. Tombstone a replica that is no longer part of the Raft config (and
    // not already tombstoned or deleted outright).
    //
    // If the report includes a committed raft config, we only tombstone if
    // the opid_index is strictly less than the latest reported committed
    // config. This prevents us from spuriously deleting replicas that have
    // just been added to the committed config and are in the process of copying.
    const ConsensusStatePB& prev_cstate = tablet->metadata().state().pb.consensus_state();
    const int64_t prev_opid_index = prev_cstate.committed_config().opid_index();
    const int64_t report_opid_index = (report.has_consensus_state() &&
        report.consensus_state().committed_config().has_opid_index()) ?
            report.consensus_state().committed_config().opid_index() :
            consensus::kInvalidOpIdIndex;
    if (FLAGS_master_tombstone_evicted_tablet_replicas &&
        report.tablet_data_state() != TABLET_DATA_TOMBSTONED &&
        report.tablet_data_state() != TABLET_DATA_DELETED &&
        !IsRaftConfigMember(ts_desc->permanent_uuid(), prev_cstate.committed_config()) &&
        report_opid_index < prev_opid_index) {
      const string delete_msg = report_opid_index == consensus::kInvalidOpIdIndex ?
          "Replica has no consensus available" :
          Substitute("Replica with old config index $0", report_opid_index);
      rpcs.emplace_back(new AsyncDeleteReplica(
          master_, ts_desc->permanent_uuid(), table.get(), tablet_id,
          TABLET_DATA_TOMBSTONED, prev_opid_index,
          Substitute("$0 (current committed config index is $1)",
                     delete_msg, prev_opid_index)));
      continue;
    }

    // 6. Skip a non-deleted tablet which reports an error.
    if (report.has_error()) {
      Status s = StatusFromPB(report.error());
      DCHECK(!s.ok());
      LOG(WARNING) << Substitute("Tablet $0 has failed on TS $1: $2",
                                 tablet->ToString(), ts_desc->ToString(), s.ToString());
      continue;
    }

    const auto replication_factor = table->metadata().state().pb.num_replicas();
    bool consensus_state_updated = false;
    // 7. Process the report's consensus state. There may be one even when the
    // replica has been tombstoned.
    if (report.has_consensus_state()) {
      // 7a. The master only processes reports for replicas with committed
      // consensus configurations since it needs the committed index to only
      // cache the most up-to-date config. Since it's possible for TOMBSTONED
      // replicas with no ConsensusMetadata on disk to be reported as having no
      // committed config opid_index, we skip over those replicas.
      if (!report.consensus_state().committed_config().has_opid_index()) {
        continue;
      }

      // 7b. Disregard the leader state if the reported leader is not a member
      // of the committed config.
      ConsensusStatePB cstate = report.consensus_state();
      if (cstate.leader_uuid().empty() ||
          !IsRaftConfigMember(cstate.leader_uuid(), cstate.committed_config())) {
        cstate.clear_leader_uuid();
      }

      // 7c. Mark the tablet as RUNNING if it makes sense to do so.
      //
      // We need to wait for a leader before marking a tablet as RUNNING, or
      // else we could incorrectly consider a tablet created when only a
      // minority of its replicas were successful. In that case, the tablet
      // would be stuck in this bad state forever.
      if (ShouldTransitionTabletToRunning(tablet, report, cstate)) {
        DCHECK_EQ(SysTabletsEntryPB::CREATING, tablet->metadata().state().pb.state())
            << Substitute("Tablet in unexpected state: $0: $1", tablet->ToString(),
                          SecureShortDebugString(tablet->metadata().state().pb));
        VLOG(1) << Substitute("Tablet $0 is now online", tablet->ToString());
        tablet->mutable_metadata()->mutable_dirty()->set_state(
            SysTabletsEntryPB::RUNNING, "Tablet reported with an active leader");
        tablet_was_mutated = true;
      }

      // 7d. Update the consensus state if:
      // - A config change operation was committed (reflected by a change to
      //   the committed config's opid_index).
      // - The new cstate has a leader, and either the old cstate didn't, or
      //   there was a term change.
      consensus_state_updated = (cstate.committed_config().opid_index() >
                                 prev_cstate.committed_config().opid_index()) ||
          (!cstate.leader_uuid().empty() &&
           (prev_cstate.leader_uuid().empty() ||
            cstate.current_term() > prev_cstate.current_term()));
      if (consensus_state_updated) {
        // 7d(i). Retain knowledge of the leader even if it wasn't reported in
        // the latest config.
        //
        // When a config change is reported to the master, it may not include
        // the leader because the follower doing the reporting may not know who
        // the leader is yet (it may have just started up). It is safe to reuse
        // the previous leader if the reported cstate has the same term as the
        // previous cstate, and the leader was known for that term. An extra
        // condition is to check whether it's a report from a former leader
        // replica which currently doesn't maintain the leadership role.  Such a
        // situation is possible when the replica's cmeta file had been deleted
        // and then recreated (e.g. by the "kudu local_replica cmeta unsafe_recreate"
        // CLI tool). The code below assumes that the replica effectively has
        // the leadership if the 'leader_uuid' field is set, but that's not so
        // (see KUDU-2335).
        if (cstate.current_term() == prev_cstate.current_term()) {
          if (cstate.leader_uuid().empty() && !prev_cstate.leader_uuid().empty() &&
              ts_desc->permanent_uuid() != prev_cstate.leader_uuid()) {
            cstate.set_leader_uuid(prev_cstate.leader_uuid());
            // Sanity check to detect consensus divergence bugs.
          } else if (!cstate.leader_uuid().empty() &&
              !prev_cstate.leader_uuid().empty() &&
              cstate.leader_uuid() != prev_cstate.leader_uuid()) {
            LOG(DFATAL) << Substitute("Previously reported cstate for tablet $0 gave "
                "a different leader for term $1 than the current cstate. "
                "Previous cstate: $2. Current cstate: $3.",
                tablet->ToString(), cstate.current_term(),
                SecureShortDebugString(prev_cstate),
                SecureShortDebugString(cstate));
            continue;
          }
        }

        LOG(INFO) << Substitute("T $0 P $1 reported cstate change: $2. New cstate: $3",
                                tablet->id(), ts_desc->permanent_uuid(),
                                DiffConsensusStates(prev_cstate, cstate),
                                SecureShortDebugString(cstate));
        VLOG(2) << Substitute("Updating cstate for tablet $0 from config reported by $1 "
            "to that committed in log index $2 with leader state from term $3",
            tablet_id, ts_desc->ToString(), cstate.committed_config().opid_index(),
            cstate.current_term());


        // 7d(ii). Update the consensus state.
        // Strip the health report from the cstate before persisting it.
        auto* dirty_cstate =
            tablet->mutable_metadata()->mutable_dirty()->pb.mutable_consensus_state();
        *dirty_cstate = cstate; // Copy in the updated cstate.
        // Strip out the health reports from the persisted copy *only*.
        for (auto& peer : *dirty_cstate->mutable_committed_config()->mutable_peers()) {
          peer.clear_health_report();
        }
        tablet_was_mutated = true;

        // 7d(iii). Delete any replicas from the previous config that are not
        // in the new one.
        if (FLAGS_master_tombstone_evicted_tablet_replicas) {
          unordered_set<string> current_member_uuids;
          for (const auto& p : cstate.committed_config().peers()) {
            InsertOrDie(&current_member_uuids, p.permanent_uuid());
          }
          for (const auto& p : prev_cstate.committed_config().peers()) {
            DCHECK(!p.has_health_report()); // Health report shouldn't be persisted.
            const string& peer_uuid = p.permanent_uuid();
            if (!ContainsKey(current_member_uuids, peer_uuid)) {
              rpcs.emplace_back(new AsyncDeleteReplica(
                  master_, peer_uuid, table.get(), tablet_id,
                  TABLET_DATA_TOMBSTONED, prev_cstate.committed_config().opid_index(),
                  Substitute("TS $0 not found in new config with opid_index $1",
                             peer_uuid, cstate.committed_config().opid_index())));
            }
          }
        }
      }

      // 7e. Make tablet configuration change depending on the mode the server
      // is running with. The choice between two alternative modes is controlled
      // by the 'raft_prepare_replacement_before_eviction' run-time flag.
      if (!FLAGS_raft_prepare_replacement_before_eviction) {
        if (consensus_state_updated &&
            FLAGS_master_add_server_when_underreplicated &&
            CountVoters(cstate.committed_config()) < replication_factor) {
          // Add a server to the config if it is under-replicated.
          //
          // This is an idempotent operation due to a CAS enforced on the
          // committed config's opid_index.
          rpcs.emplace_back(new AsyncAddReplicaTask(
              master_, tablet, cstate, RaftPeerPB::VOTER, &rng_));
        }

      // When --raft_prepare_replacement_before_eviction is enabled, we
      // consider whether to add or evict replicas based on the health report
      // included in the leader's tablet report. Since only the leader tracks
      // health, we ignore reports from non-leaders in this case. Also, making
      // the changes recommended by Should{Add,Evict}Replica() assumes that the
      // leader replica has already committed the configuration it's working with.
      } else if (!cstate.has_pending_config() &&
                 !cstate.leader_uuid().empty() &&
                 cstate.leader_uuid() == ts_desc->permanent_uuid()) {
        const auto& config = cstate.committed_config();
        string to_evict;
        if (PREDICT_TRUE(FLAGS_catalog_manager_evict_excess_replicas) &&
            ShouldEvictReplica(config, cstate.leader_uuid(), replication_factor, &to_evict)) {
          DCHECK(!to_evict.empty());
          rpcs.emplace_back(new AsyncEvictReplicaTask(
              master_, tablet, cstate, std::move(to_evict)));
        } else if (FLAGS_master_add_server_when_underreplicated &&
                   ShouldAddReplica(config, replication_factor,
                                    uuids_ignored_for_underreplication)) {
          rpcs.emplace_back(new AsyncAddReplicaTask(
              master_, tablet, cstate, RaftPeerPB::NON_VOTER, &rng_));
        } else if (FLAGS_catalog_manager_step_down_leader_for_replacement &&
                   ShouldStepDownLeaderForReplacement(
                       config, cstate.leader_uuid(), replication_factor)) {
          // The leader is marked with 'replace' and can't be evicted while it
          // remains the leader; make it step down so a later report can evict
          // it. Recovers moves whose client-driven step-down was interrupted.
          rpcs.emplace_back(new AsyncLeaderStepDownForReplacementTask(
              master_, tablet, cstate.leader_uuid()));
        }
      }
    }

    // 8. Send an AlterSchema RPC if the tablet has an old schema version.
    uint32_t table_schema_version = table->metadata().state().pb.version();
    if (report.has_schema_version() &&
        report.schema_version() != table_schema_version) {
      if (report.schema_version() > table_schema_version) {
        LOG(ERROR) << Substitute("TS $0 has reported a schema version greater "
            "than the current one for tablet $1. Expected version $2 got $3 (corruption)",
            ts_desc->ToString(), tablet->ToString(), table_schema_version,
            report.schema_version());
      } else {
        LOG(INFO) << Substitute("TS $0 does not have the latest schema for tablet $1. "
            "Expected version $2 got $3", ts_desc->ToString(), tablet->ToString(),
            table_schema_version, report.schema_version());
      }

      // It's possible that the tablet being reported is a laggy replica, and
      // in fact the leader has already received an AlterTable RPC. That's OK,
      // though -- it'll safely ignore it if we send another.
      rpcs.emplace_back(new AsyncAlterTable(master_, tablet));
    }

    // 9. If the tablet was mutated, add it to the tablets to be re-persisted.
    //
    // Done here and not on a per-mutation basis to avoid duplicate entries.
    if (tablet_was_mutated) {
      mutated_tablets.push_back(tablet);
      mutated_table_ids.emplace(table->id());
    }

    // 10. Process the report's tablet statistics.
    //
    // The tserver only reports the LEADER replicas it owns.
    if (report.has_consensus_state() &&
        report.consensus_state().leader_uuid() == ts_desc->permanent_uuid()) {
      if (report.has_stats()) {
        // For the versions >= 1.11.x, the tserver reports stats. But keep in
        // mind that 'live_row_count' is not supported for the legacy replicas.
        tablet->table()->UpdateStatsMetrics(tablet_id, tablet->GetStats(), report.stats());
        tablet->UpdateStats(report.stats());
      } else {
        // For the versions < 1.11.x, the tserver doesn't report stats. Thus,
        // the metrics from the stats should be hidden, for example, when it's
        // in the upgrade/downgrade process or in a mixed environment.
        tablet->table()->InvalidateMetrics(tablet_id);
      }
    }
  }

  // 11. Unlock the tables; we no longer need to access their state.
  tables_lock.Unlock();

  // 12. Write all tablet mutations to the catalog table.
  //
  // SysCatalogTable::Write will short-circuit the case where the data has not
  // in fact changed since the previous version and avoid any unnecessary
  // mutations. The generated sequence of actions may be split into multiple
  // writes to the system catalog tablet to keep the size of each write request
  // under the specified threshold.
  {
    SysCatalogTable::Actions actions;
    actions.tablets_to_update = std::move(mutated_tablets);
    // Updating the status of replicas on the same tablet server can be safely
    // chunked. Even if some chunks of the update fails, it should not lead to
    // bigger inconsistencies than simply not updating the status of a single
    // replica on that tablet server (i.e., rejecting the whole tablet report).
    // In addition, the nature of such failures is transient, and it's expected
    // that the next successfully processed tablet report from the tablet server
    // will fix the partial update.
    const auto write_mode = FLAGS_catalog_manager_enable_chunked_tablet_reports
        ? SysCatalogTable::WriteMode::CHUNKED
        : SysCatalogTable::WriteMode::ATOMIC;
    auto s = sys_catalog_->Write(std::move(actions), write_mode);
    if (PREDICT_FALSE(!s.ok())) {
      LOG(ERROR) << Substitute(
          "Error updating tablets from $0: $1. Tablet report was: $2",
          ts_desc->permanent_uuid(), s.ToString(), SecureShortDebugString(full_report));
      return s;
    }
  }

  // Having successfully written the tablet mutations, this function cannot
  // fail from here on out.

  // 13. Publish the in-memory tablet mutations and release the locks.
  tablets_lock.Commit();

  // 14. Process all tablet schema version changes.
  //
  // This is separate from tablet state mutations because only tablet in-memory
  // state (and table on-disk state) is changed.
  for (const auto& e : tablet_infos) {
    const string& tablet_id = e.first;
    const scoped_refptr<TabletInfo>& tablet = e.second;
    const ReportedTabletPB& report = *FindOrDie(reports, tablet_id);

    if (report.has_schema_version()) {
      HandleTabletSchemaVersionReport(tablet, report.schema_version());
    }
  }

  // 15. Send all queued RPCs.
  for (auto& rpc : rpcs) {
    if (rpc->table()->ContainsTask(rpc->tablet_id(), rpc->description())) {
      // There are some tasks with the same tablet_id, alter type (and permanent_uuid
      // for some specific tasks) already running, here we just ignore the rpc to avoid
      // sending duplicate requests, maybe it will be sent the next time the tserver heartbeats.
      VLOG(1) << Substitute("Not sending duplicate request: $0", rpc->description());
      continue;
    }
    rpc->table()->AddTask(rpc->tablet_id(), rpc);
    WARN_NOT_OK(rpc->Run(), Substitute("Failed to send $0", rpc->description()));
  }

  // 16. Invalidate corresponding entries in the table locations cache.
  if (table_locations_cache_) {
    for (const auto& table_id : mutated_table_ids) {
      table_locations_cache_->Remove(table_id);
    }
  }

  return Status::OK();
}

string CatalogManager::GetClusterId() const {
  std::lock_guard l(cluster_id_lock_);
  return cluster_id_;
}

int64_t CatalogManager::GetLatestNotificationLogEventId() {
  DCHECK(hms_catalog_);
  leader_lock_.AssertAcquiredForReading();
  return hms_notification_log_event_id_;
}

Status CatalogManager::InitLatestNotificationLogEventId() {
  DCHECK(hms_catalog_);
  leader_lock_.AssertAcquiredForWriting();
  int64_t hms_notification_log_event_id;
  RETURN_NOT_OK(sys_catalog_->GetLatestNotificationLogEventId(&hms_notification_log_event_id));
  hms_notification_log_event_id_ = hms_notification_log_event_id;
  LOG(INFO) << "Last processed Hive Metastore notification event ID: "
            << hms_notification_log_event_id_;
  return Status::OK();
}

Status CatalogManager::StoreLatestNotificationLogEventId(int64_t event_id) {
  DCHECK(hms_catalog_);
  DCHECK_GT(event_id, hms_notification_log_event_id_);
  leader_lock_.AssertAcquiredForReading();
  {
    SysCatalogTable::Actions actions;
    actions.hms_notification_log_event_id = event_id;
    RETURN_NOT_OK_PREPEND(sys_catalog()->Write(std::move(actions)),
                          "Failed to update processed Hive Metastore "
                          "notification log ID in the sys catalog table");
  }
  hms_notification_log_event_id_ = event_id;
  return Status::OK();
}

std::shared_ptr<RaftConsensus> CatalogManager::master_consensus() const {
  // CatalogManager::InitSysCatalogAsync takes lock_ in exclusive mode in order
  // to initialize sys_catalog_, so it's sufficient to take lock_ in shared mode
  // here to protect access to sys_catalog_.
  shared_lock l(lock_);
  if (!sys_catalog_) {
    return nullptr;
  }
  return sys_catalog_->tablet_replica()->shared_consensus();
}

void CatalogManager::SendAlterTableRequest(const scoped_refptr<TableInfo>& table) {
  vector<scoped_refptr<TabletInfo>> tablets;
  table->GetAllTablets(&tablets);

  for (const scoped_refptr<TabletInfo>& tablet : tablets) {
    scoped_refptr<AsyncAlterTable> task = new AsyncAlterTable(master_, tablet);
    table->AddTask(tablet->id(), task);
    WARN_NOT_OK(task->Run(), "Failed to send alter table request");
  }
}

void CatalogManager::SendDeleteTableRequest(const scoped_refptr<TableInfo>& table,
                                            const string& deletion_msg) {
  vector<scoped_refptr<TabletInfo>> tablets;
  table->GetAllTablets(&tablets);

  for (const scoped_refptr<TabletInfo>& tablet : tablets) {
    TabletMetadataLock l(tablet.get(), LockMode::READ);
    SendDeleteTabletRequest(tablet, l, deletion_msg);
  }
}

void CatalogManager::SendDeleteTabletRequest(const scoped_refptr<TabletInfo>& tablet,
                                             const TabletMetadataLock& tablet_lock,
                                             const string& deletion_msg) {
  if (!tablet_lock.data().pb.has_consensus_state()) {
    // We could end up here if we're deleting a tablet that never made it to
    // the CREATING state. That would mean no replicas were ever assigned, so
    // there's nothing to delete.
    LOG(INFO) << "Not sending DeleteTablet requests; no consensus state for tablet "
              << tablet->id();
    return;
  }
  const ConsensusStatePB& cstate = tablet_lock.data().pb.consensus_state();
  LOG_WITH_PREFIX(INFO)
      << "Sending DeleteTablet for " << cstate.committed_config().peers().size()
      << " replicas of tablet " << tablet->id();
  for (const auto& peer : cstate.committed_config().peers()) {
    scoped_refptr<AsyncDeleteReplica> task = new AsyncDeleteReplica(
        master_, peer.permanent_uuid(), tablet->table().get(), tablet->id(),
        TABLET_DATA_DELETED, nullopt, deletion_msg);
    tablet->table()->AddTask(tablet->id(), task);
    WARN_NOT_OK(task->Run(), Substitute(
        "Failed to send DeleteReplica request for tablet $0", tablet->id()));
  }
}

void CatalogManager::ExtractTabletsToProcess(
    vector<scoped_refptr<TabletInfo>>* tablets_to_process) {

  shared_lock l(lock_);

  // TODO(matteo.bertozzi): At the moment we loop through all the tablets
  //       we can keep a set of tablets waiting for "assignment"
  //       or just a counter to avoid to take the lock and loop through the tablets
  //       if everything is "stable".

  // 'tablets_to_process' elements must be partially ordered in the same way as
  // table->GetAllTablets(); see the locking rules at the top of the file.
  for (const auto& table_entry : table_ids_map_) {
    scoped_refptr<TableInfo> table = table_entry.second;
    TableMetadataLock table_lock(table.get(), LockMode::READ);
    if (table_lock.data().is_deleted()) {
      continue;
    }

    vector<scoped_refptr<TabletInfo>> tablets;
    table->GetAllTablets(&tablets);
    for (const auto& tablet : tablets) {
      TabletMetadataLock tablet_lock(tablet.get(), LockMode::READ);
      if (tablet_lock.data().is_deleted() ||
          tablet_lock.data().is_running()) {
        continue;
      }
      tablets_to_process->emplace_back(tablet);
    }
  }
}

void CatalogManager::ExtractDeletedTablesAndTablets(
    vector<scoped_refptr<TableInfo>>* deleted_tables,
    vector<scoped_refptr<TabletInfo>>* deleted_tablets) {
  shared_lock l(lock_);
  for (const auto& table_entry : table_ids_map_) {
    scoped_refptr<TableInfo> table = table_entry.second;
    TableMetadataLock table_lock(table.get(), LockMode::READ);
    if (table_lock.data().is_deleted()) {
      deleted_tables->emplace_back(table);
    }
  }
  for (const auto& tablet_entry : tablet_map_) {
    scoped_refptr<TabletInfo> tablet = tablet_entry.second;
    TableMetadataLock table_lock(tablet->table().get(), LockMode::READ);
    TabletMetadataLock tablet_lock(tablet.get(), LockMode::READ);
    if ((tablet_lock.data().is_deleted() || table_lock.data().is_deleted()) &&
        !IsCDCRetainedDroppedTablet(tablet->id())) {
      deleted_tablets->emplace_back(tablet);
    }
  }
}

// Check if it's time to roll TokenSigner's key. There's a bit of subtlety here:
// we shouldn't start exporting a key until it is properly persisted.
// So, the protocol is:
//   1) Generate a new TSK.
//   2) Try to write it to the system table.
//   3) Pass it back to the TokenSigner on success.
//   4) Check and switch TokenSigner to the new key if it's time to do so.
Status CatalogManager::TryGenerateNewTskUnlocked() {
  TokenSigner* signer = master_->token_signer();
  unique_ptr<security::TokenSigningPrivateKey> tsk;
  RETURN_NOT_OK(signer->CheckNeedKey(&tsk));
  if (tsk) {
    // First save the new TSK into the system table.
    TokenSigningPrivateKeyPB tsk_pb;
    tsk->ExportPB(&tsk_pb);
    SysTskEntryPB sys_entry;
    sys_entry.mutable_tsk()->Swap(&tsk_pb);
    MAYBE_INJECT_RANDOM_LATENCY(
        FLAGS_catalog_manager_inject_latency_prior_tsk_write_ms);
    RETURN_NOT_OK(sys_catalog_->AddTskEntry(sys_entry));
    LOG_WITH_PREFIX(INFO) << "Generated new TSK " << tsk->key_seq_num();
    // Then add the new TSK into the signer.
    RETURN_NOT_OK(signer->AddKey(std::move(tsk)));
  }
  return signer->TryRotateKey();
}

Status CatalogManager::LoadTskEntries(set<string>* expired_entry_ids) {
  TskEntryLoader loader;
  RETURN_NOT_OK(sys_catalog_->VisitTskEntries(&loader));
  for (const auto& key : loader.entries()) {
    LOG_WITH_PREFIX(INFO) << "Loaded TSK: " << key.key_seq_num();
  }
  if (expired_entry_ids) {
    set<string> ref(loader.expired_entry_ids());
    *expired_entry_ids = std::move(ref);
  }
  return master_->token_signer()->ImportKeys(loader.entries());
}

Status CatalogManager::LoadTspkEntries(vector<TokenSigningPublicKeyPB>* keys) {
  TskEntryLoader loader;
  RETURN_NOT_OK(sys_catalog_->VisitTskEntries(&loader));
  for (const auto& private_key : loader.entries()) {
    // Extract public parts of the loaded keys for the verifier.
    TokenSigningPrivateKey tsk(private_key, tsk_private_key_password_);
    TokenSigningPublicKeyPB key;
    tsk.ExportPublicKeyPB(&key);
    auto key_seq_num = key.key_seq_num();
    keys->emplace_back(std::move(key));
    VLOG(2) << "read public part of TSK " << key_seq_num;
  }
  return Status::OK();
}

Status CatalogManager::DeleteTskEntries(const set<string>& entry_ids) {
  leader_lock_.AssertAcquiredForWriting();
  RETURN_NOT_OK(sys_catalog_->RemoveTskEntries(entry_ids));
  string msg = "Deleted TSKs: ";
  msg += JoinMapped(
      entry_ids,
      [](const string& id) {
        return Substitute("$0", SysCatalogTable::TskEntryIdToSeqNumber(id));
      },
      " ");
  LOG_WITH_PREFIX(INFO) << msg;
  return Status::OK();
}

struct DeferredAssignmentActions {
  vector<scoped_refptr<TabletInfo>> tablets_to_add;
  vector<scoped_refptr<TabletInfo>> tablets_to_update;
  vector<scoped_refptr<TabletInfo>> needs_create_rpc;
};

void CatalogManager::HandleAssignPreparingTablet(const scoped_refptr<TabletInfo>& tablet,
                                                 DeferredAssignmentActions* deferred) {
  // The tablet was just created (probably by a CreateTable RPC).
  // Update the state to "creating" to be ready for the creation request.
  tablet->mutable_metadata()->mutable_dirty()->set_state(
    SysTabletsEntryPB::CREATING, "Sending initial creation of tablet");
  deferred->tablets_to_update.emplace_back(tablet);
  deferred->needs_create_rpc.emplace_back(tablet);
  VLOG(1) << "Assign new tablet " << tablet->ToString();
}

void CatalogManager::HandleAssignCreatingTablet(const scoped_refptr<TabletInfo>& tablet,
                                                DeferredAssignmentActions* deferred,
                                                scoped_refptr<TabletInfo>* new_tablet) {
  MonoDelta time_since_updated =
      MonoTime::Now() - tablet->last_create_tablet_time();
  int64_t remaining_timeout_ms =
      FLAGS_tablet_creation_timeout_ms - time_since_updated.ToMilliseconds();

  // Skip the tablet if the assignment timeout is not yet expired
  if (remaining_timeout_ms > 0) {
    VLOG(2) << Substitute("Tablet $0 still being created. $1ms remain until timeout",
                          tablet->ToString(), remaining_timeout_ms);
    return;
  }

  const PersistentTabletInfo& old_info = tablet->metadata().state();

  const optional<string> dimension_label = old_info.pb.has_dimension_label()
      ? make_optional(old_info.pb.dimension_label()) : nullopt;
  // The "tablet creation" was already sent, but we didn't receive an answer
  // within the timeout. So the tablet will be replaced by a new one.
  scoped_refptr<TabletInfo> replacement = CreateTabletInfo(tablet->table(),
                                                           old_info.pb.partition(),
                                                           dimension_label);
  LOG_WITH_PREFIX(WARNING) << Substitute("Tablet $0 was not created within the "
      "allowed timeout. Replacing with a new tablet $1",
      tablet->ToString(), replacement->id());

  // Mark old tablet as replaced.
  const time_t timestamp = time(nullptr);
  tablet->mutable_metadata()->mutable_dirty()->set_state(
      SysTabletsEntryPB::REPLACED,
      Substitute("Replaced by $0 at $1", replacement->id(), TimestampAsString(timestamp)));
  tablet->mutable_metadata()->mutable_dirty()->pb.set_delete_timestamp(timestamp);

  // Mark new tablet as being created.
  replacement->mutable_metadata()->mutable_dirty()->set_state(
    SysTabletsEntryPB::CREATING,
    Substitute("Replacement for $0", tablet->id()));

  deferred->tablets_to_update.emplace_back(tablet);
  deferred->tablets_to_add.emplace_back(replacement);
  deferred->needs_create_rpc.emplace_back(replacement);
  VLOG(1) << Substitute("Replaced tablet $0 with $1 (table $2)",
                        tablet->id(), replacement->id(),
                        tablet->table()->ToString());

  new_tablet->swap(replacement);
}

// TODO(unknown): we could batch the IO onto a background thread.
//                but this is following the current HandleReportedTablet()
void CatalogManager::HandleTabletSchemaVersionReport(
    const scoped_refptr<TabletInfo>& tablet,
    uint32_t version) {
  // Update the schema version if it's the latest
  tablet->set_reported_schema_version(version);

  // Verify if it's the last tablet report, and the alter completed.
  const scoped_refptr<TableInfo>& table = tablet->table();
  TableMetadataLock l(table.get(), LockMode::WRITE);
  if (l.data().is_deleted() || l.data().pb.state() != SysTablesEntryPB::ALTERING) {
    return;
  }

  uint32_t current_version = l.data().pb.version();
  if (table->IsAlterInProgress(current_version)) {
    return;
  }

  // Update the state from altering and remove the last fully applied
  // schema (if it exists).
  //
  // The final state depends on the state before the alteration. If the
  // alteration is for a soft-deleted table, the state changes to
  // 'SOFT_DELETED'. If the alteration is for a regular table, the state changes
  // to 'RUNNING'.
  auto* st = l.mutable_data();
  auto& pb = st->pb;
  pb.clear_fully_applied_schema();
  // The 'soft_deleted_reserved_seconds' field is present only for tables
  // in the 'SOFT_DELETED' state.
  if (pb.has_soft_deleted_reserved_seconds() &&
      pb.soft_deleted_reserved_seconds() != UINT32_MAX) {
    st->set_state(SysTablesEntryPB::SOFT_DELETED,
                  Substitute("table soft-deleted at $0",
                             pb.has_delete_timestamp()
                                 ? std::to_string(pb.delete_timestamp())
                                 : LocalTimeAsString()));
  } else {
    st->set_state(SysTablesEntryPB::RUNNING,
                  Substitute("current schema version=$0", current_version));
  }

  {
    SysCatalogTable::Actions actions;
    actions.table_to_update = table;
    Status s = sys_catalog_->Write(std::move(actions));
    if (PREDICT_FALSE(!s.ok())) {
      LOG_WITH_PREFIX(WARNING)
          << "An error occurred while updating sys-tables: " << s.ToString();
      return;
    }
  }

  l.Commit();
  LOG_WITH_PREFIX(INFO) << Substitute("$0 alter complete (version $1)",
                                      table->ToString(), current_version);
}

Status CatalogManager::ProcessPendingAssignments(
    const vector<scoped_refptr<TabletInfo>>& tablets) {
  VLOG(1) << "Processing pending assignments";

  // Take write locks on all tablets to be processed, and ensure that they are
  // unlocked at the end of this scope.
  TabletMetadataGroupLock lock_in(LockMode::RELEASED);
  lock_in.AddMutableInfos(tablets);
  lock_in.Lock(LockMode::WRITE);

  DeferredAssignmentActions deferred;

  // Any tablets created by the helper functions will also be created in a
  // locked state, so we must ensure they are unlocked before we return to
  // avoid deadlocks.
  //
  // Must be declared after 'deferred' so that tablets are properly unlocked
  // before being destroyed.
  TabletMetadataGroupLock lock_out(LockMode::WRITE);

  // Iterate over each of the tablets and handle it, whatever state
  // it may be in. The actions required for the tablet are collected
  // into 'deferred'.
  for (const auto& tablet : tablets) {
    SysTabletsEntryPB::State t_state = tablet->metadata().state().pb.state();

    switch (t_state) {
      case SysTabletsEntryPB::PREPARING:
        HandleAssignPreparingTablet(tablet, &deferred);
        break;

      case SysTabletsEntryPB::CREATING:
      {
        scoped_refptr<TabletInfo> new_tablet;
        HandleAssignCreatingTablet(tablet, &deferred, &new_tablet);
        if (new_tablet) {
          lock_out.AddMutableInfo(new_tablet.get());
        }
        break;
      }
      default:
        VLOG(2) << Substitute("Nothing to do for tablet $0: $1", tablet->id(),
                              SysTabletsEntryPB_State_Name(t_state));
        break;
    }
  }

  // Nothing to do
  if (deferred.tablets_to_add.empty() &&
      deferred.tablets_to_update.empty() &&
      deferred.needs_create_rpc.empty()) {
    return Status::OK();
  }

  {
    TSDescriptorVector ts_descs;
    master_->ts_manager()->GetDescriptorsAvailableForPlacement(&ts_descs);
    PlacementPolicy policy(std::move(ts_descs), &rng_);
    auto it = deferred.needs_create_rpc.begin();
    while (it != deferred.needs_create_rpc.end()) {
      // NOTE: if we fail to select replicas on the first pass (due to
      // insufficient Tablet Servers being online), we will still try
      // again unless the tablet/table creation is cancelled.
      Status s = SelectReplicasForTablet(policy, (*it).get());
      if (s.ok()) {
        it++;
      } else {
        // The state of CREATING means the catalog manager has selected replicas for the tablet
        // and waits for CreateTablet RPC finished. If selecting replicas for the tablet fails,
        // it needs to recover the state to PREPARING, or its state will become CREATING later
        // and waits for a long time(defined by FLAGS_tablet_creation_timeout_ms) to create a
        // new tablet to replace it.
        (*it)->mutable_metadata()->mutable_dirty()->set_state(
            SysTabletsEntryPB::PREPARING, "Sending initial creation of tablet");
        LOG(ERROR) << Substitute("Error selecting replicas for tablet $0, reason: $1",
                                 (*it)->id(), s.ToString());
        it = deferred.needs_create_rpc.erase(it);
      }
    }
  }

  // Update the sys catalog with the new set of tablets/metadata.
  {
    SysCatalogTable::Actions actions;
    actions.tablets_to_add = deferred.tablets_to_add;
    actions.tablets_to_update = deferred.tablets_to_update;
    RETURN_NOT_OK_PREPEND(sys_catalog_->Write(std::move(actions)),
                          "error persisting updated tablet metadata");
  }

  // Expose tablet metadata changes before the new tablets themselves.
  lock_out.Commit();
  lock_in.Commit();

  for (const auto& t : deferred.tablets_to_add) {
    // We can't reuse the WRITE tablet locks from committer_out for this
    // because AddRemoveTablets() will read from the clean state, which is
    // empty for these brand new tablets.
    TabletMetadataLock l(t.get(), LockMode::READ);
    t->table()->AddRemoveTablets({ t }, {});
  }

  // Acquire the global lock to publish the new tablets.
  {
    std::lock_guard l(lock_);
    for (const auto& t : deferred.tablets_to_add) {
      tablet_map_[t->id()] = t;
    }
  }

  // Send DeleteTablet requests to tablet servers serving deleted tablets.
  // This is asynchronous / non-blocking.
  for (const auto& tablet : deferred.tablets_to_update) {
    TabletMetadataLock l(tablet.get(), LockMode::READ);
    if (l.data().is_deleted()) {
      SendDeleteTabletRequest(tablet, l, l.data().pb.state_msg());
    }
  }

  // Send the CreateTablet() requests to the servers. This is asynchronous / non-blocking.
  for (const auto& tablet : deferred.needs_create_rpc) {
    TabletMetadataLock l(tablet.get(), LockMode::READ);
    SendCreateTabletRequest(tablet, l);
  }
  return Status::OK();
}

Status CatalogManager::SelectReplicasForTablet(const PlacementPolicy& policy,
                                               TabletInfo* tablet) {
  DCHECK(tablet);
  TableMetadataLock table_guard(tablet->table().get(), LockMode::READ);
  if (!table_guard.data().pb.IsInitialized()) {
    return Status::InvalidArgument(
        Substitute("TableInfo for tablet $0 is not initialized (aborted CreateTable attempt?)",
                   tablet->id()));
  }

  int nreplicas = table_guard.data().pb.num_replicas();
  // Try to place the majority of replicas for the tablet when the number of live
  // tablet servers less than the required number of replicas.
  if (policy.ts_num() < nreplicas &&
      FLAGS_allow_creating_under_replicated_tables) {
    // The Raft protocol requires at least (replication_factor / 2) + 1 live replicas
    // to form a quorum.  Since Kudu places at most one replica of a tablet at one tablet
    // server, it's necessary to have at least (replication_factor / 2) + 1 live tablet
    // servers in a cluster to allow the tablet to serve read and write requests.
    if (policy.ts_num() < consensus::MajoritySize(nreplicas)) {
      return Status::InvalidArgument(
          Substitute("need at least $0 out of $1 replicas to form a Raft quorum, "
                     "but only $2 tablet servers are online",
                     consensus::MajoritySize(nreplicas), nreplicas, policy.ts_num()));
    }
    nreplicas = policy.ts_num();
  }

  if (policy.ts_num() < nreplicas) {
    return Status::InvalidArgument(
        Substitute("Not enough tablet servers are online for table '$0'. Need at least $1 "
                   "replicas, but only $2 tablet servers are available",
                   table_guard.data().name(), nreplicas, policy.ts_num()));
  }

  ConsensusStatePB* cstate = tablet->mutable_metadata()->
      mutable_dirty()->pb.mutable_consensus_state();
  cstate->set_current_term(kMinimumTerm);
  RaftConfigPB* config = cstate->mutable_committed_config();
  DCHECK_EQ(0, config->peers_size()) << "RaftConfig not empty: "
                                     << SecureShortDebugString(*config);
  config->clear_peers();
  // Maintain ability to downgrade Kudu to a version with LocalConsensus.
  config->set_obsolete_local(nreplicas == 1);
  config->set_opid_index(consensus::kInvalidOpIdIndex);

  // Get the dimension, table id, and range start key of the tablet.
  optional<string> dimension = nullopt;
  optional<string> table_id = nullopt;
  optional<string> range_key_start = nullopt;
  if (tablet->metadata().state().pb.has_dimension_label()) {
    dimension = tablet->metadata().state().pb.dimension_label();
  }
  if (FLAGS_enable_range_replica_placement) {
    Partition partition;
    if (tablet->metadata().state().pb.has_partition()) {
      const auto& tablet_partition = tablet->metadata().state().pb.partition();
      Partition::FromPB(tablet_partition, &partition);
    }
    range_key_start = partition.begin().range_key();
    VLOG(1) << Substitute("range_key_start is set to $0", range_key_start.value());
    table_id = tablet->metadata().state().pb.table_id();
    VLOG(1) << Substitute("table_id is set to $0", table_id.value());
  }

  // Select the set of replicas for the tablet.
  TSDescriptorVector descriptors;
  RETURN_NOT_OK_PREPEND(policy.PlaceTabletReplicas(
      nreplicas, dimension, range_key_start, table_id, &descriptors),
                        Substitute("failed to place replicas for tablet $0 "
                                   "(table '$1')",
                                   tablet->id(), table_guard.data().name()));
  for (const auto& desc : descriptors) {
    ServerRegistrationPB reg;
    RETURN_NOT_OK(desc->GetRegistration(&reg));

    RaftPeerPB* peer = config->add_peers();
    peer->set_member_type(RaftPeerPB::VOTER);
    peer->set_permanent_uuid(desc->permanent_uuid());

    for (const HostPortPB& addr : reg.rpc_addresses()) {
      peer->mutable_last_known_addr()->CopyFrom(addr);
    }
  }

  return Status::OK();
}

void CatalogManager::SendCreateTabletRequest(const scoped_refptr<TabletInfo>& tablet,
                                             const TabletMetadataLock& tablet_lock) {
  const RaftConfigPB& config =
      tablet_lock.data().pb.consensus_state().committed_config();
  tablet->set_last_create_tablet_time(MonoTime::Now());
  for (const RaftPeerPB& peer : config.peers()) {
    scoped_refptr<AsyncCreateReplica> task = new AsyncCreateReplica(
        master_, peer.permanent_uuid(), tablet, tablet_lock);
    tablet->table()->AddTask(tablet->id(), task);
    WARN_NOT_OK(task->Run(), "Failed to send new tablet request");
  }
}

Status CatalogManager::ProcessDeletedTablets(const vector<scoped_refptr<TabletInfo>>& tablets,
                                             time_t current_timestamp) {
  TabletMetadataGroupLock tablets_lock(LockMode::RELEASED);
  tablets_lock.AddMutableInfos(tablets);
  tablets_lock.Lock(LockMode::WRITE);

  vector<scoped_refptr<TabletInfo>> tablets_to_clean_up;
  for (const auto& tablet : tablets) {
    if (current_timestamp - tablet->metadata().state().pb.delete_timestamp() >
        FLAGS_metadata_for_deleted_table_and_tablet_reserved_secs) {
      tablets_to_clean_up.emplace_back(tablet);
    }
  }
  // Persist the changes to the sys.catalog table.
  SysCatalogTable::Actions actions;
  actions.tablets_to_delete = tablets_to_clean_up;
  const auto write_mode = FLAGS_enable_chunked_tablet_writes ? SysCatalogTable::WriteMode::CHUNKED
                                                              : SysCatalogTable::WriteMode::ATOMIC;
  Status s = sys_catalog_->Write(std::move(actions), write_mode);
  if (PREDICT_FALSE(!s.ok())) {
    s = s.CloneAndPrepend("an error occurred while writing to the sys-catalog");
    LOG(WARNING) << s.ToString();
    return s;
  }
  // Remove expired tablets from the global map.
  {
    std::lock_guard l(lock_);
    for (const auto& t : tablets_to_clean_up) {
      DCHECK(ContainsKey(tablet_map_, t->id()));
      tablet_map_.erase(t->id());
      VLOG(1) << "Cleaned up deleted tablet: " << t->id();
    }
  }
  tablets_lock.Unlock();
  return Status::OK();
}

Status CatalogManager::ProcessDeletedTables(const vector<scoped_refptr<TableInfo>>& tables,
                                            time_t current_timestamp) {
  TableMetadataGroupLock tables_lock(LockMode::RELEASED);
  tables_lock.AddMutableInfos(tables);
  tables_lock.Lock(LockMode::WRITE);

  for (const auto& table : tables) {
    if (current_timestamp - table->metadata().state().pb.delete_timestamp() >
        FLAGS_metadata_for_deleted_table_and_tablet_reserved_secs) {
      SysCatalogTable::Actions action;
      action.table_to_delete = table;
      Status s = sys_catalog_->Write(std::move(action));
      if (PREDICT_FALSE(!s.ok())) {
        s = s.CloneAndPrepend("an error occurred while writing to the sys-catalog");
        LOG(WARNING) << s.ToString();
        return s;
      }

      std::lock_guard l(lock_);
      DCHECK(ContainsKey(table_ids_map_, table->id()));
      table_ids_map_.erase(table->id());
      VLOG(1) << "Cleaned up deleted table: " << table->ToString();
    }
  }

  tables_lock.Unlock();
  return Status::OK();
}

Status CatalogManager::BuildLocationsForTablet(
    const scoped_refptr<TabletInfo>& tablet,
    ReplicaTypeFilter filter,
    bool use_external_addr,
    TabletLocationsPB* locs_pb,
    TSInfosDict* ts_infos_dict) {
  TabletMetadataLock l_tablet(tablet.get(), LockMode::READ);
  if (PREDICT_FALSE(l_tablet.data().is_deleted())) {
    return Status::NotFound("Tablet deleted", l_tablet.data().pb.state_msg());
  }

  if (PREDICT_FALSE(!l_tablet.data().is_running())) {
    return Status::ServiceUnavailable("Tablet not running");
  }

  // Guaranteed because the tablet is RUNNING.
  DCHECK(l_tablet.data().pb.has_consensus_state());

  const ConsensusStatePB& cstate = l_tablet.data().pb.consensus_state();

  if (ts_infos_dict) {
    locs_pb->mutable_interned_replicas()->Reserve(cstate.committed_config().peers().size());
  }

  for (const consensus::RaftPeerPB& peer : cstate.committed_config().peers()) {
    DCHECK(!peer.has_health_report()); // Health report shouldn't be persisted.
    switch (filter) {
      case VOTER_REPLICA:
        if (!peer.has_member_type() ||
            peer.member_type() != consensus::RaftPeerPB::VOTER) {
          // Jump to the next iteration of the outside cycle.
          continue;
        }
        break;

      case ANY_REPLICA:
        break;

      default:
        {
          const string err_msg = Substitute(
              "$0: unsupported replica type filter", filter);
          LOG(DFATAL) << err_msg;
          return Status::InvalidArgument(err_msg);
        }
    }

    // Helper function to create a TSInfoPB.
    auto fill_tsinfo_pb = [this, &peer, use_external_addr](TSInfoPB* tsinfo_pb) {
      tsinfo_pb->set_permanent_uuid(peer.permanent_uuid());
      shared_ptr<TSDescriptor> ts_desc;
      if (master_->ts_manager()->LookupTSByUUID(peer.permanent_uuid(), &ts_desc)) {
        ts_desc->GetTSInfoPB(tsinfo_pb, use_external_addr);
        return true;
      }
      // If we've never received a heartbeat from the tserver, we'll fall back
      // to the last known RPC address in the RaftPeerPB.
      //
      // TODO(wdberkeley): We should track these RPC addresses in the master table itself.
      //
      if (!use_external_addr) {
        tsinfo_pb->add_rpc_addresses()->CopyFrom(peer.last_known_addr());
        return true;
      }
      return false;
    };

    const auto role = GetParticipantRole(peer, cstate);
    const optional<string> dimension = l_tablet.data().pb.has_dimension_label()
        ? make_optional(l_tablet.data().pb.dimension_label()) : nullopt;

    // Don't even add a TSInfo entry when using external addresses if
    // proxy-advertised address for the peer isn't yet known at this point.
    // That's to avoid exposing internal addresses to clients running outside
    // of the cluster since they cannot make requests to internal addresses
    // anyways, so from their standpoint a replica without such address
    // doesn't even exist.
    if (ts_infos_dict) {
      const auto idx = ts_infos_dict->LookupOrAdd(peer.permanent_uuid(), fill_tsinfo_pb);
      if (idx >= 0) {
        auto* interned_replica_pb = locs_pb->add_interned_replicas();
        interned_replica_pb->set_ts_info_idx(idx);
        interned_replica_pb->set_role(role);
        if (dimension) {
          interned_replica_pb->set_dimension_label(*dimension);
        }
      }
    } else {
      auto* replica_pb = locs_pb->add_deprecated_replicas();
      auto* arena = locs_pb->GetArena();
      TSInfoPB* tsi = google::protobuf::Arena::CreateMessage<TSInfoPB>(arena);
      if (fill_tsinfo_pb(tsi)) {
        replica_pb->set_allocated_ts_info(tsi);
        replica_pb->set_role(role);
      } else {
        if (!arena) {
          delete tsi;
        }
      }
    }
  }

  locs_pb->mutable_partition()->CopyFrom(tablet->metadata().state().pb.partition());
  locs_pb->set_tablet_id(tablet->id());

  // No longer used; always set to false.
  locs_pb->set_deprecated_stale(false);

  return Status::OK();
}

Status CatalogManager::GetTabletLocations(const string& tablet_id,
                                          ReplicaTypeFilter filter,
                                          bool use_external_addr,
                                          TabletLocationsPB* locs_pb,
                                          TSInfosDict* ts_infos_dict,
                                          const optional<string>& user) {
  leader_lock_.AssertAcquiredForReading();

  locs_pb->mutable_deprecated_replicas()->Clear();
  locs_pb->mutable_interned_replicas()->Clear();
  scoped_refptr<TabletInfo> tablet_info;
  {
    shared_lock l(lock_);
    // It's OK to return NOT_FOUND back to the client, even with authorization enabled,
    // because tablet IDs are randomly generated and don't carry user data.
    if (!FindCopy(tablet_map_, tablet_id, &tablet_info)) {
      return Status::NotFound(Substitute("Unknown tablet $0", tablet_id));
    }
  }
  // Allow service and super users to read metadata on any table, bypassing
  // fine-grained authz restrictions, if any are in effect.
  if (user && !master_->IsServiceUserOrSuperUser(*user)) {
    // Acquire the table lock and then check that the user is authorized to operate on
    // the table that the tablet belongs to.
    TableMetadataLock table_lock(tablet_info->table().get(), LockMode::READ);
    RETURN_NOT_OK(authz_provider_->AuthorizeGetTableMetadata(
        NormalizeTableName(table_lock.data().name()), *user, *user == table_lock.data().owner()));
  }

  return BuildLocationsForTablet(
      tablet_info, filter, use_external_addr, locs_pb, ts_infos_dict);
}

Status CatalogManager::GetTabletConsensusState(const string& tablet_id,
                                               ConsensusStatePB* cstate) const {
  leader_lock_.AssertAcquiredForReading();
  scoped_refptr<TabletInfo> tablet_info;
  {
    shared_lock l(lock_);
    if (!FindCopy(tablet_map_, tablet_id, &tablet_info)) {
      return Status::NotFound(Substitute("Unknown tablet $0", tablet_id));
    }
  }
  TabletMetadataLock tablet_l(tablet_info.get(), LockMode::READ);
  if (!tablet_l.data().pb.has_consensus_state()) {
    return Status::NotFound(Substitute("No consensus state for tablet $0", tablet_id));
  }
  *cstate = tablet_l.data().pb.consensus_state();
  return Status::OK();
}

Status CatalogManager::ReplaceTablet(const string& tablet_id, ReplaceTabletResponsePB* resp) {
  leader_lock_.AssertAcquiredForReading();

  // Lookup the tablet-to-be-replaced and get its table.
  scoped_refptr<TabletInfo> old_tablet;
  {
    shared_lock l(lock_);
    if (!FindCopy(tablet_map_, tablet_id, &old_tablet)) {
      return Status::NotFound(Substitute("Unknown tablet $0", tablet_id));
    }
  }
  scoped_refptr<TableInfo> table = old_tablet->table();

  // Lock the tablet-to-be-replaced (the "old" tablet).
  // We don't need to lock the table because we are not modifying its TableInfo.
  TabletMetadataLock l_old_tablet(old_tablet.get(), LockMode::WRITE);

  // It's possible that between when we looked up the old tablet and when we
  // acquired its lock that the old tablet was deleted.
  if (old_tablet->metadata().state().is_deleted()) {
    return Status::NotFound(Substitute("Tablet $0 already deleted", tablet_id));
  }

  // Create the TabletInfo for the replacement tablet.
  const SysTabletsEntryPB& replaced_pb = l_old_tablet.data().pb;
  scoped_refptr<TabletInfo> new_tablet(new TabletInfo(table, GenerateId()));
  TabletMetadataLock l_new_tablet(new_tablet.get(), LockMode::WRITE);
  SysTabletsEntryPB* new_metadata = &new_tablet->mutable_metadata()->mutable_dirty()->pb;
  new_metadata->set_state(SysTabletsEntryPB::PREPARING);
  new_metadata->mutable_partition()->CopyFrom(replaced_pb.partition());
  new_metadata->set_table_id(table->id());
  if (replaced_pb.has_dimension_label()) {
    new_metadata->set_dimension_label(replaced_pb.dimension_label());
  }

  const string replace_msg = Substitute("replaced by tablet $0", new_tablet->id());
  old_tablet->mutable_metadata()->mutable_dirty()->set_state(SysTabletsEntryPB::DELETED,
                                                             replace_msg);
  old_tablet->mutable_metadata()->mutable_dirty()->pb.set_delete_timestamp(time(nullptr));

  // Persist the changes to the syscatalog table.
  {
    SysCatalogTable::Actions actions;
    actions.tablets_to_add.push_back(new_tablet);
    actions.tablets_to_update.push_back(old_tablet);
    Status s = sys_catalog_->Write(std::move(actions));
    if (PREDICT_FALSE(!s.ok())) {
      s = s.CloneAndPrepend("an error occurred while writing to the sys-catalog");
      LOG(WARNING) << s.ToString();
      CheckIfNoLongerLeaderAndSetupError(s, resp);
      return s;
    }
  }

  // Now commit the in-memory state and modify the global tablet map.
  // The order of operations here is based on AlterTable.

  // Commit the in-memory state of the new tablet. This doesn't require the global
  // lock because the new tablet is not visible yet.
  l_new_tablet.Commit();

  // Add the new tablet to the global tablet map.
  {
    std::lock_guard l(lock_);
    InsertOrDie(&tablet_map_, new_tablet->id(), new_tablet);
  }

  // Next, add the new tablet and remove the old tablet from the table.
  {
    TabletMetadataLock l_new_tablet(new_tablet.get(), LockMode::READ);
    table->AddRemoveTablets({new_tablet}, {old_tablet});
  }

  // Commit state changes for the old tablet.
  l_old_tablet.Commit();

  // Finish up by kicking off the delete of the old tablet.
  {
    TabletMetadataLock l_old_tablet(old_tablet.get(), LockMode::READ);
    SendDeleteTabletRequest(old_tablet, l_old_tablet, replace_msg);
    background_tasks_->Wake();
  }

  LOG(INFO) << "ReplaceTablet: tablet " << old_tablet->id()
            << " deleted and replaced by tablet " << new_tablet->id();
  resp->set_replacement_tablet_id(new_tablet->id());
  return Status::OK();
}

Status CatalogManager::GetTableLocations(const GetTableLocationsRequestPB* req,
                                         GetTableLocationsResponsePB* resp,
                                         bool use_external_addr,
                                         const optional<string>& user) {
  // If start-key is > end-key report an error instead of swapping the two
  // since probably there is something wrong app-side.
  if (PREDICT_FALSE(req->has_partition_key_start() && req->has_partition_key_end()
      && req->partition_key_start() > req->partition_key_end())) {
    return Status::InvalidArgument("start partition key is greater than the end partition key");
  }
  if (PREDICT_FALSE(req->has_key_start() && req->has_key_end() &&
                    req->key_start().has_range_key() &&
                    req->key_end().has_range_key() &&
                    req->key_start().range_key() > req->key_end().range_key())) {
    return Status::InvalidArgument("start partition range key must not be "
                                   "greater than the end partition range key");
  }
  if (PREDICT_FALSE(req->has_max_returned_locations() &&
                    req->max_returned_locations() <= 0)) {
    return Status::InvalidArgument(
        "max_returned_locations must be greater than 0 if specified");
  }

  leader_lock_.AssertAcquiredForReading();

  // Lookup the table, verify if it exists, and then check that
  // the user is authorized to operate on the table.
  scoped_refptr<TableInfo> table;
  TableMetadataLock l;
  auto authz_func = [&] (const string& username, const string& table_name, const string& owner) {
    return SetupError(authz_provider_->AuthorizeGetTableMetadata(table_name, username,
                                                                 username == owner),
                      resp, MasterErrorPB::NOT_AUTHORIZED);
  };
  RETURN_NOT_OK(FindLockAndAuthorizeTable(
      *req, resp, LockMode::READ, authz_func, user, &table, &l));
  RETURN_NOT_OK(CheckIfTableDeletedOrNotRunning(&l, resp));

  vector<scoped_refptr<TabletInfo>> tablets_in_range;
  RETURN_NOT_OK(table->GetTabletsInRange(req, &tablets_in_range));

  // Check for items in the cache.
  if (table_locations_cache_) {
    auto handle = table_locations_cache_->Get(
        table->id(),
        tablets_in_range.size(),
        tablets_in_range.empty() ? "" : tablets_in_range.front()->id(),
        *req);
    if (handle) {
      *resp = handle.value();
      return Status::OK();
    }
  }

  TSInfosDict infos_dict(resp->GetArena());
  bool consistent_locations = true;
  for (const auto& tablet : tablets_in_range) {
    const auto s = BuildLocationsForTablet(
        tablet,
        req->replica_type_filter(),
        use_external_addr,
        resp->add_tablet_locations(),
        req->intern_ts_infos_in_response() ? &infos_dict : nullptr);
    if (PREDICT_TRUE(s.ok())) {
      continue;
    }

    // All the rest are various error cases.
    consistent_locations = false;
    resp->Clear();
    resp->mutable_error()->set_code(
        MasterErrorPB_Code::MasterErrorPB_Code_TABLET_NOT_RUNNING);
    if (s.IsNotFound()) {
      // The tablet has been deleted; force the client to retry. This is a
      // transient state that only happens with a concurrent drop range
      // partition alter table operation.
      StatusToPB(Status::ServiceUnavailable("Tablet not running"),
                 resp->mutable_error()->mutable_status());
    } else if (s.IsServiceUnavailable()) {
      // The tablet is not yet running; fail the request.
      StatusToPB(s, resp->mutable_error()->mutable_status());
      break;
    } else {
      LOG_WITH_PREFIX(FATAL)
          << "Unexpected error while building tablet locations: "
          << s.ToString();
    }
  }
  resp->mutable_ts_infos()->Reserve(infos_dict.ts_info_pbs().size());
  for (auto* pb : infos_dict.ts_info_pbs()) {
    DCHECK_EQ(pb->GetArena(), resp->GetArena());
    resp->mutable_ts_infos()->AddAllocated(pb);
  }
  resp->set_ttl_millis(FLAGS_table_locations_ttl_ms);

  // Items with consistent tablet location information are added into the cache.
  if (table_locations_cache_ && consistent_locations) {
    unique_ptr<GetTableLocationsResponsePB> entry_ptr(
        new GetTableLocationsResponsePB(*resp));
    table_locations_cache_->Put(
        table->id(),
        tablets_in_range.size(),
        tablets_in_range.empty() ? "" : tablets_in_range.front()->id(),
        *req,
        std::move(entry_ptr));
  }

  return Status::OK();
}

void CatalogManager::DumpState(std::ostream* out) const {
  TableInfoMap ids_copy, names_copy;
  TabletInfoMap tablets_copy;

  // Copy the internal state so that, if the output stream blocks,
  // we don't end up holding the lock for a long time.
  {
    shared_lock l(lock_);
    ids_copy = table_ids_map_;
    names_copy = normalized_table_names_map_;
    tablets_copy = tablet_map_;
    // TODO(aserbin): add information about root CA certs, if any
  }

  *out << "Tables:\n";
  for (const TableInfoMap::value_type& e : ids_copy) {
    const scoped_refptr<TableInfo>& table = e.second;
    TableMetadataLock l(table.get(), LockMode::READ);
    const string& name = l.data().name();

    *out << table->id() << ":\n";
    *out << "  name: \"" << strings::CHexEscape(name) << "\"\n";
    // Erase from the map, so later we can check that we don't have
    // any orphaned tables in the by-name map that aren't in the
    // by-id map.
    if (names_copy.erase(name) != 1) {
      *out << "  [not present in by-name map]\n";
    }
    *out << "  metadata: " << SecureShortDebugString(l.data().pb) << "\n";

    *out << "  tablets:\n";

    vector<scoped_refptr<TabletInfo>> tablets;
    table->GetAllTablets(&tablets);
    for (const auto& tablet : tablets) {
      TabletMetadataLock l_tablet(tablet.get(), LockMode::READ);
      *out << "    " << tablet->id() << ": "
           << SecureShortDebugString(l_tablet.data().pb) << "\n";

      if (tablets_copy.erase(tablet->id()) != 1) {
        *out << "  [ERROR: not present in CM tablet map!]\n";
      }
    }
  }

  if (!tablets_copy.empty()) {
    *out << "Orphaned tablets (not referenced by any table):\n";
    for (const auto& entry : tablets_copy) {
      const scoped_refptr<TabletInfo>& tablet = entry.second;
      TabletMetadataLock l_tablet(tablet.get(), LockMode::READ);
      *out << "    " << tablet->id() << ": "
           << SecureShortDebugString(l_tablet.data().pb) << "\n";
    }
  }

  if (!names_copy.empty()) {
    *out << "Orphaned tables (in by-name map, but not id map):\n";
    for (const TableInfoMap::value_type& e : names_copy) {
      *out << e.second->id() << ":\n";
      *out << "  name: \"" << strings::CHexEscape(e.first) << "\"\n";
    }
  }
}

string CatalogManager::LogPrefix() const {
  return Substitute("T $0 P $1: ",
                    sys_catalog_->tablet_replica()->tablet_id(),
                    sys_catalog_->tablet_replica()->permanent_uuid());
}

void CatalogManager::AbortAndWaitForAllTasks(
    const vector<scoped_refptr<TableInfo>>& tables) {
  for (const auto& t : tables) {
    t->AbortTasks();
  }
  for (const auto& t : tables) {
    t->WaitTasksCompletion();
  }
}

template<typename RespClass>
Status CatalogManager::WaitForNotificationLogListenerCatchUp(RespClass* resp,
                                                             rpc::RpcContext* rpc) {
  if (hms_catalog_) {
    MonoTime deadline =
        rpc ? rpc->GetClientDeadline()
            : MonoTime::Now() +
                  MonoDelta::FromMilliseconds(
                      FLAGS_hive_metastore_notification_log_listener_catch_up_deadline_ms);
    Status s = hms_notification_log_listener_->WaitForCatchUp(deadline);
    // ServiceUnavailable indicates the master has lost leadership.
    MasterErrorPB::Code code = s.IsServiceUnavailable() ? MasterErrorPB::NOT_THE_LEADER
                                                        : MasterErrorPB::HIVE_METASTORE_ERROR;
    return SetupError(s, resp, code);
  }
  return Status::OK();
}

template<typename RespClass>
Status CatalogManager::ValidateNumberReplicas(const string& normalized_table_name,
                                              RespClass* resp,
                                              ValidateType type,
                                              const optional<int>& partitions_count,
                                              int num_replicas) {
  if (num_replicas > FLAGS_max_num_replicas) {
    return SetupError(Status::InvalidArgument(
        Substitute("illegal replication factor $0: maximum allowed replication "
                   "factor is $1 (controlled by --max_num_replicas)",
                   num_replicas, FLAGS_max_num_replicas)),
        resp, MasterErrorPB::REPLICATION_FACTOR_TOO_HIGH);
  }
  if (num_replicas < FLAGS_min_num_replicas) {
    return SetupError(Status::InvalidArgument(
        Substitute("illegal replication factor $0: minimum allowed replication "
                   "factor is $1 (controlled by --min_num_replicas)",
            num_replicas, FLAGS_min_num_replicas)),
        resp, MasterErrorPB::ILLEGAL_REPLICATION_FACTOR);
  }
  // Reject create/alter table with even replication factors, unless master flag
  // allow_unsafe_replication_factor is on.
  if (num_replicas % 2 == 0 && !FLAGS_allow_unsafe_replication_factor) {
    return SetupError(Status::InvalidArgument(
        Substitute("illegal replication factor $0: replication factor must be odd",
                   num_replicas)),
        resp, MasterErrorPB::EVEN_REPLICATION_FACTOR);
  }

  // Verify that the number of replicas isn't larger than the number of live tablet
  // servers.
  TSDescriptorVector ts_descs;
  master_->ts_manager()->GetDescriptorsAvailableForPlacement(&ts_descs);
  const auto num_live_tservers = ts_descs.size();
  if ((type == ValidateType::kCreateTable ? FLAGS_catalog_manager_check_ts_count_for_create_table :
                                            FLAGS_catalog_manager_check_ts_count_for_alter_table) &&
      num_replicas > num_live_tservers) {
    // Note: this error message is matched against in master-stress-test.
    return SetupError(Status::InvalidArgument(Substitute(
        "not enough live tablet servers to $0 a table with the requested replication "
        "factor $1; $2 tablet servers are alive",
        type == ValidateType::kCreateTable ? "create" : "alter",
        num_replicas, num_live_tservers)),
                      resp, MasterErrorPB::REPLICATION_FACTOR_TOO_HIGH);
  }

  if (type == ValidateType::kCreateTable) {
    // Verify that the total number of replicas is reasonable.
    //
    // Table creation can generate a fair amount of load, both in the form of RPC
    // traffic (due to Raft leader elections) and disk I/O (due to durably writing
    // several files during both replica creation and leader elections).
    //
    // Ideally we would have more effective ways of mitigating this load (such
    // as more efficient on-disk metadata management), but in lieu of that, we
    // employ this coarse-grained check that prohibits up-front creation of too
    // many replicas.
    //
    // Note: non-replicated tables are exempt because, by not using replication,
    // they do not generate much of the load described above.
    const auto max_replicas_total = FLAGS_max_create_tablets_per_ts * num_live_tservers;
    if (num_replicas > 1 && max_replicas_total > 0 &&
        *partitions_count * num_replicas > max_replicas_total) {
      return SetupError(Status::InvalidArgument(Substitute(
                            "the requested number of tablet replicas is over the maximum permitted "
                            "at creation time ($0), additional tablets may be added by adding "
                            "range partitions to the table post-creation",
                            max_replicas_total)),
                        resp,
                        MasterErrorPB::TOO_MANY_TABLETS);
    }
  }

  // Warn if the number of live tablet servers is not enough to re-replicate
  // a failed replica of the tablet.
  const auto num_ts_needed_for_rereplication =
      num_replicas + (FLAGS_raft_prepare_replacement_before_eviction ? 1 : 0);
  if (num_replicas > 1 && num_ts_needed_for_rereplication > num_live_tservers) {
    LOG(WARNING) << Substitute(
        "The number of live tablet servers is not enough to re-replicate a "
        "tablet replica of the $0 table $1 in case of a server "
        "failure: $2 tablet servers would be needed, $3 are available. "
        "Consider bringing up more tablet servers.",
        type == ValidateType::kCreateTable ? "newly created" : "altering", normalized_table_name,
        num_ts_needed_for_rereplication, num_live_tservers);
  }

  // Verify that the number of replicas isn't greater than the number of registered
  // tablet servers in the cluster. This is to make sure the cluster can provide the
  // expected HA guarantees when all tablet servers are online.  Essentially, this
  // allows to be sure no tablet stays under-replicated for indefinite time when all
  // the nodes of the cluster are online.
  TSDescriptorVector registered_ts_descs;
  master_->ts_manager()->GetAllDescriptors(&registered_ts_descs);
  if (FLAGS_allow_creating_under_replicated_tables) {
    if (num_replicas > registered_ts_descs.size()) {
      return SetupError(Status::InvalidArgument(Substitute(
          "not enough registered tablet servers to $0 a table with the requested replication "
          "factor $1; $2 tablet servers are registered",
          type == ValidateType::kCreateTable ? "create" : "alter",
          num_replicas, registered_ts_descs.size())),
                        resp, MasterErrorPB::REPLICATION_FACTOR_TOO_HIGH);
    }
    if (num_live_tservers < consensus::MajoritySize(num_replicas)) {
      return SetupError(Status::InvalidArgument(Substitute(
          "not enough live tablet servers to $0 a table with the requested replication "
          "factor $1; $2/$3 tablet servers are alive",
          type == ValidateType::kCreateTable ? "create" : "alter",
          num_replicas, num_live_tservers, registered_ts_descs.size())),
                        resp, MasterErrorPB::REPLICATION_FACTOR_TOO_HIGH);
    }
  }
  return Status::OK();
}

string CatalogManager::NormalizeTableName(const string& table_name) {
  // Force a deep copy on platforms with reference counted strings.
  string normalized_table_name(table_name.data(), table_name.size());
  if (hms::HmsCatalog::IsEnabled()) {
    // If HmsCatalog::NormalizeTableName returns an error, the table name is not
    // modified. In this case the table is guaranteed to be a legacy table which
    // has survived since before the cluster was configured to integrate with
    // the HMS. It's safe to use the unmodified table name as the normalized
    // name in this case, since there cannot be a name conflict with a table in
    // the HMS. When the table gets 'upgraded' to be included in the HMS it will
    // need to be renamed with a Hive compatible name.
    //
    // Note: not all legacy tables will fail normalization; if a table happens
    // to be named with a Hive compatible name ("Legacy.Table"), it will be
    // normalized according to the Hive rules ("legacy.table"). We check in
    // TableLoader::VisitTables that such legacy tables do not have conflicting
    // names when normalized.
    ignore_result(hms::HmsCatalog::NormalizeTableName(&normalized_table_name));
  }
  return normalized_table_name;
}

const char* CatalogManager::StateToString(State state) {
  switch (state) {
    case CatalogManager::kConstructed: return "Constructed";
    case CatalogManager::kStarting: return "Starting";
    case CatalogManager::kRunning: return "Running";
    case CatalogManager::kClosing: return "Closing";
  }
  __builtin_unreachable();
}

const char* CatalogManager::ChangeConfigOpToString(ChangeConfigOp type) {
  switch (type) {
    case CatalogManager::kAddMaster: return "add";
    case CatalogManager::kRemoveMaster: return "remove";
  }
  __builtin_unreachable();
}

void CatalogManager::ResetTableLocationsCache() {
  const auto cache_capacity_bytes =
      FLAGS_table_locations_cache_capacity_mb * 1024 * 1024;
  if (cache_capacity_bytes == 0) {
    table_locations_cache_.reset();
  } else {
    unique_ptr<TableLocationsCache> new_cache(
        new TableLocationsCache(cache_capacity_bytes));
    unique_ptr<TableLocationsCacheMetrics> metrics(
        new TableLocationsCacheMetrics(master_->metric_entity()));
    new_cache->SetMetrics(std::move(metrics));
    table_locations_cache_ = std::move(new_cache);
  }
  VLOG(1) << "table locations cache has been reset";
}

Status CatalogManager::InitiateMasterChangeConfig(ChangeConfigOp op, const HostPort& hp,
                                                  const string& uuid, rpc::RpcContext* rpc) {
  auto consensus = master_consensus();
  if (!consensus) {
    return Status::IllegalState("Consensus not running");
  }

  consensus::ChangeConfigRequestPB req;
  // Request is targeted to itself, the leader master.
  req.set_dest_uuid(master_->fs_manager()->uuid());
  req.set_tablet_id(sys_catalog()->tablet_id());
  req.set_cas_config_opid_index(consensus->CommittedConfig().opid_index());
  RaftPeerPB* peer = req.mutable_server();
  peer->set_permanent_uuid(uuid);

  switch (op) {
    case CatalogManager::kAddMaster:
      req.set_type(consensus::ADD_PEER);
      *peer->mutable_last_known_addr() = HostPortToPB(hp);
      // Adding the new master as a NON_VOTER that'll be promoted to VOTER once the tablet
      // copy is complete and is sufficiently caught up.
      peer->set_member_type(RaftPeerPB::NON_VOTER);
      peer->mutable_attrs()->set_promote(true);
      break;
    case CatalogManager::kRemoveMaster:
      req.set_type(consensus::REMOVE_PEER);
      break;
    default:
      LOG(FATAL) << "Unsupported ChangeConfig operation: " << op;
  }

  const string op_str = ChangeConfigOpToString(op);
  LOG(INFO) << Substitute("Initiating ChangeConfig request to $0 master $1: $2",
                          op_str, hp.ToString(), SecureDebugString(req));
  auto completion_cb = [op_str, hp, rpc] (const Status& completion_status) {
    if (completion_status.ok()) {
      LOG(INFO) << Substitute("Successfully completed master ChangeConfig request to $0 master $1",
                              op_str, hp.ToString());
      rpc->RespondSuccess();
    } else {
      LOG(WARNING) << Substitute("ChangeConfig request failed to $0 master $1: $2 ",
                                 op_str, hp.ToString(), completion_status.ToString());
      rpc->RespondFailure(completion_status);
    }
  };
  optional<TabletServerErrorPB::Code> err_code;
  RETURN_NOT_OK_PREPEND(
      consensus->ChangeConfig(req, completion_cb, &err_code),
      Substitute("Failed initiating master Raft ChangeConfig request, error: $0",
                 err_code ? TabletServerErrorPB::Code_Name(*err_code) : "unknown"));
  return Status::OK();
}

////////////////////////////////////////////////////////////
// CatalogManager::TSInfosDict
////////////////////////////////////////////////////////////
CatalogManager::TSInfosDict::~TSInfosDict() {
  if (!arena_) {
    STLDeleteElements(&ts_info_pbs_);
  }
}

int CatalogManager::TSInfosDict::LookupOrAdd(const string& uuid,
                                             const std::function<bool(TSInfoPB*)>& creator) {
  return *ComputePairIfAbsent(&uuid_to_idx_, uuid, [&]() -> pair<StringPiece, int> {
    auto* pb = google::protobuf::Arena::CreateMessage<TSInfoPB>(arena_);
    if (creator(pb)) {
      DCHECK_EQ(pb->permanent_uuid(), uuid);
      auto idx = ts_info_pbs_.size();
      ts_info_pbs_.push_back(pb);
      return {pb->permanent_uuid(), idx};
    }
    if (!arena_) {
      delete pb;
    }
    return {"", -1};
  });
}

Status CatalogManager::MoveToSoftDeletedContainer(const DeleteTableRequestPB& req) {
  TRACE("Moving table from normalized table map to soft_deleted table map.");

  const string table_name = req.table().table_name();;
  std::lock_guard l_map(lock_);
  auto table = FindPtrOrNull(normalized_table_names_map_,
                             NormalizeTableName(table_name));
  if (!table) {
      return Status::Corruption(Substitute("Table $0 is not exist in normal table map.",
                                table_name));
  }

  if (normalized_table_names_map_.erase(NormalizeTableName(table_name)) != 1) {
    return Status::Corruption(Substitute("Could not move normal table $0 to soft_deleted map",
                              table_name));
  }

  DCHECK(!soft_deleted_table_names_map_[table_name]);
  soft_deleted_table_names_map_[table_name] = table;
  return Status::OK();
}

Status CatalogManager::MoveToNormalContainer(const RecallDeletedTableRequestPB& req) {
  TRACE("Moving table from soft_deleted table map to normalized table map.");

  std::lock_guard l_map(lock_);
  auto table = FindPtrOrNull(table_ids_map_, req.table().table_id());
  if (!table) {
      return Status::Corruption(Substitute("Table id $0 is not exist in soft_deleted table map.",
                                req.table().table_id()));
  }

  const string table_name = table->table_name();
  if (soft_deleted_table_names_map_.erase(NormalizeTableName(table_name)) != 1) {
    return Status::Corruption(Substitute("Could not move soft_deleted table $0 to normal map",
                              table_name));
  }
  DCHECK(!normalized_table_names_map_[table_name]);
  normalized_table_names_map_[table_name] = table;

  return Status::OK();
}

Status CatalogManager::GetTableStates(const TableIdentifierPB& table_identifier,
                                      TableInfoMapType map_type,
                                      bool* is_soft_deleted_table,
                                      bool* is_expired_table) {
  scoped_refptr<TableInfo> table_info;
  *is_soft_deleted_table = false;
  // Confirm the table really exists in the system catalog.
  shared_lock l(lock_);
  scoped_refptr<TableInfo> table_by_name;
  scoped_refptr<TableInfo> table_by_id;
  if (table_identifier.has_table_name()) {
    table_by_name = FindTableWithNameUnlocked(table_identifier.table_name(), map_type);
  }
  if (table_identifier.has_table_id()) {
    table_by_id = FindPtrOrNull(table_ids_map_, table_identifier.table_id());
  }

  bool found = table_by_name || table_by_id;
  bool table_unique = (table_identifier.has_table_name() && table_identifier.has_table_id())
                    ? (table_by_name == table_by_id) : true;
  if (!table_unique || !found) {
    // This function can only verify non HMS managed tables.
    // If the table are not found by this, may exist in HMS, so we return directly.
    // And subsequent functions will go to HMS for confirmation.
    return Status::NotFound("table not found");
  }
  table_info = table_by_name ? table_by_name : table_by_id;

  {
    TableMetadataLock table_l(table_info.get(), LockMode::READ);
    *is_soft_deleted_table = table_info->metadata().state().is_soft_deleted();
    *is_expired_table = table_info->metadata().state().is_expired();
  }

  return Status::OK();
}
////////////////////////////////////////////////////////////
// CatalogManager::ScopedLeaderSharedLock
////////////////////////////////////////////////////////////

CatalogManager::ScopedLeaderSharedLock::ScopedLeaderSharedLock(
    CatalogManager* catalog)
    : catalog_(DCHECK_NOTNULL(catalog)),
      leader_shared_lock_(catalog->leader_lock_, std::try_to_lock),
      catalog_status_(Status::Uninitialized("")),
      leader_status_(Status::Uninitialized("")),
      initial_term_(-1) {

  // Check if the catalog manager is running.
  int64_t leader_ready_term;
  {
    std::lock_guard l(catalog_->state_lock_);
    if (PREDICT_FALSE(catalog_->state_ != kRunning)) {
      catalog_status_ = Status::ServiceUnavailable(
          Substitute("Catalog manager is not initialized. State: $0",
                     StateToString(catalog_->state_)));
      return;
    }
    leader_ready_term = catalog_->leader_ready_term_;
  }

  ConsensusStatePB cstate;
  Status s = catalog_->sys_catalog_->tablet_replica()->consensus()->ConsensusState(&cstate);
  if (PREDICT_FALSE(!s.ok())) {
    DCHECK(s.IsIllegalState()) << s.ToString();
    catalog_status_ = s.CloneAndPrepend("ConsensusState is not available");
    return;
  }

  catalog_status_ = Status::OK();

  // Check if the catalog manager is the leader.
  initial_term_ = cstate.current_term();
  const string& uuid = catalog_->master_->fs_manager()->uuid();
  if (PREDICT_FALSE(cstate.leader_uuid() != uuid)) {
    leader_status_ = Status::IllegalState(
        Substitute("Not the leader. Local UUID: $0, Raft Consensus state: $1",
                   uuid, SecureShortDebugString(cstate)));
    return;
  }
  if (PREDICT_FALSE(leader_ready_term != initial_term_ ||
                    !leader_shared_lock_.owns_lock())) {
    leader_status_ = Status::ServiceUnavailable(
        "Leader not yet ready to serve requests");
    return;
  }
  leader_status_ = Status::OK();
}

bool CatalogManager::ScopedLeaderSharedLock::has_term_changed() const {
  DCHECK(leader_status().ok());
  const auto current_term = catalog_->sys_catalog_->tablet_replica()->consensus()->CurrentTerm();
  return current_term != initial_term_;
}

template<typename RespClass>
bool CatalogManager::ScopedLeaderSharedLock::CheckIsInitializedOrRespond(
    RespClass* resp, RpcContext* rpc) {
  if (PREDICT_FALSE(!catalog_status_.ok())) {
    StatusToPB(catalog_status_, resp->mutable_error()->mutable_status());
    resp->mutable_error()->set_code(
        MasterErrorPB::CATALOG_MANAGER_NOT_INITIALIZED);
    rpc->RespondSuccess();
    return false;
  }
  return true;
}

template<typename RespClass>
bool CatalogManager::ScopedLeaderSharedLock::CheckIsInitializedAndIsLeaderOrRespond(
    RespClass* resp, RpcContext* rpc) {
  const Status& s = first_failed_status();
  if (PREDICT_TRUE(s.ok())) {
    return true;
  }

  StatusToPB(s, resp->mutable_error()->mutable_status());
  resp->mutable_error()->set_code(MasterErrorPB::NOT_THE_LEADER);
  rpc->RespondSuccess();
  return false;
}

// Explicit specialization for callers outside this compilation unit.
#define INITTED_OR_RESPOND(RespClass) \
  template bool \
  CatalogManager::ScopedLeaderSharedLock::CheckIsInitializedOrRespond( \
      RespClass* resp, RpcContext* rpc) /* NOLINT */
#define INITTED_AND_LEADER_OR_RESPOND(RespClass) \
  template bool \
  CatalogManager::ScopedLeaderSharedLock::CheckIsInitializedAndIsLeaderOrRespond( \
      RespClass* resp, RpcContext* rpc) /* NOLINT */

INITTED_OR_RESPOND(ConnectToMasterResponsePB);
INITTED_OR_RESPOND(GetMasterRegistrationResponsePB);
INITTED_OR_RESPOND(UnregisterTServerResponsePB);
INITTED_OR_RESPOND(TSHeartbeatResponsePB);
INITTED_AND_LEADER_OR_RESPOND(AddMasterResponsePB);
INITTED_AND_LEADER_OR_RESPOND(AlterTableResponsePB);
INITTED_AND_LEADER_OR_RESPOND(ChangeTServerStateResponsePB);
INITTED_AND_LEADER_OR_RESPOND(CreateTableResponsePB);
INITTED_AND_LEADER_OR_RESPOND(DeleteTableResponsePB);
INITTED_AND_LEADER_OR_RESPOND(IsAlterTableDoneResponsePB);
INITTED_AND_LEADER_OR_RESPOND(IsCreateTableDoneResponsePB);
INITTED_AND_LEADER_OR_RESPOND(ListInFlightTablesResponsePB);
INITTED_AND_LEADER_OR_RESPOND(ListTablesResponsePB);
INITTED_AND_LEADER_OR_RESPOND(GetTableLocationsResponsePB);
INITTED_AND_LEADER_OR_RESPOND(GetTableSchemaResponsePB);
INITTED_AND_LEADER_OR_RESPOND(GetTableStatisticsResponsePB);
INITTED_AND_LEADER_OR_RESPOND(GetTabletLocationsResponsePB);
INITTED_AND_LEADER_OR_RESPOND(RecallDeletedTableResponsePB);
INITTED_AND_LEADER_OR_RESPOND(RemoveMasterResponsePB);
INITTED_AND_LEADER_OR_RESPOND(ReplaceTabletResponsePB);
INITTED_AND_LEADER_OR_RESPOND(CreateCDCStreamResponsePB);
INITTED_AND_LEADER_OR_RESPOND(DeleteCDCStreamResponsePB);
INITTED_AND_LEADER_OR_RESPOND(ListCDCStreamsResponsePB);
INITTED_AND_LEADER_OR_RESPOND(GetCDCStreamInfoResponsePB);
INITTED_AND_LEADER_OR_RESPOND(AcknowledgeCDCTailLostResponsePB);
INITTED_AND_LEADER_OR_RESPOND(UpdateCDCCheckpointResponsePB);
INITTED_AND_LEADER_OR_RESPOND(UpdateCDCCheckpointsResponsePB);

#undef INITTED_OR_RESPOND
#undef INITTED_AND_LEADER_OR_RESPOND

////////////////////////////////////////////////////////////
// TabletInfo
////////////////////////////////////////////////////////////

TabletInfo::TabletInfo(scoped_refptr<TableInfo> table, string tablet_id)
    : tablet_id_(std::move(tablet_id)),
      table_(std::move(table)),
      last_create_tablet_time_(MonoTime::Now()),
      reported_schema_version_(NOT_YET_REPORTED) {}

TabletInfo::~TabletInfo() {
}

void TabletInfo::set_last_create_tablet_time(const MonoTime& ts) {
  std::lock_guard l(lock_);
  last_create_tablet_time_ = ts;
}

MonoTime TabletInfo::last_create_tablet_time() const {
  std::lock_guard l(lock_);
  return last_create_tablet_time_;
}

void TabletInfo::set_reported_schema_version(int64_t version) {
  {
    std::lock_guard l(lock_);

    // Fast path: there's no schema version change.
    if (version <= reported_schema_version_) {
      return;
    }
  }

  // Slow path: we have a schema version change.
  //
  // We need to hold both the table and tablet spinlocks to make the change. By
  // convention, table locks are always acquired first.
  //
  // We also need to hold the tablet metadata lock in order to read the partition
  // key, but it's OK to make a local copy of it (and release the lock) because
  // the key is immutable.
  PartitionKey key_start;
  {
    TabletMetadataLock l(this, LockMode::READ);
    const auto& p = l.data().pb.partition();
    key_start = Partition::StringToPartitionKey(
        p.partition_key_start(), p.hash_buckets_size());
  }
  std::lock_guard table_l(table_->lock_);
  std::lock_guard tablet_l(lock_);

  // Check again in case the schema version changed underneath us.
  int64_t old_version = reported_schema_version_;
  if (version <= old_version) {
    return;
  }

  // Check that we weren't dropped from the table before acquiring the table lock.
  //
  // We also have to compare the returned object to 'this' in case our entry in
  // the map was replaced with a new tablet (i.e. DROP RANGE PARTITION followed
  // by ADD RANGE PARTITION).
  auto* t = FindPtrOrNull(table_->tablet_map_, key_start);
  if (!t || t != this) {
    return;
  }

  // Perform the changes.
  VLOG(3) << Substitute("$0: schema version changed from $1 to $2",
                        ToString(), old_version, version);
  reported_schema_version_ = version;
  table_->DecrementSchemaVersionCountUnlocked(old_version);
  table_->IncrementSchemaVersionCountUnlocked(version);
}

int64_t TabletInfo::reported_schema_version() const {
  std::lock_guard l(lock_);
  return reported_schema_version_;
}

string TabletInfo::ToString() const {
  return Substitute("$0 (table $1)", tablet_id_,
                    (table_ != nullptr ? table_->ToString() : "MISSING"));
}

void TabletInfo::UpdateStats(ReportedTabletStatsPB stats) {
  std::lock_guard l(lock_);
  stats_ = std::move(stats);
}

ReportedTabletStatsPB TabletInfo::GetStats() const {
  std::lock_guard l(lock_);
  return stats_;
}

void PersistentTabletInfo::set_state(SysTabletsEntryPB::State state, const string& msg) {
  pb.set_state(state);
  pb.set_state_msg(msg);
}

////////////////////////////////////////////////////////////
// TableInfo
////////////////////////////////////////////////////////////

TableInfo::TableInfo(string table_id) : table_id_(std::move(table_id)) {}

TableInfo::~TableInfo() {
  // Abort and wait for all pending tasks completed.
  AbortTasks();
  WaitTasksCompletion();
}

string TableInfo::ToString() const {
  TableMetadataLock l(this, LockMode::READ);
  return Substitute("$0 [id=$1]", l.data().pb.name(), table_id_);
}

string TableInfo::table_name() const {
  TableMetadataLock l(this, LockMode::READ);
  return l.data().pb.name();
}

uint32_t TableInfo::schema_version() const {
  TableMetadataLock l(this, LockMode::READ);
  return l.data().pb.version();
}

void TableInfo::AddRemoveTablets(const vector<scoped_refptr<TabletInfo>>& tablets_to_add,
                                 const vector<scoped_refptr<TabletInfo>>& tablets_to_drop) {
  std::lock_guard l(lock_);
  for (const auto& tablet : tablets_to_drop) {
    const auto& p = tablet->metadata().state().pb.partition();
    const auto& lower_bound = Partition::StringToPartitionKey(
        p.partition_key_start(), p.hash_buckets_size());
    CHECK(EraseKeyReturnValuePtr(&tablet_map_, lower_bound) != nullptr);
    DecrementSchemaVersionCountUnlocked(tablet->reported_schema_version());
    // Remove the table metrics for the deleted tablets.
    RemoveMetrics(tablet->id(), tablet->GetStats());
  }
  for (const auto& tablet : tablets_to_add) {
    const auto& p = tablet->metadata().state().pb.partition();
    const auto& key_start = Partition::StringToPartitionKey(
        p.partition_key_start(), p.hash_buckets_size());
    TabletInfo* old = nullptr;
    if (UpdateReturnCopy(&tablet_map_, key_start, tablet.get(), &old)) {
      VLOG(1) << Substitute("Replaced tablet $0 with $1",
                            old->id(), tablet->id());
      DecrementSchemaVersionCountUnlocked(old->reported_schema_version());

      // TODO(unknown): can we assert that the replaced tablet is not in Running state?
      // May be a little tricky since we don't know whether to look at its committed or
      // uncommitted state.
    }
    IncrementSchemaVersionCountUnlocked(tablet->reported_schema_version());
  }

#ifndef NDEBUG
  if (tablet_map_.empty()) {
    DCHECK(schema_version_counts_.empty());
  }
#endif
}

Status TableInfo::GetTabletsInRange(
    const GetTableLocationsRequestPB* req,
    vector<scoped_refptr<TabletInfo>>* ret) const {

  static constexpr const char* const kErrRangeNewSpec =
      "$0: for a table with custom per-range hash schemas the range must "
      "be specified using partition_key_range field, not "
      "partition_key_{start,end} fields";

  size_t hash_dimensions_num = 0;
  bool has_custom_hash_schemas = false;
  {
    TableMetadataLock l(this, LockMode::READ);
    const auto& ps = l.data().pb.partition_schema();
    hash_dimensions_num = ps.hash_schema_size();
    has_custom_hash_schemas = ps.custom_hash_schema_ranges_size() > 0;
  }

  // Find partition keys for the start and the end of the range in question.
  // That's done with extra guardrails to ensure the table doesn't have custom
  // hash schemas per range when using legacy fields
  // GetTableLocationsRequestPB::{partition_key_start,partition_key_end}.
  PartitionKey partition_key_start;
  bool has_key_start = false;
  if (req->has_key_start()) {
    const auto& start = req->key_start();
    if (start.has_hash_key() || start.has_range_key()) {
      partition_key_start = PartitionKey(start.hash_key(), start.range_key());
      has_key_start = true;
    }
  } else if (req->has_partition_key_start()) {
    if (has_custom_hash_schemas &&
        FLAGS_require_new_spec_for_custom_hash_schema_range_bound) {
      return Status::InvalidArgument(Substitute(kErrRangeNewSpec, ToString()));
    }
    partition_key_start = Partition::StringToPartitionKey(
        req->partition_key_start(), hash_dimensions_num);
    has_key_start = true;
  }

  PartitionKey partition_key_end;
  bool has_key_end = false;
  if (req->has_key_end()) {
    const auto& end = req->key_end();
    if (end.has_hash_key() || end.has_range_key()) {
      partition_key_end = PartitionKey(end.hash_key(), end.range_key());
      has_key_end = true;
    }
  } else if (req->has_partition_key_end()) {
    if (has_custom_hash_schemas &&
        FLAGS_require_new_spec_for_custom_hash_schema_range_bound) {
      return Status::InvalidArgument(Substitute(kErrRangeNewSpec, ToString()));
    }
    partition_key_end = Partition::StringToPartitionKey(
        req->partition_key_end(), hash_dimensions_num);
    has_key_end = true;
  }

  shared_lock l(lock_);
  RawTabletInfoMap::const_iterator it;
  if (has_key_start) {
    it = tablet_map_.upper_bound(partition_key_start);
    if (it != tablet_map_.begin()) {
      --it;
    }
  } else {
    it = tablet_map_.begin();
  }

  const RawTabletInfoMap::const_iterator it_end = has_key_end
      ? tablet_map_.upper_bound(partition_key_end)
      : tablet_map_.end();

  const size_t max_returned_locations =
      req->has_max_returned_locations() ? req->max_returned_locations()
                                        : std::numeric_limits<size_t>::max();
  size_t count = 0;
  for (; it != it_end && count < max_returned_locations; ++it) {
    ret->emplace_back(make_scoped_refptr(it->second));
    ++count;
  }

  return Status::OK();
}

bool TableInfo::IsAlterInProgress(uint32_t version) const {
  shared_lock l(lock_);
  auto it = schema_version_counts_.begin();
  if (it == schema_version_counts_.end()) {
    // The table has no tablets.
    return false;
  }
  DCHECK_GT(it->second, 0);

  // 'it->first' is either NOT_YET_REPORTED (if at least one tablet has yet to
  // report), or it's the lowest schema version belonging to at least one
  // tablet. The numeric value of NOT_YET_REPORTED is -1 so we can compare it
  // to 'version' either way.
  return it->first < static_cast<int64_t>(version);
}

bool TableInfo::IsCreateInProgress() const {
  shared_lock l(lock_);
  for (const auto& e : tablet_map_) {
    TabletMetadataLock tablet_lock(e.second, LockMode::READ);
    if (!tablet_lock.data().is_running()) {
      return true;
    }
  }
  return false;
}

void TableInfo::AddTask(const string& tablet_id, const scoped_refptr<MonitoredTask>& task) {
  std::lock_guard l(lock_);
  pending_tasks_.emplace(tablet_id, task);
}

void TableInfo::RemoveTask(const string& tablet_id, MonitoredTask* task) {
  std::lock_guard l(lock_);
  auto range = pending_tasks_.equal_range(tablet_id);
  for (auto it = range.first; it != range.second; ++it) {
    if (it->second.get() == task) {
      pending_tasks_.erase(it);
      break;
    }
  }
}

void TableInfo::AbortTasks() {
  shared_lock l(lock_);
  for (auto& task : pending_tasks_) {
    task.second->Abort();
  }
}

void TableInfo::WaitTasksCompletion() {
  int wait_time = 5;
  while (1) {
    {
      shared_lock l(lock_);
      if (pending_tasks_.empty()) {
        break;
      }
    }
    base::SleepForMilliseconds(wait_time);
    wait_time = std::min(wait_time * 5 / 4, 10000);
  }
}

bool TableInfo::ContainsTask(const string& tablet_id, const string& task_description) {
  shared_lock l(lock_);
  auto range = pending_tasks_.equal_range(tablet_id);
  for (auto it = range.first; it != range.second; ++it) {
    if (it->second->description() == task_description) {
      return true;
    }
  }
  return false;
}

void TableInfo::GetTaskList(vector<scoped_refptr<MonitoredTask>>* tasks) {
  tasks->clear();
  {
    shared_lock l(lock_);
    for (const auto& task : pending_tasks_) {
      tasks->push_back(task.second);
    }
  }
}

void TableInfo::GetAllTablets(vector<scoped_refptr<TabletInfo>>* ret) const {
  ret->clear();
  shared_lock l(lock_);
  for (const auto& e : tablet_map_) {
    ret->emplace_back(make_scoped_refptr(e.second));
  }
}

void TableInfo::RegisterMetrics(MetricRegistry* metric_registry, const string& table_name) {
  if (metric_registry) {
    MetricEntity::AttributeMap attrs;
    attrs["table_name"] = table_name;
    metric_entity_ = METRIC_ENTITY_table.Instantiate(metric_registry, table_id_, attrs);
    metrics_.reset(new TableMetrics(metric_entity_));
  }
}

void TableInfo::UnregisterMetrics() {
  if (metric_entity_) {
    metric_entity_->Unpublish();
  }
}

void TableInfo::UpdateStatsMetrics(const string& tablet_id,
                                   const tablet::ReportedTabletStatsPB& old_stats,
                                   const tablet::ReportedTabletStatsPB& new_stats) {
  if (!metrics_) {
    return;
  }
  if (PREDICT_TRUE(!metrics_->on_disk_size->IsInvisible())) {
    metrics_->on_disk_size->IncrementBy(
        static_cast<int64_t>(new_stats.on_disk_size()) -
        static_cast<int64_t>(old_stats.on_disk_size()));
  } else {
    // When is the 'on disk size' invisible?
    // 1. there is a tablet(legacy or not) under the old tserver version;
    if (metrics_->ContainsTabletNoOnDiskSize(tablet_id)) {
      metrics_->DeleteTabletNoOnDiskSize(tablet_id);
      // The tserver version has been updated since the 'on_disk_size' of the
      // tablet was not supported before but now it is supported, so we need
      // to check that the metric could be visible.
      if (metrics_->TableSupportsOnDiskSize()) {
        DCHECK(new_stats.has_on_disk_size());
        uint64_t on_disk_size = new_stats.on_disk_size();
        {
          std::lock_guard l(lock_);
          for (const auto& e : tablet_map_) {
            if (e.second->id() != tablet_id) {
              on_disk_size += e.second->GetStats().on_disk_size();
            }
          }
        }
        // Set the metric value and it will be visible again.
        metrics_->on_disk_size->set_value(static_cast<int64_t>(on_disk_size));
      }
    }
  }

  if (PREDICT_TRUE(!metrics_->live_row_count->IsInvisible())) {
    if (new_stats.has_live_row_count()) {
      metrics_->live_row_count->IncrementBy(
          static_cast<int64_t>(new_stats.live_row_count()) -
          static_cast<int64_t>(old_stats.live_row_count()));
    } else {
      // The legacy tablet makes the metric invisible by invalidating the epoch.
      metrics_->AddTabletNoLiveRowCount(tablet_id);
      metrics_->live_row_count->InvalidateEpoch();
    }
  } else {
    // When is the 'live row count' invisible?
    // 1. there is a legacy tablet under the new tserver version;
    // 2. there is a newly created tablet which has 'live_row_count',
    //    but the tserver rolls back to the old version;
    if (metrics_->ContainsTabletNoLiveRowCount(tablet_id) && new_stats.has_live_row_count()) {
      // It is case 2 and the tserver version has been updated.
      metrics_->DeleteTabletNoLiveRowCount(tablet_id);
      if (metrics_->TableSupportsLiveRowCount()) {
        uint64_t live_row_count = new_stats.live_row_count();
        {
          std::lock_guard l(lock_);
          for (const auto& e : tablet_map_) {
            if (e.second->id() != tablet_id) {
              live_row_count += e.second->GetStats().live_row_count();
            }
          }
        }
        metrics_->live_row_count->set_value(static_cast<int64_t>(live_row_count));
      }
    }
  }
}

void TableInfo::UpdateSchemaMetrics() {
  TableMetadataLock l(this, LockMode::READ);
  const SysTablesEntryPB& pb = metadata().state().pb;
  metrics_->column_count->set_value(pb.schema().columns().size());
  metrics_->schema_version->set_value(pb.version());
}

void TableInfo::InvalidateMetrics(const std::string& tablet_id) {
  if (!metrics_) return;
  if (!metrics_->ContainsTabletNoOnDiskSize(tablet_id)) {
    metrics_->AddTabletNoOnDiskSize(tablet_id);
    metrics_->on_disk_size->InvalidateEpoch();
  }
  if (!metrics_->ContainsTabletNoLiveRowCount(tablet_id)) {
    metrics_->AddTabletNoLiveRowCount(tablet_id);
    metrics_->live_row_count->InvalidateEpoch();
  }
}

void TableInfo::RemoveMetrics(const string& tablet_id,
                              const tablet::ReportedTabletStatsPB& old_stats) {
  DCHECK(lock_.is_locked());
  if (!metrics_) return;

  if (PREDICT_TRUE(!metrics_->on_disk_size->IsInvisible())) {
    metrics_->on_disk_size->IncrementBy(-static_cast<int64_t>(old_stats.on_disk_size()));
  } else {
    if (metrics_->ContainsTabletNoOnDiskSize(tablet_id)) {
      metrics_->DeleteTabletNoOnDiskSize(tablet_id);
      if (metrics_->TableSupportsOnDiskSize()) {
        uint64_t on_disk_size = 0;
        for (const auto& e : tablet_map_) {
          on_disk_size += e.second->GetStats().on_disk_size();
        }
        metrics_->on_disk_size->set_value(static_cast<int64_t>(on_disk_size));
      }
    }
  }

  if (PREDICT_TRUE(!metrics_->live_row_count->IsInvisible())) {
    metrics_->live_row_count->IncrementBy(-static_cast<int64_t>(old_stats.live_row_count()));
  } else {
    if (metrics_->ContainsTabletNoLiveRowCount(tablet_id)) {
      metrics_->DeleteTabletNoLiveRowCount(tablet_id);
      if (metrics_->TableSupportsLiveRowCount()) {
        uint64_t live_row_count = 0;
        for (const auto& e : tablet_map_) {
          live_row_count += e.second->GetStats().live_row_count();
        }
        metrics_->live_row_count->set_value(static_cast<int64_t>(live_row_count));
      }
    }
  }
}

void TableInfo::UpdateMetricsAttrs(const string& new_table_name) {
  if (metric_entity_) {
    metric_entity_->SetAttribute("table_name", new_table_name);
  }
}

const TableMetrics* TableInfo::GetMetrics() const {
  return metrics_.get();
}

void TableInfo::IncrementSchemaVersionCountUnlocked(int64_t version) {
  DCHECK(lock_.is_write_locked());
  schema_version_counts_[version]++;
}

void TableInfo::DecrementSchemaVersionCountUnlocked(int64_t version) {
  DCHECK(lock_.is_write_locked());

  // The schema version map invariant is that every tablet should be
  // represented. To enforce this, if the decrement reduces a particular key's
  // value to 0, we must erase the key too.
  auto it = schema_version_counts_.find(version);
  DCHECK(it != schema_version_counts_.end())
      << Substitute("$0 not in schema version map", version);
  DCHECK_GT(it->second, 0);
  it->second--;
  if (it->second == 0) {
    schema_version_counts_.erase(it);
  }
}

void PersistentTableInfo::set_state(SysTablesEntryPB::State state, const string& msg) {
  pb.set_state(state);
  pb.set_state_msg(msg);
}

// ---------------------------------------------------------------------------
// CDC Stream Management
// ---------------------------------------------------------------------------

namespace {

// Maximum number of CDC checkpoint rows CreateCDCStream and
// UpdateCDCCheckpoints write to the sys catalog in one write request (a row is
// about 150 bytes).
constexpr size_t kCDCCheckpointRowsPerWrite = 1000;

// Outcome of the RELEASE tasks dispatched for a barrier release.
enum class CDCReleaseState {
  // At least one task is still running.
  kInFlight,
  // Every task completed: each replica acknowledged the release (or does not
  // host the tablet).
  kDelivered,
  // No task is running and at least one failed or was aborted, so some
  // replica may still hold the barrier: the release must be sent again.
  kFailed,
};

CDCReleaseState GetCDCReleaseState(const scoped_refptr<MonitoredTask>& task) {
  switch (task->state()) {
    case MonitoredTask::kStateComplete:
      return CDCReleaseState::kDelivered;
    case MonitoredTask::kStateFailed:
    case MonitoredTask::kStateAborted:
      return CDCReleaseState::kFailed;
    default:
      return CDCReleaseState::kInFlight;
  }
}

CDCReleaseState GetCDCReleaseState(
    const vector<scoped_refptr<MonitoredTask>>& tasks) {
  bool failed = false;
  for (const auto& t : tasks) {
    switch (GetCDCReleaseState(t)) {
      case CDCReleaseState::kDelivered:
        break;
      case CDCReleaseState::kFailed:
        failed = true;
        break;
      case CDCReleaseState::kInFlight:
        return CDCReleaseState::kInFlight;
    }
  }
  return failed ? CDCReleaseState::kFailed : CDCReleaseState::kDelivered;
}

// The idle time (microseconds) after which a tablet of a stream expires; 0 if
// expiry is disabled. An ephemeral stream uses the shorter of the two expiries.
int64_t CDCStreamExpiryMicros(bool ephemeral) {
  int64_t expiry_ms = FLAGS_cdc_stream_expiry_ms;
  const int64_t ephemeral_ms = FLAGS_cdc_ephemeral_stream_expiry_ms;
  if (ephemeral && ephemeral_ms > 0 && (expiry_ms <= 0 || ephemeral_ms < expiry_ms)) {
    expiry_ms = ephemeral_ms;
  }
  return expiry_ms > 0 ? expiry_ms * 1000 : 0;
}

// How the leader master classifies one (stream, tablet) checkpoint row.
struct CDCCheckpointHealth {
  // Idle beyond the expiry, but the leader has not been ready for a full
  // expiry window yet (see 'in_expiry_grace' below).
  bool in_expiry_grace = false;
  bool expired = false;
  bool stale = false;
};

// Classifies 'pb', the checkpoint row of 'row', at 'now_micros'.
// 'leader_ready_micros' is when this master became a ready leader;
// 'expiry_micros' and 'staleness_micros' are 0 when disabled.
CDCCheckpointHealth GetCDCCheckpointHealth(const SysCDCTabletCheckpointEntryPB& pb,
                                           const CDCTabletCheckpointInfo& row,
                                           int64_t now_micros,
                                           int64_t leader_ready_micros,
                                           int64_t expiry_micros,
                                           int64_t staleness_micros) {
  CDCCheckpointHealth h;
  // A tablet with a last-active time older than the expiry window stops
  // pinning retention. last_active == 0 (a row that predates the field) is
  // treated as active. A report this leader received but could not persist
  // (last_active_attempt_micros_) counts as activity.
  const int64_t last_active = pb.last_active_time_micros();
  const int64_t active_attempt =
      row.last_active_attempt_micros_.load(std::memory_order_relaxed);
  const bool idle = expiry_micros > 0 && last_active > 0 &&
      (now_micros - std::max(last_active, active_attempt)) > expiry_micros;
  // An idle row is not expired until this leader has been ready for a full
  // expiry window: after a master outage longer than the window, live
  // consumers have not been able to report. During that grace the master
  // neither sets nor releases a barrier that only such rows need: it cannot
  // tell a live consumer whose barrier is still in place from a dead one whose
  // barrier was already released, and re-pinning the latter would retain WAL
  // that is no longer needed.
  h.in_expiry_grace = idle && (now_micros - leader_ready_micros) <= expiry_micros;
  h.expired = idle && !h.in_expiry_grace;

  // Independent of idle-expiry: a tablet whose checkpoint has not advanced for
  // longer than the max-staleness window stops pinning retention, even if the
  // consumer keeps polling (which refreshes last_active but not last_advance).
  // last_advance == 0 is treated as not-yet-stale. This is the upper bound on
  // how long a non-advancing consumer can hold WAL/UNDO.
  //
  // Staleness is measured from the latest of:
  //   (a) the last durable advance (last_checkpoint_advance_time_micros),
  //   (b) this leader's ready time (the outage-recovery grace floor),
  //   (c) the last in-memory advance attempt, which keeps a consumer that is
  //       advancing while the sys-catalog writes fail from being released. A
  //       genuinely stuck consumer stops advancing, so (c) goes stale too.
  const int64_t last_advance = pb.last_checkpoint_advance_time_micros();
  const int64_t advance_attempt =
      row.last_checkpoint_advance_attempt_micros_.load(std::memory_order_relaxed);
  const int64_t effective_advance =
      std::max({last_advance, leader_ready_micros, advance_attempt});
  h.stale = staleness_micros > 0 && last_advance > 0 &&
      (now_micros - effective_advance) > staleness_micros;
  return h;
}

// Fills in the stream-level fields of 'info' from the stream entry 'pb'.
void FillCDCStreamInfo(const string& stream_id,
                       const SysCDCStreamEntryPB& pb,
                       CDCStreamInfoPB* info) {
  info->set_stream_id(stream_id);
  for (const auto& tid : pb.table_ids()) {
    info->add_table_ids(tid);
  }
  if (pb.has_config()) {
    info->mutable_config()->CopyFrom(pb.config());
  }
  info->set_state(pb.state());
  if (pb.has_creation_time_micros()) {
    info->set_creation_time_micros(pb.creation_time_micros());
  }
  info->set_ephemeral(pb.ephemeral());
  if (pb.has_owner()) {
    info->set_owner(pb.owner());
  }
}

} // anonymous namespace

Status CatalogManager::LoadCDCTabletCheckpoints() {
  class CDCTabletCheckpointLoader : public CDCTabletCheckpointVisitor {
   public:
    CDCTabletCheckpointMap checkpoints;

    Status Visit(const string& /*entry_id*/,
                 const SysCDCTabletCheckpointEntryPB& metadata) override {
      const string& stream_id = metadata.stream_id();
      const string& tablet_id = metadata.tablet_id();
      scoped_refptr<CDCTabletCheckpointInfo> info(
          new CDCTabletCheckpointInfo(stream_id, tablet_id));
      CDCTabletCheckpointMetadataLock l(info.get(), LockMode::WRITE);
      l.mutable_data()->pb.CopyFrom(metadata);
      l.Commit();
      checkpoints[stream_id][tablet_id] = std::move(info);
      return Status::OK();
    }
  };

  CDCTabletCheckpointLoader loader;
  RETURN_NOT_OK(sys_catalog_->VisitCDCTabletCheckpoints(&loader));

  size_t rows = 0;
  for (const auto& e : loader.checkpoints) {
    rows += e.second.size();
  }
  std::lock_guard lock(lock_);
  cdc_tablet_checkpoint_map_ = std::move(loader.checkpoints);

  // Reset the per-term barrier bookkeeping. This leader does not know which
  // barriers the previous leader set or still owed a release for, so seed the
  // release diff with every tablet that has a checkpoint row: the first
  // maintenance pass re-pins the ones a live stream still needs and releases
  // the rest (a RELEASE is idempotent). Task handles from an earlier term of
  // this master are dropped: the leadership change aborted those tasks, and
  // the reap must dispatch again rather than read them as delivered. No
  // maintenance pass runs concurrently: the caller holds leader_lock_
  // exclusively.
  cdc_barriered_tablets_.clear();
  for (const auto& e : cdc_tablet_checkpoint_map_) {
    for (const auto& t : e.second) {
      cdc_barriered_tablets_.insert(t.first);
    }
  }
  cdc_barriered_tablet_count_.store(cdc_barriered_tablets_.size());
  cdc_eager_barriered_tablets_.clear();
  cdc_pending_barrier_releases_.clear();
  pending_release_tasks_.clear();
  {
    // Declared before the lock, so the finished tasks the old state holds are
    // freed after the spinlock is released.
    decltype(cdc_barrier_replica_state_) old_state;
    std::lock_guard l(cdc_barrier_replica_state_lock_);
    old_state.swap(cdc_barrier_replica_state_);
  }

  LOG(INFO) << "Loaded " << rows << " CDC per-tablet checkpoint(s) from sys catalog";
  return Status::OK();
}

Status CatalogManager::LoadCDCStreams() {
  class CDCStreamLoader : public CDCStreamVisitor {
   public:
    CDCStreamInfoMap streams;

    Status Visit(const string& stream_id, const SysCDCStreamEntryPB& metadata) override {
      scoped_refptr<CDCStreamInfo> stream(new CDCStreamInfo(stream_id));
      CDCStreamMetadataLock l(stream.get(), LockMode::WRITE);
      l.mutable_data()->pb.CopyFrom(metadata);
      l.Commit();
      streams[stream_id] = std::move(stream);
      return Status::OK();
    }
  };

  CDCStreamLoader loader;
  RETURN_NOT_OK(sys_catalog_->VisitCDCStreams(&loader));

  {
    std::lock_guard lock(lock_);
    cdc_stream_map_ = std::move(loader.streams);
    LOG(INFO) << "Loaded " << cdc_stream_map_.size()
              << " CDC stream(s) from sys catalog";
  }
  RebuildCDCRetainedDroppedTablets();
  return Status::OK();
}

Status CatalogManager::CheckCDCStreamQuotas(const CreateCDCStreamRequestPB& req) {
  const int32_t max_streams = FLAGS_cdc_max_streams;
  const int32_t max_per_table = FLAGS_cdc_max_streams_per_table;
  if (max_streams == 0 && max_per_table == 0) {
    return Status::OK();
  }
  int num_streams = 0;
  unordered_map<string, int> streams_per_table;
  {
    std::shared_lock<rw_spinlock> lock(lock_);
    for (const auto& entry : cdc_stream_map_) {
      CDCStreamMetadataLock l(entry.second.get(), LockMode::READ);
      // A stream that is being deleted is about to release its retention.
      if (l.data().pb.state() != SysCDCStreamEntryPB::ACTIVE) {
        continue;
      }
      ++num_streams;
      for (const auto& table_id : l.data().pb.table_ids()) {
        ++streams_per_table[table_id];
      }
    }
  }
  if (max_streams > 0 && num_streams >= max_streams) {
    return Status::ServiceUnavailable(Substitute(
        "there are already $0 CDC streams, the maximum set by --cdc_max_streams",
        num_streams));
  }
  if (max_per_table > 0) {
    for (const auto& table_id : req.table_ids()) {
      const int n = FindWithDefault(streams_per_table, table_id, 0);
      if (n >= max_per_table) {
        return Status::ServiceUnavailable(Substitute(
            "table $0 already has $1 CDC streams, the maximum set by "
            "--cdc_max_streams_per_table", table_id, n));
      }
    }
  }
  return Status::OK();
}

Status CatalogManager::AuthorizeCreateCDCStream(const TableInfo& table,
                                                const TableMetadataLock& l,
                                                const string& user) {
  // A stream exposes every column of every changed row, as well as the
  // table's history, so it requires SELECT on the whole table. Its retention
  // affects the table's storage, so it requires ALTER as well. ALL implies
  // both.
  const string& table_name = l.data().name();
  const bool is_owner = user == l.data().owner();
  RETURN_NOT_OK(authz_provider_->AuthorizeAlterTable(table_name, table_name, user, is_owner));
  TablePrivilegePB privilege;
  privilege.set_table_id(table.id());
  RETURN_NOT_OK(authz_provider_->FillTablePrivilegePB(table_name, user, is_owner,
                                                      l.data().pb.schema(), &privilege));
  if (!privilege.scan_privilege()) {
    return Status::NotAuthorized("not authorized to SELECT all columns of the table");
  }
  return Status::OK();
}

Status CatalogManager::CheckTabletServersSupportCDC() const {
  TSDescriptorVector descs;
  master_->ts_manager()->GetAllDescriptors(&descs);
  vector<string> unsupported;
  for (const auto& desc : descs) {
    if (desc->PresumedDead()) {
      continue;
    }
    ServerRegistrationPB reg;
    if (!desc->GetRegistration(&reg).ok()) {
      continue;
    }
    const auto& features = reg.supported_features();
    if (std::find(features.begin(), features.end(), tserver::TabletServerFeatures::CDC) ==
        features.end()) {
      unsupported.emplace_back(Substitute("$0 (version $1)", desc->ToString(),
                                          reg.has_software_version() ? reg.software_version()
                                                                     : "unknown"));
    }
  }
  if (unsupported.empty()) {
    return Status::OK();
  }
  // Such a tablet server would keep no WAL for the stream and would not fence
  // the replicas of a dropped range partition.
  std::sort(unsupported.begin(), unsupported.end());
  return Status::IllegalState(Substitute(
      "$0 tablet server(s) do not support CDC: $1. Upgrade every tablet server "
      "before creating a CDC stream", unsupported.size(), JoinStrings(unsupported, ", ")));
}

Status CatalogManager::CreateCDCStream(const CreateCDCStreamRequestPB* req,
                                       CreateCDCStreamResponsePB* resp,
                                       const optional<string>& user) {
  if (req->table_ids_size() == 0) {
    return Status::InvalidArgument("a table_id is required");
  }
  // A stream over several tables would need the drop of one of them to remove
  // it from the stream rather than delete the whole stream, and consumers that
  // follow every table.
  if (req->table_ids_size() > 1) {
    return Status::NotSupported(Substitute(
        "a CDC stream covers exactly one table, but $0 were given", req->table_ids_size()));
  }
  // An option of a newer client that this master does not know would be
  // stored but not applied: the stream would not be the one asked for.
  if (!req->config().unknown_fields().empty()) {
    return Status::NotSupported(
        "the CDC stream configuration has options that this master does not support");
  }
  RETURN_NOT_OK(CheckTabletServersSupportCDC());
  // Serializes stream creation, so that the stream quotas checked below hold
  // when the new stream is added.
  std::lock_guard create_lock(cdc_create_stream_lock_);

  // Validate that every requested table exists and is in a usable state
  // before creating the stream. Creating a stream against a missing or
  // being-deleted table would persist a stream (and, below, retention barriers)
  // that could never make progress -- its barrier would pin WAL until the stream
  // eventually expired. Reject early instead. Snapshot the table refptrs under
  // lock_, then read each table's committed state (and enumerate its tablets for
  // the initial barrier below) via the per-table metadata lock, taken outside
  // lock_ to preserve lock ordering.
  vector<scoped_refptr<TableInfo>> tables;
  {
    std::shared_lock<rw_spinlock> lock(lock_);
    for (int i = 0; i < req->table_ids_size(); ++i) {
      const string& table_id = req->table_ids(i);
      scoped_refptr<TableInfo> table = FindPtrOrNull(table_ids_map_, table_id);
      if (!table) {
        return Status::NotFound(Substitute("table $0 not found", table_id));
      }
      tables.emplace_back(std::move(table));
    }
  }
  vector<scoped_refptr<TabletInfo>> stream_tablets;
  for (const auto& table : tables) {
    TableMetadataLock l(table.get(), LockMode::READ);
    if (l.data().is_deleted()) {
      return Status::NotFound(
          Substitute("table $0 has been deleted", table->id()));
    }
    if (l.data().is_soft_deleted()) {
      return Status::InvalidArgument(
          Substitute("table $0 is soft-deleted", table->id()));
    }
    // is_running() covers RUNNING/ALTERING (SOFT_DELETED was rejected above);
    // PREPARING/UNKNOWN tables are not yet ready to stream from.
    if (!l.data().is_running()) {
      return Status::ServiceUnavailable(
          Substitute("table $0 is not running", table->id()));
    }
    if (user && !master_->IsServiceUserOrSuperUser(*user)) {
      RETURN_NOT_OK(SetupError(AuthorizeCreateCDCStream(*table.get(), l, *user),
                               resp, MasterErrorPB::NOT_AUTHORIZED));
    }
    vector<scoped_refptr<TabletInfo>> tablets;
    table->GetAllTablets(&tablets);
    for (auto& t : tablets) {
      stream_tablets.emplace_back(std::move(t));
    }
  }
  // After the authorization, so that an unauthorized user is not told about
  // the streams of the cluster.
  RETURN_NOT_OK(CheckCDCStreamQuotas(*req));

  string stream_id = GenerateId();
  scoped_refptr<CDCStreamInfo> stream(new CDCStreamInfo(stream_id));

  // The stream row is written CREATING first and flipped to ACTIVE only after
  // every per-tablet checkpoint row is durable. If this master crashes or loses
  // leadership in between, the next leader loads a CREATING stream and reaps it
  // (see ReapDeletedCDCStreams) instead of serving a stream that has only some
  // of its rows. Until the flip the stream is in none of the in-memory maps, so
  // nothing can observe it. The stream entry holds only table_ids/config/state;
  // per-tablet checkpoint state (op_index, history floor, activity/advance
  // times) lives in one SysCDCTabletCheckpointEntryPB row per tablet.
  {
    CDCStreamMetadataLock l(stream.get(), LockMode::WRITE);
    for (int i = 0; i < req->table_ids_size(); ++i) {
      l.mutable_data()->pb.add_table_ids(req->table_ids(i));
    }
    if (req->has_config()) {
      l.mutable_data()->pb.mutable_config()->CopyFrom(req->config());
    }
    l.mutable_data()->pb.set_creation_time_micros(GetCurrentTimeMicros());
    if (req->ephemeral()) {
      l.mutable_data()->pb.set_ephemeral(true);
    }
    if (user) {
      l.mutable_data()->pb.set_owner(*user);
    }
    l.mutable_data()->pb.set_state(SysCDCStreamEntryPB::CREATING);
    RETURN_NOT_OK(sys_catalog_->WriteCDCStream(stream_id, l.data().pb));
    l.Commit();
  }

  // Establish an initial retention barrier for the stream's tablets at
  // creation time, closing the WAL race between CreateCDCStream and the
  // consumer's first UpdateCDCCheckpoint. Without it, a tablet could GC WAL
  // segments the new consumer has not read yet before its first checkpoint
  // lands, forcing an immediate re-snapshot.
  //
  // Two durable-then-eager steps per tablet:
  //   1. Persist a per-tablet checkpoint row at op_index=0 (retain from the log's
  //      start). This makes the master's maintenance loop the durable owner of
  //      the barrier from its very first pass: the row is reloaded on any
  //      failover, so a new leader keeps pinning WAL and eventually releases it
  //      without having to have seen the CreateCDCStream RPC. Stamping
  //      last_active/last_advance to now lets an unused stream auto-release
  //      through the normal expiry/staleness windows instead of pinning WAL
  //      forever.
  //   2. Push the barrier to every replica immediately (below), so retention
  //      takes effect now rather than after up to --cdc_bg_scan_interval_ms.
  // The consumer's first real checkpoint supersedes op_index=0 monotonically
  // (UpdateCDCCheckpoint keeps max(existing, op_index)).
  // A FULL stream needs the before-images of every change from its creation
  // on, so its rows start with a history floor at the creation time. A floor of
  // 0 would mean no floor, not "retain all history".
  const int64_t now_micros = GetCurrentTimeMicros();
  const uint64_t initial_history_floor =
      req->config().record_type() == CDCStreamConfigPB::FULL ? now_micros : 0;
  vector<scoped_refptr<CDCTabletCheckpointInfo>> initial_rows;
  initial_rows.reserve(stream_tablets.size());
  for (const auto& tablet : stream_tablets) {
    scoped_refptr<CDCTabletCheckpointInfo> info(
        new CDCTabletCheckpointInfo(stream_id, tablet->id()));
    CDCTabletCheckpointMetadataLock l(info.get(), LockMode::WRITE);
    auto& pb = l.mutable_data()->pb;
    pb.set_stream_id(stream_id);
    pb.set_tablet_id(tablet->id());
    pb.set_op_index(0);
    pb.set_last_checkpoint_advance_time_micros(now_micros);
    pb.set_last_active_time_micros(now_micros);
    if (initial_history_floor > 0) {
      pb.set_history_safe_time_micros(initial_history_floor);
    }
    // Not yet durable, but not visible either: the rows enter the in-memory
    // map only after the writes below.
    l.Commit();
    initial_rows.emplace_back(std::move(info));
  }

  // Write the rows in multi-row batches rather than one sys-catalog write per
  // tablet, so creating a stream over many tablets stays well within the
  // client's RPC timeout.
  Status write_status;
  size_t rows_written = 0;
  vector<SysCDCTabletCheckpointEntryPB> batch;
  while (rows_written < initial_rows.size()) {
    size_t batch_end = std::min(rows_written + kCDCCheckpointRowsPerWrite,
                                initial_rows.size());
    // Test injection: the write of the row at this index fails, after the rows
    // before it are durable.
    const int fail_idx = FLAGS_cdc_create_stream_fail_checkpoint_idx;
    const bool inject_failure = fail_idx >= 0 &&
        static_cast<size_t>(fail_idx) >= rows_written &&
        static_cast<size_t>(fail_idx) < batch_end;
    if (inject_failure) {
      batch_end = static_cast<size_t>(fail_idx);
    }
    batch.clear();
    for (size_t i = rows_written; i < batch_end; ++i) {
      CDCTabletCheckpointMetadataLock l(initial_rows[i].get(), LockMode::READ);
      batch.emplace_back(l.data().pb);
    }
    write_status = sys_catalog_->WriteCDCTabletCheckpoints(batch);
    if (!write_status.ok()) {
      break;
    }
    rows_written = batch_end;
    if (inject_failure) {
      write_status = Status::IOError("injected checkpoint write failure for testing");
      break;
    }
  }
  if (write_status.ok()) {
    CDCStreamMetadataLock l(stream.get(), LockMode::WRITE);
    l.mutable_data()->pb.set_state(SysCDCStreamEntryPB::ACTIVE);
    write_status = sys_catalog_->WriteCDCStream(stream_id, l.data().pb);
    if (write_status.ok()) {
      l.Commit();
    }
  }

  if (!write_status.ok()) {
    // The stream is durably CREATING with some of its rows, so any future
    // leader reaps it. Add the stream and the durable rows to the in-memory
    // maps as well, so this master's next maintenance pass reaps them too.
    LOG(WARNING) << Substitute(
        "CDC CreateCDCStream: failed to persist stream $0 ($1 of $2 checkpoint "
        "rows written): $3; the partially created stream will be reaped",
        stream_id, rows_written, initial_rows.size(), write_status.ToString());
    std::lock_guard lock(lock_);
    cdc_stream_map_[stream_id] = stream;
    if (rows_written > 0) {
      auto& tablets = cdc_tablet_checkpoint_map_[stream_id];
      for (size_t i = 0; i < rows_written; ++i) {
        tablets[initial_rows[i]->tablet_id()] = initial_rows[i];
      }
    }
    return write_status;
  }

  {
    std::lock_guard lock(lock_);
    cdc_stream_map_[stream_id] = stream;
    if (!initial_rows.empty()) {
      auto& tablets = cdc_tablet_checkpoint_map_[stream_id];
      for (const auto& info : initial_rows) {
        tablets[info->tablet_id()] = info;
        // Record the initial barrier we are about to push (below) so the
        // maintenance loop knows it owns a release for this tablet even if the
        // stream expires or goes stale before a pin pass ever tracks it. See
        // cdc_eager_barriered_tablets_.
        cdc_eager_barriered_tablets_.insert(info->tablet_id());
      }
    }
  }

  // Push the initial barrier now: min_retained_op_index=0 retains all WAL, the
  // conservative floor a brand-new stream needs until it reports a real
  // position. The barrier replaces the tablet's aggregate one, so the history
  // floor is the aggregate over all streams' rows, including the new ones: a
  // floor of 0 would clear the floor other FULL streams need until the next
  // maintenance pass. The sequence is taken after the rows were added, so it
  // outranks the SETs of a maintenance pass that computed its barriers before.
  const int64_t barrier_seq = NextCDCBarrierSeq();
  for (const auto& tablet : stream_tablets) {
    SendCDCRetentionBarrierToAllReplicas(tablet->id(),
                                         /*min_retained_op_index=*/0,
                                         GetCDCTabletHistoryFloor(tablet->id()),
                                         barrier_seq);
  }

  resp->set_stream_id(stream_id);
  return Status::OK();
}

Status CatalogManager::DeleteCDCStream(const DeleteCDCStreamRequestPB* req,
                                       DeleteCDCStreamResponsePB* resp,
                                       const optional<string>& user) {
  const string& stream_id = req->stream_id();

  // Two-phase delete. This is phase 1: durably mark the stream DELETING in
  // sys_catalog, then return. Phase 2 is an
  // idempotent reap (ReapDeletedCDCStreams, driven from RunCDCStreamMaintenance)
  // that whichever master is leader runs: it fans out the barrier-RELEASE RPCs,
  // removes the per-tablet checkpoint rows, and finally removes the stream row.
  //
  // Why the release and row removal cannot happen inline here: the retention
  // barrier is persisted in each tablet's superblock, but the master keeps NO
  // durable record of which tablets it has barriered (cdc_barriered_tablets_ is
  // in-memory only, never persisted). If this method removed the stream row first
  // and then fired best-effort RELEASE RPCs, a master crash in that window would
  // leave a new master with no knowledge that a release is owed -- the stream is
  // gone from sys_catalog, so no maintenance pass ever releases those tablets and
  // their superblock barrier pins WAL and MVCC history permanently.
  // Persisting DELETING *first* makes the cleanup recoverable: the marker survives
  // failover, and any leader finishes the reap idempotently until the rows are
  // gone.
  scoped_refptr<CDCStreamInfo> stream;
  {
    std::shared_lock<rw_spinlock> lock(lock_);
    stream = FindPtrOrNull(cdc_stream_map_, stream_id);
  }
  if (!stream) {
    return Status::NotFound(Substitute("CDC stream $0 not found", stream_id));
  }
  if (user && !master_->IsServiceUserOrSuperUser(*user)) {
    // The owner may delete its stream. Another user's stream requires ALL on
    // every table of the stream. A table that was dropped cannot be authorized
    // against: only the owner and the trusted users may delete such a stream.
    vector<string> table_ids;
    {
      CDCStreamMetadataLock l(stream.get(), LockMode::READ);
      if (!l.data().pb.has_owner() || l.data().pb.owner() != *user) {
        table_ids.assign(l.data().pb.table_ids().begin(), l.data().pb.table_ids().end());
      }
    }
    for (const auto& table_id : table_ids) {
      scoped_refptr<TableInfo> table;
      {
        std::shared_lock<rw_spinlock> lock(lock_);
        table = FindPtrOrNull(table_ids_map_, table_id);
      }
      if (!table) {
        return SetupError(Status::NotAuthorized(Substitute(
                              "table $0 of the stream no longer exists", table_id)),
                          resp, MasterErrorPB::NOT_AUTHORIZED);
      }
      TableMetadataLock tl(table.get(), LockMode::READ);
      if (tl.data().is_deleted()) {
        return SetupError(Status::NotAuthorized(Substitute(
                              "table $0 of the stream no longer exists", table_id)),
                          resp, MasterErrorPB::NOT_AUTHORIZED);
      }
      RETURN_NOT_OK(SetupError(
          authz_provider_->AuthorizeDeleteCDCStream(tl.data().name(), *user,
                                                    *user == tl.data().owner()),
          resp, MasterErrorPB::NOT_AUTHORIZED));
    }
  }

  // The per-stream metadata WRITE lock serializes concurrent deletes: the first
  // marks DELETING; any later one sees DELETING and returns OK without rewriting
  // sys_catalog. Only DeleteCDCStream ever transitions ACTIVE -> DELETING, and the
  // reap only ever acts on DELETING streams, so holding a refptr here keeps the
  // object alive even if a concurrent reap erases it from the map -- the DELETING
  // check below then avoids resurrecting a just-removed stream row.
  CDCStreamMetadataLock l(stream.get(), LockMode::WRITE);
  if (l.data().pb.state() == SysCDCStreamEntryPB::DELETING) {
    // Already marked for deletion (a prior or concurrent call); the reap pass will
    // finish it. Idempotent -- report success rather than NotFound.
    return Status::OK();
  }
  l.mutable_data()->pb.set_state(SysCDCStreamEntryPB::DELETING);
  RETURN_NOT_OK(sys_catalog_->WriteCDCStream(stream_id, l.data().pb));
  l.Commit();
  // The stream stays in cdc_stream_map_ (now DELETING). It is hidden from
  // ListCDCStreams/GetCDCStreamInfo and excluded from barrier computation; the
  // reap removes it from the in-memory maps once cleanup completes.
  return Status::OK();
}

void CatalogManager::MarkDeletingStreamsForDroppedTables() {
  // Phase A -- detect. Snapshot, under lock_, every ACTIVE stream together with
  // the refptrs of the tables it references (nullptr where the table id is no
  // longer in table_ids_map_ at all). Per-table committed state is read via the
  // table metadata lock below, taken OUTSIDE lock_ to preserve the lock_ ->
  // table-metadata ordering used elsewhere (CreateCDCStream).
  struct Candidate {
    scoped_refptr<CDCStreamInfo> stream;
    vector<scoped_refptr<TableInfo>> tables;  // may contain nullptrs (absent tables)
  };
  vector<Candidate> candidates;
  {
    std::shared_lock<rw_spinlock> lock(lock_);
    for (const auto& entry : cdc_stream_map_) {
      CDCStreamMetadataLock l(entry.second.get(), LockMode::READ);
      if (l.data().pb.state() != SysCDCStreamEntryPB::ACTIVE) {
        continue;  // DELETING streams are already headed for the reap.
      }
      Candidate c;
      c.stream = entry.second;
      for (int i = 0; i < l.data().pb.table_ids_size(); ++i) {
        c.tables.emplace_back(
            FindPtrOrNull(table_ids_map_, l.data().pb.table_ids(i)));
      }
      candidates.emplace_back(std::move(c));
    }
  }

  for (const auto& c : candidates) {
    // A stream is condemned if ANY table it references has been dropped: an
    // absent refptr (removed from table_ids_map_), or a present table in the
    // terminal REMOVED state (is_deleted()). A soft-deleted table is recallable,
    // so it is NOT a drop -- leave the stream ACTIVE.
    bool references_dropped_table = false;
    for (const auto& table : c.tables) {
      if (!table) {
        references_dropped_table = true;
        break;
      }
      TableMetadataLock l(table.get(), LockMode::READ);
      if (l.data().is_deleted()) {
        references_dropped_table = true;
        break;
      }
    }
    if (!references_dropped_table) {
      continue;
    }

    // Phase B -- mark. Take the per-stream WRITE lock, re-check the state (it may
    // have been marked DELETING by a concurrent DeleteCDCStream between phases),
    // then persist DELETING. The reap removes it from the maps once cleanup
    // completes; leaving it here means the next pass simply re-confirms DELETING
    // and skips it. A persist failure is logged, not fatal -- the table drop has
    // already happened, and the next maintenance pass retries.
    Status s = MarkCDCStreamDeleting(c.stream.get());
    if (s.IsAlreadyPresent()) {
      continue;
    }
    if (PREDICT_FALSE(!s.ok())) {
      LOG(WARNING) << Substitute(
          "failed to mark CDC stream $0 DELETING after its table was dropped: $1 "
          "(will retry on the next maintenance pass)",
          c.stream->id(), s.ToString());
      continue;
    }
    LOG(INFO) << Substitute(
        "marked CDC stream $0 DELETING: a table it references was dropped",
        c.stream->id());
  }
}

Status CatalogManager::MarkCDCStreamDeleting(CDCStreamInfo* stream) {
  CDCStreamMetadataLock l(stream, LockMode::WRITE);
  if (l.data().pb.state() != SysCDCStreamEntryPB::ACTIVE) {
    return Status::AlreadyPresent(Substitute("CDC stream $0 is not active", stream->id()));
  }
  l.mutable_data()->pb.set_state(SysCDCStreamEntryPB::DELETING);
  RETURN_NOT_OK(sys_catalog_->WriteCDCStream(stream->id(), l.data().pb));
  l.Commit();
  return Status::OK();
}

uint64_t CatalogManager::GetCDCTabletHistoryFloor(const string& tablet_id) {
  // Collect the rows under lock_; read them under their own locks after.
  vector<std::pair<bool, scoped_refptr<CDCTabletCheckpointInfo>>> rows;
  {
    std::shared_lock<rw_spinlock> lock(lock_);
    for (const auto& entry : cdc_tablet_checkpoint_map_) {
      const auto* row = FindOrNull(entry.second, tablet_id);
      const auto* stream = FindOrNull(cdc_stream_map_, entry.first);
      if (!row || !stream) {
        continue;
      }
      CDCStreamMetadataLock l(stream->get(), LockMode::READ);
      if (l.data().pb.state() != SysCDCStreamEntryPB::ACTIVE) {
        continue;
      }
      rows.emplace_back(l.data().pb.config().record_type() == CDCStreamConfigPB::FULL,
                        *row);
    }
  }
  uint64_t floor = 0;
  for (const auto& [is_full, row] : rows) {
    CDCTabletCheckpointMetadataLock l(row.get(), LockMode::READ);
    const auto& pb = l.data().pb;
    if ((is_full || pb.snapshot_active()) && pb.history_safe_time_micros() > 0) {
      floor = floor == 0 ? pb.history_safe_time_micros()
                         : std::min<uint64_t>(floor, pb.history_safe_time_micros());
    }
  }
  return floor;
}

namespace {

// Whether the range parts of the partitions 'a' and 'b' overlap. The hash
// buckets are not compared: a range partition is dropped or added with all
// of its hash buckets, and each range may have its own hash schema.
bool CDCRangesOverlap(const PartitionPB& a, const PartitionPB& b) {
  Partition pa;
  Partition pb;
  Partition::FromPB(a, &pa);
  Partition::FromPB(b, &pb);
  // An empty range key is unbounded: the lowest start, or no end.
  const string& a_start = pa.begin().range_key();
  const string& a_end = pa.end().range_key();
  const string& b_start = pb.begin().range_key();
  const string& b_end = pb.end().range_key();
  return (a_end.empty() || b_start < a_end) && (b_end.empty() || a_start < b_end);
}

// Returns the human-readable form of 'partition', the partition of a tablet of
// the table 'table', or an empty string if the table's schema cannot be read.
string CDCPartitionDescription(const SysTablesEntryPB& table, const PartitionPB& partition) {
  Schema schema;
  PartitionSchema partition_schema;
  if (!SchemaFromPB(table.schema(), &schema).ok() ||
      !PartitionSchema::FromPB(table.partition_schema(), schema, &partition_schema).ok()) {
    return "";
  }
  Partition p;
  Partition::FromPB(partition, &p);
  return partition_schema.PartitionDebugString(p, schema);
}

}  // anonymous namespace

vector<string> CatalogManager::GetCDCPredecessorsOfNewTablet(const string& stream_id,
                                                             const TabletInfo& tablet) {
  // Collect the stream's rows of other tablets, and their tablets if the
  // master knows them, under lock_, and read them under their own locks after.
  bool initial_only = false;
  vector<std::pair<scoped_refptr<TabletInfo>, scoped_refptr<CDCTabletCheckpointInfo>>> rows;
  {
    std::shared_lock<rw_spinlock> lock(lock_);
    const auto* stream = FindOrNull(cdc_stream_map_, stream_id);
    const auto* stream_rows = FindOrNull(cdc_tablet_checkpoint_map_, stream_id);
    if (!stream || !stream_rows) {
      return {};
    }
    {
      CDCStreamMetadataLock l(stream->get(), LockMode::READ);
      initial_only =
          l.data().pb.config().snapshot_mode() == CDCStreamConfigPB::INITIAL_ONLY;
    }
    for (const auto& [tablet_id, row] : *stream_rows) {
      if (tablet_id == tablet.id()) {
        continue;
      }
      // A stream covers one table: a tablet the master forgot was one of it.
      scoped_refptr<TabletInfo> other = FindPtrOrNull(tablet_map_, tablet_id);
      if (!other || other->table()->id() == tablet.table()->id()) {
        rows.emplace_back(std::move(other), row);
      }
    }
  }
  PartitionPB partition;
  {
    TabletMetadataLock l(&tablet, LockMode::READ);
    partition = l.data().pb.partition();
  }
  vector<string> predecessors;
  for (const auto& [other, row] : rows) {
    bool tail_lost;
    optional<PartitionPB> other_partition;
    {
      CDCTabletCheckpointMetadataLock l(row.get(), LockMode::READ);
      const auto& pb = l.data().pb;
      // The stream acknowledged the drop.
      if (pb.dropped_tablet_drained() || pb.dropped_tablet_tail_lost_acknowledged()) {
        continue;
      }
      tail_lost = pb.dropped_tablet_tail_lost();
      if (pb.has_dropped_tablet_partition()) {
        other_partition = pb.dropped_tablet_partition();
      }
    }
    // A stream whose snapshot mode is INITIAL_ONLY does not acknowledge the
    // drop of a tablet whose changes it lost (see
    // CDCTabletPredecessorsPB).
    if (tail_lost && initial_only) {
      continue;
    }
    if (other) {
      TabletMetadataLock l(other.get(), LockMode::READ);
      if (l.data().pb.state() != SysTabletsEntryPB::DELETED) {
        continue;
      }
      other_partition = l.data().pb.partition();
    } else if (!tail_lost) {
      continue;
    }
    // A dropped tablet that is not kept is tail-lost, or about to be marked
    // so by the maintenance pass.
    if (!tail_lost && initial_only && !IsCDCRetainedDroppedTablet(row->tablet_id())) {
      continue;
    }
    // A tail-lost tablet whose partition is not known may overlap.
    if (!other_partition || CDCRangesOverlap(*other_partition, partition)) {
      predecessors.emplace_back(row->tablet_id());
    }
  }
  std::sort(predecessors.begin(), predecessors.end());
  return predecessors;
}

Status CatalogManager::RegisterCDCRowWithoutCheckpoint(
    const scoped_refptr<CDCTabletCheckpointInfo>& row, const TabletInfo& tablet,
    bool is_full, int64_t now_micros, bool* registered) {
  *registered = false;
  {
    CDCTabletCheckpointMetadataLock l(row.get(), LockMode::READ);
    if (l.data().pb.has_op_index() || l.data().pb.snapshot_active()) {
      return Status::OK();
    }
  }
  // Outside the row's lock, which GetCDCPredecessorsOfNewTablet() does not
  // take for this row.
  const vector<string> predecessors =
      GetCDCPredecessorsOfNewTablet(row->stream_id(), tablet);
  CDCTabletCheckpointMetadataLock l(row.get(), LockMode::WRITE);
  auto* pb = &l.mutable_data()->pb;
  if (pb->has_op_index() || pb->snapshot_active()) {
    return Status::OK();
  }
  pb->set_stream_id(row->stream_id());
  pb->set_tablet_id(row->tablet_id());
  pb->set_op_index(0);
  pb->set_registered_by_partition_add(true);
  if (is_full && !pb->has_history_safe_time_micros()) {
    pb->set_history_safe_time_micros(now_micros);
  }
  pb->clear_predecessor_tablet_ids();
  for (const auto& id : predecessors) {
    pb->add_predecessor_tablet_ids(id);
  }
  RETURN_NOT_OK(sys_catalog_->WriteCDCTabletCheckpoint(row->stream_id(), row->tablet_id(),
                                                       *pb));
  l.Commit();
  *registered = true;
  return Status::OK();
}

Status CatalogManager::WriteInitialCDCCheckpointForTablet(
    const string& stream_id,
    const string& tablet_id,
    int64_t now_micros,
    uint64_t history_safe_time_micros,
    const vector<string>& predecessor_tablet_ids) {
  // Construct the in-memory CDCTabletCheckpointInfo and lock it for writing.
  // op_index=0 retains all WAL from the start of the tablet's life.
  scoped_refptr<CDCTabletCheckpointInfo> info(
      new CDCTabletCheckpointInfo(stream_id, tablet_id));
  CDCTabletCheckpointMetadataLock l(info.get(), LockMode::WRITE);
  auto& pb = l.mutable_data()->pb;
  pb.set_stream_id(stream_id);
  pb.set_tablet_id(tablet_id);
  pb.set_op_index(0);
  pb.set_last_checkpoint_advance_time_micros(now_micros);
  pb.set_last_active_time_micros(now_micros);
  if (history_safe_time_micros > 0) {
    pb.set_history_safe_time_micros(history_safe_time_micros);
  }
  pb.set_registered_by_partition_add(true);
  for (const auto& id : predecessor_tablet_ids) {
    pb.add_predecessor_tablet_ids(id);
  }

  RETURN_NOT_OK(sys_catalog_->WriteCDCTabletCheckpoint(stream_id, tablet_id, pb));
  l.Commit();
  {
    std::lock_guard lock(lock_);
    cdc_tablet_checkpoint_map_[stream_id][tablet_id] = info;
  }
  return Status::OK();
}

void CatalogManager::RegisterNewTabletsWithCDCStreams(
    const string& table_id,
    const vector<scoped_refptr<TabletInfo>>& new_tablets) {
  // Phase A: snapshot every ACTIVE stream covering 'table_id' under lock_.
  // (DELETING streams are excluded; their barriers are being released.)
  // Each stream id comes with whether it is a FULL stream.
  vector<std::pair<string, bool>> stream_ids;
  {
    std::shared_lock<rw_spinlock> lock(lock_);
    for (const auto& entry : cdc_stream_map_) {
      CDCStreamMetadataLock l(entry.second.get(), LockMode::READ);
      if (l.data().pb.state() != SysCDCStreamEntryPB::ACTIVE) {
        continue;
      }
      for (int i = 0; i < l.data().pb.table_ids_size(); ++i) {
        if (l.data().pb.table_ids(i) == table_id) {
          stream_ids.emplace_back(
              entry.first,
              l.data().pb.config().record_type() == CDCStreamConfigPB::FULL);
          break;
        }
      }
    }
  }
  if (stream_ids.empty()) {
    return;  // No streams cover this table; nothing to do.
  }

  // Phase B: write op_index=0 checkpoint rows for each (stream, new_tablet)
  // pair. Done outside lock_ to respect the lock_ -> sys_catalog ordering. As
  // in CreateCDCStream, a FULL stream's row starts with a history floor at
  // (about) the tablet's creation time.
  // The tablets this AlterTable dropped are kept for the streams already (see
  // AlterTable()), so they are among the new tablets' predecessors.
  const int64_t now_micros = GetCurrentTimeMicros();
  for (const auto& [stream_id, is_full] : stream_ids) {
    for (const auto& tablet : new_tablets) {
      Status s = WriteInitialCDCCheckpointForTablet(
          stream_id, tablet->id(), now_micros, is_full ? now_micros : 0,
          GetCDCPredecessorsOfNewTablet(stream_id, *tablet.get()));
      if (!s.ok()) {
        // Best-effort: log and continue. ReconcileNewPartitionsForCDCStreams
        // self-heals this tablet on the next maintenance pass (including after
        // master failover), so this path must NOT fail the AlterTable.
        KLOG_EVERY_N_SECS(WARNING, 60) << Substitute(
            "CDC eager register: failed to write checkpoint row for "
            "stream $0 new tablet $1: $2 (maintenance loop will recover)",
            stream_id, tablet->id(), s.ToString());
        continue;
      }
      // Best-effort initial barrier. At this point the tablet has no consensus
      // state (it was just durably written but SendAlterTableRequest has not
      // yet run, so no tserver has received the tablet yet). The call returns
      // immediately at the no-consensus-state guard. The maintenance loop
      // sends the real barrier once the tablet is running.
      SendCDCRetentionBarrierToAllReplicas(tablet->id(),
                                           /*min_retained_op_index=*/0,
                                           GetCDCTabletHistoryFloor(tablet->id()),
                                           NextCDCBarrierSeq());
    }
  }
}

void CatalogManager::ReconcileNewPartitionsForCDCStreams() {
  // Phase A: under lock_, snapshot every ACTIVE stream together with the tablet
  // ids it already has checkpoint rows for. This tells us which tablets in the
  // table's current set are NOT yet tracked (the set we need to fill).
  struct StreamEntry {
    scoped_refptr<CDCStreamInfo> stream;
    vector<string> table_ids;
    // From cdc_tablet_checkpoint_map_.
    std::unordered_map<string, scoped_refptr<CDCTabletCheckpointInfo>> known_rows;
    bool is_full = false;
  };
  vector<StreamEntry> candidates;
  {
    std::shared_lock<rw_spinlock> lock(lock_);
    for (const auto& entry : cdc_stream_map_) {
      CDCStreamMetadataLock l(entry.second.get(), LockMode::READ);
      // Skip DELETING streams: MarkDeletingStreamsForDroppedTables runs before
      // this function so condemned streams are already DELETING.
      if (l.data().pb.state() != SysCDCStreamEntryPB::ACTIVE) {
        continue;
      }
      StreamEntry se;
      se.stream = entry.second;
      se.is_full = l.data().pb.config().record_type() == CDCStreamConfigPB::FULL;
      for (int i = 0; i < l.data().pb.table_ids_size(); ++i) {
        se.table_ids.emplace_back(l.data().pb.table_ids(i));
      }
      auto cit = cdc_tablet_checkpoint_map_.find(entry.first);
      if (cit != cdc_tablet_checkpoint_map_.end()) {
        se.known_rows.insert(cit->second.begin(), cit->second.end());
      }
      candidates.emplace_back(std::move(se));
    }
  }

  // Phase B: for each active stream, compare each referenced table's current
  // tablets against the known set and write checkpoint rows for the difference.
  // All sys_catalog writes happen outside lock_ to respect lock ordering.
  const int64_t now_micros = GetCurrentTimeMicros();
  for (const auto& se : candidates) {
    for (const auto& table_id : se.table_ids) {
      scoped_refptr<TableInfo> table;
      {
        std::shared_lock<rw_spinlock> lock(lock_);
        table = FindPtrOrNull(table_ids_map_, table_id);
      }
      if (!table) {
        continue;  // Table removed; MarkDeletingStreams already condemned stream.
      }
      {
        // Verify the table is still running before enumerating tablets, to
        // avoid registering tablets for a table in a terminal state.
        TableMetadataLock tl(table.get(), LockMode::READ);
        if (!tl.data().is_running()) {
          continue;
        }
      }

      vector<scoped_refptr<TabletInfo>> current_tablets;
      table->GetAllTablets(&current_tablets);

      for (const auto& tablet : current_tablets) {
        const auto* known = FindOrNull(se.known_rows, tablet->id());
        if (known) {
          // A row without a checkpoint was created by a tablet server's report
          // before the tablet was registered: register it now. Consumers do
          // not read the tablet before that, see
          // CDCStreamInfoPB.tablet_predecessors.
          bool registered = false;
          Status s = RegisterCDCRowWithoutCheckpoint(*known, *tablet.get(), se.is_full,
                                                     now_micros, &registered);
          if (!s.ok()) {
            KLOG_EVERY_N_SECS(WARNING, 60) << Substitute(
                "CDC reconcile: failed to register the row of stream $0 for tablet $1: $2 "
                "(will retry next pass)", se.stream->id(), tablet->id(), s.ToString());
            continue;
          }
          if (!registered) {
            continue;  // Already tracked; no work needed.
          }
        } else {
          // New tablet: write op_index=0 checkpoint row. This covers:
          //   (a) tablets added via ADD_RANGE_PARTITION after stream creation, and
          //   (b) crash recovery if RegisterNewTabletsWithCDCStreams was
          //       interrupted.
          Status s = WriteInitialCDCCheckpointForTablet(
              se.stream->id(), tablet->id(), now_micros, se.is_full ? now_micros : 0,
              GetCDCPredecessorsOfNewTablet(se.stream->id(), *tablet.get()));
          if (!s.ok()) {
            // Best-effort: will retry on the next maintenance pass.
            KLOG_EVERY_N_SECS(WARNING, 60) << Substitute(
                "CDC reconcile: failed to write checkpoint row for "
                "stream $0 tablet $1: $2 (will retry next pass)",
                se.stream->id(), tablet->id(), s.ToString());
            continue;
          }
        }
        // Best-effort barrier: a no-op if the tablet has no consensus state
        // yet (brand-new tablet); the maintenance loop re-sends once running.
        SendCDCRetentionBarrierToAllReplicas(tablet->id(),
                                             /*min_retained_op_index=*/0,
                                             GetCDCTabletHistoryFloor(tablet->id()),
                                             NextCDCBarrierSeq());
        LOG(INFO) << Substitute(
            "CDC reconcile: registered new tablet $0 for stream $1 "
            "(ADD_RANGE_PARTITION self-heal)",
            tablet->id(), se.stream->id());
      }
    }
  }
}

void CatalogManager::ReapDeletedCDCStreams() {
  // Snapshot under lock_:
  //   - 'deleting': every stream marked DELETING (phase 2 of DeleteCDCStream),
  //     plus every stream_id that has checkpoint rows but no stream row at all
  //     (orphaned rows, see below), each with the tablet ids drawn from
  //     its per-tablet checkpoint rows.
  //   - 'pinned_by_survivor': tablets still referenced by some surviving (present
  //     and non-DELETING) stream. Used to decide, per tablet, whether the
  //     aggregate WAL/history barrier may be released (orphaned) or only the
  //     deleted stream's own consumer anchor (a live stream still pins it).
  //
  // A partial delete followed by failover -- under the old single-phase
  // delete -- could strand per-tablet checkpoint rows whose owning stream row was
  // already removed. LoadCDCTabletCheckpoints reloads them with no owner, so they
  // leak forever. Treating "checkpoint rows with no stream row" as an implicit
  // deletion lets this same reap collect them (row_present == false => no stream
  // row to remove, just release barriers and drop the rows).
  struct DeletingStream {
    bool row_present = false;  // false => orphaned rows only, no stream row to remove
    vector<string> tablets;
  };
  std::unordered_map<string, DeletingStream> deleting;
  std::unordered_set<string> pinned_by_survivor;
  {
    std::shared_lock<rw_spinlock> lock(lock_);
    for (const auto& entry : cdc_stream_map_) {
      CDCStreamMetadataLock l(entry.second.get(), LockMode::READ);
      // A CREATING stream in the map was abandoned mid-creation (by an earlier
      // leader, or by a failed CreateCDCStream on this one): in-progress
      // creations are not in the map. Reap it like a deleted stream.
      if (l.data().pb.state() == SysCDCStreamEntryPB::DELETING ||
          l.data().pb.state() == SysCDCStreamEntryPB::CREATING) {
        deleting[entry.first].row_present = true;
      }
    }
    for (const auto& entry : cdc_tablet_checkpoint_map_) {
      const string& stream_id = entry.first;
      const bool surviving = ContainsKey(cdc_stream_map_, stream_id) &&
          !ContainsKey(deleting, stream_id);
      for (const auto& t : entry.second) {
        if (surviving) {
          pinned_by_survivor.insert(t.first);
        } else {
          auto& ds = deleting[stream_id];
          ds.row_present = ContainsKey(cdc_stream_map_, stream_id);
          ds.tablets.emplace_back(t.first);
        }
      }
    }
  }

  if (deleting.empty()) {
    return;
  }

  for (const auto& entry : deleting) {
    const string& stream_id = entry.first;
    const DeletingStream& ds = entry.second;

    // Two-pass reap to close the permanent-retention-leak
    // crash window that exists when the master crashes after removing the stream
    // row (pass B) but before the async RELEASE RPC lands on the tablet.
    //
    // Pass A (first time seeing this stream in pending_release_tasks_):
    //   Dispatch RELEASE RPCs for all of this stream's tablets, collect task
    //   handles, and defer row removal to a future pass. If no replicas are
    //   reachable (empty task list -- e.g. tablets not yet assigned in tests),
    //   there is nothing to release and we fall through to removal immediately.
    //
    // Pass B+ (entry exists in pending_release_tasks_):
    //   While a task is still running, leave the stream DELETING and check
    //   again next pass. If a task failed (the replica was unreachable for
    //   --unresponsive_ts_rpc_timeout_ms) or was aborted, the RELEASE may not
    //   have landed: dispatch pass A again. Only once every task completed are
    //   the rows removed. A replica that leaves the tablet's committed config is
    //   no longer targeted, and a deleted tablet needs no release, so the retry
    //   ends once the replica is back, replaced, or the tablet is gone.
    //
    // Only after every RELEASE completed do we remove checkpoint rows and the
    // stream row. A master crash after task completion but before row removal
    // is safe: the RELEASE is already durable on the tablet's superblock, so
    // the new leader that finds no DELETING marker inherits a correctly
    // released tablet -- no permanent leak.
    //
    // A pull model (each tablet server polls a state table and releases a
    // barrier whose entry is gone) would avoid this window, but the master
    // pushes barriers; this two-pass guard closes the window within that model.
    auto pit = pending_release_tasks_.find(stream_id);
    if (pit != pending_release_tasks_.end()) {
      const CDCReleaseState state = GetCDCReleaseState(pit->second);
      if (state == CDCReleaseState::kInFlight) {
        // Tasks still in flight. Leave the stream DELETING; retry next pass.
        continue;
      }
      if (state == CDCReleaseState::kFailed) {
        KLOG_EVERY_N_SECS(INFO, 60) << Substitute(
            "CDC reap: a barrier RELEASE for stream $0 failed or was aborted; "
            "sending it again", stream_id);
        pending_release_tasks_.erase(pit);
        pit = pending_release_tasks_.end();
      }
      // kDelivered: every RELEASE completed. Proceed to remove rows.
    }
    if (pit == pending_release_tasks_.end()) {
      // Pass A: dispatch RELEASE RPCs.
      //   - Orphaned tablet: release aggregate WAL/history barrier (min == -1)
      //     AND consumer anchor.
      //   - Shared tablet: release only consumer anchor (skip_barrier_update);
      //     aggregate barrier stays for surviving streams.
      //
      // The RELEASE takes a new sequence, so it strictly outranks any SET a
      // concurrent or earlier maintenance pass sent for the same tablet.
      const int64_t release_seq = NextCDCBarrierSeq();
      vector<scoped_refptr<MonitoredTask>> tasks;
      for (const auto& tablet_id : ds.tablets) {
        const bool orphaned = !ContainsKey(pinned_by_survivor, tablet_id);
        SendCDCRetentionBarrierToAllReplicas(
            tablet_id,
            /*min_retained_op_index=*/-1,
            /*history_safe_time_micros=*/0,
            release_seq,
            /*release_consumer_stream_id=*/stream_id,
            /*skip_barrier_update=*/!orphaned,
            &tasks);
      }
      if (!tasks.empty()) {
        // Real replicas contacted: defer row removal until tasks complete.
        pending_release_tasks_[stream_id] = std::move(tasks);
        continue;
      }
      // No replica to contact (no consensus config, tablet unknown or
      // deleted): nothing to confirm. Fall through to row removal in this same
      // pass.
    }

    // Remove checkpoint rows, then the stream row (durable DELETING marker).
    // The ordering guarantee: checkpoint rows are only removed after every
    // RELEASE task completed (see pass A/B above), so any master crash after
    // this point has already delivered the RELEASE to every replica.
    //
    // Best-effort per row: on failure keep the stream row so a later pass
    // retries. RemoveCDCTabletCheckpoint uses DELETE_IGNORE, so it is safe
    // to call again even if the row was already removed in an earlier pass
    // (the in-memory map is not updated until the whole stream is cleaned up,
    // so a row that was removed in a prior partial pass is simply a no-op).
    bool all_rows_removed = true;
    for (const auto& tablet_id : ds.tablets) {
      Status s = sys_catalog_->RemoveCDCTabletCheckpoint(stream_id, tablet_id);
      if (!s.ok()) {
        all_rows_removed = false;
        KLOG_EVERY_N_SECS(WARNING, 60) << Substitute(
            "CDC reap: failed to remove checkpoint row for stream $0 tablet $1: $2",
            stream_id, tablet_id, s.ToString());
      }
    }

    // Only remove the stream row (the durable DELETING marker) once every
    // checkpoint row is gone. Removing it earlier would drop the marker that
    // drives the retry, so a lost RELEASE could never be re-sent.
    if (!all_rows_removed) {
      continue;
    }
    if (ds.row_present) {
      Status s = sys_catalog_->RemoveCDCStream(stream_id);
      if (!s.ok()) {
        KLOG_EVERY_N_SECS(WARNING, 60) << Substitute(
            "CDC reap: failed to remove stream row for stream $0: $1",
            stream_id, s.ToString());
        continue;
      }
    }
    pending_release_tasks_.erase(stream_id);
    {
      std::lock_guard lock(lock_);
      cdc_stream_map_.erase(stream_id);
      cdc_tablet_checkpoint_map_.erase(stream_id);
    }
  }
}

Status CatalogManager::FilterCDCTablesVisibleToUser(const string& user,
                                                    unordered_set<string>* table_ids,
                                                    unordered_set<string>* dropped_table_ids) {
  vector<scoped_refptr<TableInfo>> tables;
  {
    std::shared_lock<rw_spinlock> lock(lock_);
    for (auto it = table_ids->begin(); it != table_ids->end();) {
      scoped_refptr<TableInfo> table = FindPtrOrNull(table_ids_map_, *it);
      if (!table) {
        dropped_table_ids->insert(*it);
        it = table_ids->erase(it);
        continue;
      }
      tables.emplace_back(std::move(table));
      ++it;
    }
  }
  unordered_map<string, bool> is_owner_by_table_name;
  vector<pair<string, string>> names_and_ids;
  for (const auto& table : tables) {
    TableMetadataLock l(table.get(), LockMode::READ);
    if (l.data().is_deleted()) {
      dropped_table_ids->insert(table->id());
      table_ids->erase(table->id());
      continue;
    }
    EmplaceIfNotPresent(&is_owner_by_table_name, l.data().name(), l.data().owner() == user);
    names_and_ids.emplace_back(l.data().name(), table->id());
  }
  bool checked_table_names = false;
  RETURN_NOT_OK(authz_provider_->AuthorizeListTables(
      user, &is_owner_by_table_name, &checked_table_names));
  if (checked_table_names) {
    for (const auto& name_and_id : names_and_ids) {
      if (!ContainsKey(is_owner_by_table_name, name_and_id.first)) {
        table_ids->erase(name_and_id.second);
      }
    }
  }
  return Status::OK();
}

// static
bool CatalogManager::IsCDCStreamVisibleToUser(const SysCDCStreamEntryPB& stream,
                                              const string& user,
                                              const unordered_set<string>& visible_table_ids,
                                              const unordered_set<string>& dropped_table_ids) {
  const bool is_owner = stream.has_owner() && stream.owner() == user;
  return std::all_of(stream.table_ids().begin(), stream.table_ids().end(),
                     [&](const string& id) {
                       return ContainsKey(visible_table_ids, id) ||
                           (is_owner && ContainsKey(dropped_table_ids, id));
                     });
}

Status CatalogManager::ListCDCStreams(const ListCDCStreamsRequestPB* req,
                                      ListCDCStreamsResponsePB* resp,
                                      const optional<string>& user) {
  // A user other than the service user and the superusers sees only the
  // streams whose tables it may see the metadata of, as with ListTables.
  const bool is_trusted_user = !user || master_->IsServiceUserOrSuperUser(*user);
  unordered_set<string> visible_table_ids;
  unordered_set<string> dropped_table_ids;
  if (!is_trusted_user) {
    {
      std::shared_lock<rw_spinlock> lock(lock_);
      for (const auto& entry : cdc_stream_map_) {
        CDCStreamMetadataLock l(entry.second.get(), LockMode::READ);
        visible_table_ids.insert(l.data().pb.table_ids().begin(),
                                 l.data().pb.table_ids().end());
      }
    }
    RETURN_NOT_OK(FilterCDCTablesVisibleToUser(*user, &visible_table_ids, &dropped_table_ids));
  }

  std::shared_lock<rw_spinlock> lock(lock_);
  for (const auto& entry : cdc_stream_map_) {
    const auto& stream = entry.second;
    CDCStreamMetadataLock l(stream.get(), LockMode::READ);

    // A stream marked for deletion (two-phase delete) is logically gone; do not
    // surface it unless asked to. The reap pass removes it from the map.
    if (l.data().pb.state() != SysCDCStreamEntryPB::ACTIVE && !req->include_deleting()) {
      continue;
    }
    // A stream created after the tables were checked may reference a table
    // that was not checked: it is left out as well.
    if (!is_trusted_user &&
        !IsCDCStreamVisibleToUser(l.data().pb, *user, visible_table_ids, dropped_table_ids)) {
      continue;
    }

    if (req->has_table_id()) {
      bool found = false;
      for (const auto& tid : l.data().pb.table_ids()) {
        if (tid == req->table_id()) {
          found = true;
          break;
        }
      }
      if (!found) continue;
    }

    CDCStreamInfoPB* info = resp->add_streams();
    FillCDCStreamInfo(stream->id(), l.data().pb, info);
    // Assemble the response checkpoint map from this stream's per-tablet rows.
    // lock_ is held (shared) across these row READ locks, matching the stream
    // READ lock above; no writer takes a row lock while holding lock_.
    auto cit = cdc_tablet_checkpoint_map_.find(entry.first);
    if (cit != cdc_tablet_checkpoint_map_.end()) {
      for (const auto& t : cit->second) {
        CDCTabletCheckpointMetadataLock cl(t.second.get(), LockMode::READ);
        // See GetCDCStreamInfo() for why a tablet whose snapshot is active is
        // left out.
        if (cl.data().pb.has_op_index() && !cl.data().pb.snapshot_active()) {
          (*info->mutable_tablet_checkpoints())[t.first] = cl.data().pb.op_index();
        }
      }
    }
  }
  return Status::OK();
}

Status CatalogManager::GetCDCStreamInfo(const GetCDCStreamInfoRequestPB* req,
                                        GetCDCStreamInfoResponsePB* resp,
                                        const optional<string>& user) {
  const string& stream_id = req->stream_id();
  scoped_refptr<CDCStreamInfo> stream;
  // Snapshot the stream and its per-tablet checkpoint rows under lock_, then read
  // each row's metadata lock after releasing lock_ (consistent lock ordering).
  vector<scoped_refptr<CDCTabletCheckpointInfo>> checkpoints;
  // The tablet of each row, or null if the master does not know it.
  vector<scoped_refptr<TabletInfo>> tablets;

  {
    std::shared_lock<rw_spinlock> lock(lock_);
    auto it = cdc_stream_map_.find(stream_id);
    if (it == cdc_stream_map_.end()) {
      return Status::NotFound(Substitute("CDC stream $0 not found", stream_id));
    }
    stream = it->second;
    auto cit = cdc_tablet_checkpoint_map_.find(stream_id);
    if (cit != cdc_tablet_checkpoint_map_.end()) {
      for (const auto& t : cit->second) {
        checkpoints.emplace_back(t.second);
        tablets.emplace_back(FindPtrOrNull(tablet_map_, t.first));
      }
    }
  }

  // The tablet servers fetch the stream config as the service user. Any other
  // user, except a superuser, must be allowed to see the metadata of the
  // stream's tables, and is not given the snapshot resume keys: they hold
  // primary key values.
  const bool is_trusted_user = !user || master_->IsServiceUserOrSuperUser(*user);
  if (!is_trusted_user) {
    SysCDCStreamEntryPB stream_pb;
    {
      CDCStreamMetadataLock l(stream.get(), LockMode::READ);
      stream_pb = l.data().pb;
    }
    unordered_set<string> visible_table_ids(stream_pb.table_ids().begin(),
                                            stream_pb.table_ids().end());
    unordered_set<string> dropped_table_ids;
    RETURN_NOT_OK(SetupError(
        FilterCDCTablesVisibleToUser(*user, &visible_table_ids, &dropped_table_ids),
        resp, MasterErrorPB::UNKNOWN_ERROR));
    if (!IsCDCStreamVisibleToUser(stream_pb, *user, visible_table_ids, dropped_table_ids)) {
      return SetupError(Status::NotAuthorized("unauthorized action"),
                        resp, MasterErrorPB::NOT_AUTHORIZED);
    }
  }

  CDCStreamMetadataLock l(stream.get(), LockMode::READ);
  // A stream being torn down must not be served to consumers: its retention
  // barriers are being released and the WAL/history it points at may already be
  // gone, so any config we handed back would invite reads that cannot be
  // satisfied. Treat a non-ACTIVE stream as absent -- callers translate NotFound
  // into STREAM_NOT_FOUND, prompting a fresh snapshot rather than a doomed
  // resume. (Delete is two-phase: DELETING is durably persisted in phase 1 and
  // the reap removes the stream in phase 2; this guard is live.)
  if (l.data().pb.state() != SysCDCStreamEntryPB::ACTIVE && !req->include_deleting()) {
    return Status::NotFound(
        Substitute("CDC stream $0 is not active", stream_id));
  }
  CDCStreamInfoPB* info = resp->mutable_stream();
  FillCDCStreamInfo(stream->id(), l.data().pb, info);
  const int64_t expiry_micros = CDCStreamExpiryMicros(l.data().pb.ephemeral());
  resp->set_stream_expiry_ms(expiry_micros / 1000);
  const int64_t now_micros = GetCurrentTimeMicros();
  const int64_t leader_ready_micros =
      cdc_leader_ready_micros_.load(std::memory_order_acquire);
  const int64_t staleness_micros = FLAGS_cdc_max_staleness_ms > 0
      ? FLAGS_cdc_max_staleness_ms * 1000 : 0;
  // The predecessors of each tablet that has any, see tablet_predecessors.
  vector<std::pair<string, vector<string>>> predecessors;
  for (size_t i = 0; i < checkpoints.size(); ++i) {
    const auto& cp = checkpoints[i];
    {
      CDCTabletCheckpointMetadataLock cl(cp.get(), LockMode::READ);
      const auto& ids = cl.data().pb.predecessor_tablet_ids();
      if (!ids.empty()) {
        predecessors.emplace_back(cp->tablet_id(), vector<string>(ids.begin(), ids.end()));
      }
    }
    if (FillCDCDroppedTablet(tablets[i].get(), *cp.get(), info)) {
      continue;
    }
    CDCTabletCheckpointMetadataLock cl(cp.get(), LockMode::READ);
    const auto& cpb = cl.data().pb;
    if (req->include_tablet_status()) {
      const CDCCheckpointHealth health = GetCDCCheckpointHealth(
          cpb, *cp.get(), now_micros, leader_ready_micros, expiry_micros, staleness_micros);
      CDCTabletStatusPB* status = info->add_tablet_status();
      status->set_tablet_id(cp->tablet_id());
      if (cpb.has_op_index()) {
        status->set_op_index(cpb.op_index());
      }
      status->set_last_active_time_micros(cpb.last_active_time_micros());
      status->set_last_checkpoint_advance_time_micros(
          cpb.last_checkpoint_advance_time_micros());
      status->set_expired(health.expired);
      status->set_stale(health.stale);
      status->set_snapshot_active(cpb.snapshot_active());
    }
    // Only tablets with a durable checkpoint appear in the response map (a row
    // that carries activity but no checkpoint yet has op_index unset). While a
    // tablet's snapshot is active, op_index holds the point the WAL is streamed
    // from once the snapshot completes: a consumer that resumed streaming from
    // it would skip the rest of the snapshot, so the tablet is reported only by
    // its snapshot cursor.
    if (cpb.has_op_index() && !cpb.snapshot_active()) {
      (*info->mutable_tablet_checkpoints())[cp->tablet_id()] = cpb.op_index();
      if (cpb.registered_by_partition_add() && cpb.op_index() == 0) {
        info->add_tablets_added_after_creation(cp->tablet_id());
      }
    }
    // Surface the durable snapshot cursor for tablets with an active snapshot so
    // a newly elected leader can resume the scan (cold-resume path in
    // CDCServiceImpl::ReadSnapshot).
    if (cpb.snapshot_active() && cpb.has_snapshot_snap_ts()) {
      CDCTabletSnapshotCursorPB* cur = info->add_tablet_snapshot_cursors();
      cur->set_tablet_id(cp->tablet_id());
      cur->set_snapshot_snap_ts(cpb.snapshot_snap_ts());
      if (is_trusted_user) {
        cur->set_snapshot_resume_key(cpb.snapshot_resume_key());
      }
      cur->set_snapshot_active(true);
      // During the snapshot phase op_index stores streaming_start_op_index.
      if (cpb.has_op_index()) {
        cur->set_streaming_start_op_index(cpb.op_index());
      }
    }
  }
  // A predecessor is listed only while the stream has not acknowledged its
  // drop, see CDCTabletPredecessorsPB.
  const bool initial_only =
      l.data().pb.config().snapshot_mode() == CDCStreamConfigPB::INITIAL_ONLY;
  unordered_set<string> pending_drops;
  for (const auto& d : info->dropped_tablets()) {
    if (d.state() == CDCStreamDroppedTabletPB::RETAINED ||
        (d.state() == CDCStreamDroppedTabletPB::TAIL_LOST && !initial_only)) {
      pending_drops.insert(d.tablet_id());
    }
  }
  for (const auto& [tablet_id, ids] : predecessors) {
    CDCTabletPredecessorsPB* p = nullptr;
    for (const auto& id : ids) {
      if (!ContainsKey(pending_drops, id)) {
        continue;
      }
      if (!p) {
        p = info->add_tablet_predecessors();
        p->set_tablet_id(tablet_id);
      }
      p->add_predecessor_tablet_ids(id);
    }
  }
  return Status::OK();
}

Status CatalogManager::AcknowledgeCDCTailLost(const AcknowledgeCDCTailLostRequestPB* req,
                                              AcknowledgeCDCTailLostResponsePB* resp,
                                              const optional<string>& user) {
  const string& stream_id = req->stream_id();
  const string& tablet_id = req->tablet_id();
  scoped_refptr<CDCStreamInfo> stream;
  scoped_refptr<CDCTabletCheckpointInfo> row;
  {
    std::shared_lock<rw_spinlock> lock(lock_);
    stream = FindPtrOrNull(cdc_stream_map_, stream_id);
    const auto* rows = FindOrNull(cdc_tablet_checkpoint_map_, stream_id);
    if (rows) {
      row = FindPtrOrNull(*rows, tablet_id);
    }
  }
  if (!stream) {
    return Status::NotFound(Substitute("CDC stream $0 not found", stream_id));
  }
  if (user && !master_->IsServiceUserOrSuperUser(*user)) {
    // As for reading the stream: SELECT on every column of its tables.
    vector<string> table_ids;
    {
      CDCStreamMetadataLock l(stream.get(), LockMode::READ);
      table_ids.assign(l.data().pb.table_ids().begin(), l.data().pb.table_ids().end());
    }
    for (const auto& table_id : table_ids) {
      scoped_refptr<TableInfo> table;
      {
        std::shared_lock<rw_spinlock> lock(lock_);
        table = FindPtrOrNull(table_ids_map_, table_id);
      }
      if (!table) {
        return Status::NotFound(Substitute("CDC stream $0 is not active", stream_id));
      }
      TableMetadataLock tl(table.get(), LockMode::READ);
      if (tl.data().is_deleted()) {
        return Status::NotFound(Substitute("CDC stream $0 is not active", stream_id));
      }
      TablePrivilegePB privilege;
      privilege.set_table_id(table_id);
      RETURN_NOT_OK(SetupError(
          authz_provider_->FillTablePrivilegePB(tl.data().name(), *user,
                                                *user == tl.data().owner(),
                                                tl.data().pb.schema(), &privilege),
          resp, MasterErrorPB::NOT_AUTHORIZED));
      if (!privilege.scan_privilege()) {
        return SetupError(
            Status::NotAuthorized("not authorized to SELECT all columns of the table"),
            resp, MasterErrorPB::NOT_AUTHORIZED);
      }
    }
  }
  // Held across the write, so that the stream cannot become DELETING meanwhile
  // and have its rows reaped before this one is written (see
  // WriteCDCCheckpointUpdates()).
  CDCStreamMetadataLock l(stream.get(), LockMode::READ);
  if (l.data().pb.state() != SysCDCStreamEntryPB::ACTIVE) {
    return Status::NotFound(Substitute("CDC stream $0 is not active", stream_id));
  }
  if (!row) {
    // Acknowledged before, and the row is gone.
    return Status::OK();
  }
  CDCTabletCheckpointMetadataLock rl(row.get(), LockMode::WRITE);
  auto* pb = &rl.mutable_data()->pb;
  if (pb->dropped_tablet_drained() || pb->dropped_tablet_tail_lost_acknowledged()) {
    return Status::OK();
  }
  if (!pb->dropped_tablet_tail_lost()) {
    return Status::IllegalState(Substitute(
        "CDC stream $0 did not lose the changes of tablet $1 (or the leader master did "
        "not record it yet)", stream_id, tablet_id));
  }
  pb->set_dropped_tablet_tail_lost_acknowledged(true);
  RETURN_NOT_OK(sys_catalog_->WriteCDCTabletCheckpoint(stream_id, tablet_id, *pb));
  rl.Commit();
  LOG_WITH_PREFIX(INFO) << Substitute(
      "the consumer of CDC stream $0 applied the drop of tablet $1, whose changes it "
      "lost", stream_id, tablet_id);
  return Status::OK();
}

bool CatalogManager::FillCDCDroppedTablet(const TabletInfo* tablet,
                                          const CDCTabletCheckpointInfo& row,
                                          CDCStreamInfoPB* info) {
  CDCStreamDroppedTabletPB dropped;
  bool drained;
  bool tail_lost;
  {
    CDCTabletCheckpointMetadataLock l(&row, LockMode::READ);
    const auto& pb = l.data().pb;
    drained = pb.dropped_tablet_drained();
    tail_lost = pb.dropped_tablet_tail_lost();
    if (tail_lost && pb.dropped_tablet_tail_lost_acknowledged()) {
      // The stream is done with the tablet: it is not one of the stream's.
      return true;
    }
    if (pb.has_op_index()) {
      dropped.set_op_index(pb.op_index());
    }
    if (pb.has_dropped_tablet_partition()) {
      *dropped.mutable_partition() = pb.dropped_tablet_partition();
      dropped.set_partition_description(pb.dropped_tablet_partition_description());
    }
  }
  if (!tablet && !tail_lost) {
    return false;
  }
  vector<consensus::RaftPeerPB> peers;
  if (tablet) {
    {
      // Most rows are of live tablets: check without the table's lock first.
      TabletMetadataLock tablet_lock(tablet, LockMode::READ);
      if (tablet_lock.data().pb.state() != SysTabletsEntryPB::DELETED && !tail_lost) {
        return false;
      }
    }
    TableMetadataLock table_lock(tablet->table().get(), LockMode::READ);
    TabletMetadataLock tablet_lock(tablet, LockMode::READ);
    const auto& tablet_pb = tablet_lock.data().pb;
    if (tablet_pb.state() != SysTabletsEntryPB::DELETED && !tail_lost) {
      return false;
    }
    if (!dropped.has_partition()) {
      *dropped.mutable_partition() = tablet_pb.partition();
      dropped.set_partition_description(
          CDCPartitionDescription(table_lock.data().pb, tablet_pb.partition()));
    }
    if (tablet_pb.has_consensus_state()) {
      const auto& config_peers = tablet_pb.consensus_state().committed_config().peers();
      peers.assign(config_peers.begin(), config_peers.end());
    }
  }
  dropped.set_tablet_id(row.tablet_id());
  if (drained) {
    dropped.set_state(CDCStreamDroppedTabletPB::DRAINED);
  } else if (!tail_lost && IsCDCRetainedDroppedTablet(row.tablet_id())) {
    dropped.set_state(CDCStreamDroppedTabletPB::RETAINED);
  } else {
    dropped.set_state(CDCStreamDroppedTabletPB::TAIL_LOST);
  }
  if (dropped.state() == CDCStreamDroppedTabletPB::RETAINED) {
    // The leader of the tablet is not tracked once it is dropped: give every
    // replica, at the address its tablet server registered with if known.
    for (const auto& peer : peers) {
      shared_ptr<TSDescriptor> ts_desc;
      TSInfoPB ts_info;
      if (master_->ts_manager()->LookupTSByUUID(peer.permanent_uuid(), &ts_desc)) {
        ts_desc->GetTSInfoPB(&ts_info, /*use_external_addr=*/false);
      }
      if (ts_info.rpc_addresses_size() > 0) {
        *dropped.add_replicas() = ts_info.rpc_addresses(0);
      } else if (peer.has_last_known_addr()) {
        *dropped.add_replicas() = peer.last_known_addr();
      }
    }
  }
  *info->add_dropped_tablets() = std::move(dropped);
  return true;
}

namespace {

// Applies one checkpoint or activity report 'req' to the checkpoint row 'pb' of
// 'info', which the caller holds locked for writing. 'now_micros' is the time
// of the report.
void ApplyCDCCheckpointUpdate(const UpdateCDCCheckpointRequestPB& req,
                              int64_t now_micros,
                              CDCTabletCheckpointInfo* info,
                              SysCDCTabletCheckpointEntryPB* pb) {
  // Always stamp the row's identity (also initializes a freshly-created object).
  pb->set_stream_id(req.stream_id());
  pb->set_tablet_id(req.tablet_id());
  // Whether this report shows forward progress for the max-staleness guard.
  bool progress = false;
  // A lightweight activity heartbeat only refreshes the last-active time; it must
  // not touch the durable checkpoint or history floor.
  if (!req.refresh_active_time_only()) {
    // A consumer checkpoint (one without a snapshot cursor) at or past the
    // streaming start point of an active snapshot, which the stored op_index
    // is at or above, comes from a consumer that got the snapshot's last page
    // and streams the WAL: the snapshot is complete. The tablet server that
    // served that page reports the completion with the cursor, but it may no
    // longer be the leader. A checkpoint of 0 is not such a report, even if
    // the streaming start point is 0: it is the position of a consumer that
    // has not streamed yet.
    if (!req.has_snapshot_snap_ts() && pb->snapshot_active() && pb->has_op_index() &&
        req.op_index() > 0 && req.op_index() >= pb->op_index()) {
      pb->set_snapshot_active(false);
      progress = true;
    }
    // A checkpoint whose op_index strictly exceeds the stored one is forward
    // progress. Re-sending the same (or a lower) index -- as a consumer that
    // polls but never advances does -- is not, so the max-staleness guard can
    // fire. A tablet with no prior checkpoint (op_index unset) counts as an
    // advance (the first progress).
    //
    // Persist the checkpoint monotonically (keep max(existing, op_index)). A
    // new leader whose local WAL anchor lags could otherwise report a lower
    // op_index; storing it would move the durable checkpoint backward and make
    // RunCDCStreamMaintenance fan out a lower min_retained_op_index, retaining
    // more WAL than needed (safe but wasteful and confusing). Only ever advance.
    if (!pb->has_op_index() || req.op_index() > pb->op_index()) {
      pb->set_op_index(req.op_index());
      progress = true;
    }
    if (req.has_history_safe_time_micros()) {
      pb->set_history_safe_time_micros(req.history_safe_time_micros());
    }
    if (req.dropped_tablet_drained()) {
      pb->set_dropped_tablet_drained(true);
    }
    // Durable snapshot-progress cursor (resumable snapshot bootstrap). Applied
    // under a generation/monotonicity rule so neither a lagging new leader nor a
    // stale write from an abandoned snapshot generation can corrupt the cursor.
    // HybridTime is strictly increasing, so snapshot_snap_ts orders generations;
    // within a generation the encoded PK is lexicographically increasing (as
    // op_index is kept monotonic above).
    //
    // During a snapshot op_index stays at the streaming start, so a cursor that
    // moves forward is what counts as progress for the max-staleness guard; a
    // re-sent cursor is not.
    if (req.has_snapshot_snap_ts()) {
      const uint64_t in_ts = req.snapshot_snap_ts();
      const uint64_t cur_ts = pb->snapshot_snap_ts();  // 0 when unset
      if (!pb->has_snapshot_snap_ts() || in_ts > cur_ts) {
        // A new (strictly later) snapshot generation: replace wholesale. This is
        // the establish of a fresh snapshot, including a legitimate re-snapshot
        // after a genuine loss (which takes a later snap_ts).
        pb->set_snapshot_snap_ts(in_ts);
        pb->set_snapshot_resume_key(req.snapshot_resume_key());
        pb->set_snapshot_active(req.snapshot_active());
        progress = true;
      } else if (in_ts == cur_ts) {
        // Same generation: advance the cursor forward only. A lagging new leader
        // that re-persists an earlier page must not move it backward.
        if (req.snapshot_resume_key() > pb->snapshot_resume_key()) {
          pb->set_snapshot_resume_key(req.snapshot_resume_key());
          progress = true;
        }
        // Within a generation the snapshot only ever goes from active to done:
        // a delayed page write landing after the completion write must not
        // re-activate it (a completed snapshot would be offered for resume).
        if (pb->snapshot_active() && !req.snapshot_active()) {
          pb->set_snapshot_active(false);
          progress = true;
        }
      }
      // in_ts < cur_ts: a stale write from an older, abandoned generation. Ignore.
    }
  }
  // A consumer whose checkpoint is at or past the tablet's committed index has
  // nothing left to read. An idle tablet cannot advance its checkpoint, so
  // count such a report as progress too.
  if (req.has_up_to_op_index() && pb->has_op_index() &&
      pb->op_index() >= req.up_to_op_index()) {
    progress = true;
  }
  if (progress) {
    pb->set_last_checkpoint_advance_time_micros(now_micros);
    // Record the advance attempt in memory BEFORE the sys-catalog write.
    // If the durable write fails (e.g. transient sys-catalog error), this lets
    // RunCDCStreamMaintenance distinguish "consumer is advancing but cannot
    // persist" (barrier must be held) from "consumer is genuinely stuck"
    // (barrier may be released). Not durable; it resets to 0 on master restart,
    // where cdc_leader_ready_micros_ provides the equivalent grace.
    info->last_checkpoint_advance_attempt_micros_.store(now_micros,
                                                        std::memory_order_relaxed);
  }
  // Any checkpoint or activity report refreshes the tablet's last-active time so
  // the retention barrier is held for a live consumer.
  pb->set_last_active_time_micros(now_micros);
}

} // anonymous namespace

Status CatalogManager::ValidateCDCCheckpointUpdate(const UpdateCDCCheckpointRequestPB& req) {
  // A negative index would make the tablet's barrier a release.
  if (!req.refresh_active_time_only() && req.op_index() < 0) {
    return Status::InvalidArgument(Substitute(
        "CDC checkpoint of stream $0 tablet $1 has a negative op index $2",
        req.stream_id(), req.tablet_id(), req.op_index()));
  }
  scoped_refptr<CDCStreamInfo> stream;
  scoped_refptr<TabletInfo> tablet;
  {
    std::shared_lock<rw_spinlock> lock(lock_);
    stream = FindPtrOrNull(cdc_stream_map_, req.stream_id());
    tablet = FindPtrOrNull(tablet_map_, req.tablet_id());
  }
  if (!stream) {
    return Status::OK();  // the write skips it
  }
  CDCStreamMetadataLock l(stream.get(), LockMode::READ);
  if (l.data().pb.state() != SysCDCStreamEntryPB::ACTIVE) {
    return Status::OK();  // the write skips it
  }
  // A row for a tablet of another table would set or release that tablet's
  // barrier.
  const auto& table_ids = l.data().pb.table_ids();
  if (!tablet || std::find(table_ids.begin(), table_ids.end(), tablet->table()->id()) ==
                     table_ids.end()) {
    return Status::InvalidArgument(Substitute(
        "tablet $0 is not a tablet of CDC stream $1", req.tablet_id(), req.stream_id()));
  }
  // A late report for a dropped tablet that is not kept any more would bring
  // back a row that was removed, which would then record a loss that the
  // stream did not have. A dropped tablet is added to the kept set before it
  // is marked DELETED, so the set is checked after the state.
  bool deleted;
  {
    TabletMetadataLock tl(tablet.get(), LockMode::READ);
    deleted = tl.data().pb.state() == SysTabletsEntryPB::DELETED;
  }
  if (deleted && !IsCDCRetainedDroppedTablet(tablet->id())) {
    return Status::NotFound(Substitute(
        "tablet $0 of CDC stream $1 was dropped and is not kept for CDC any more",
        req.tablet_id(), req.stream_id()));
  }
  return Status::OK();
}

Status CatalogManager::UpdateCDCCheckpoint(const UpdateCDCCheckpointRequestPB* req,
                                           UpdateCDCCheckpointResponsePB* /*resp*/) {
  RETURN_NOT_OK(ValidateCDCCheckpointUpdate(*req));
  int num_skipped = 0;
  RETURN_NOT_OK(WriteCDCCheckpointUpdates({ req }, &num_skipped));
  if (num_skipped > 0) {
    return Status::NotFound(Substitute("CDC stream $0 not found", req->stream_id()));
  }
  return Status::OK();
}

Status CatalogManager::UpdateCDCCheckpoints(const UpdateCDCCheckpointsRequestPB& req) {
  vector<const UpdateCDCCheckpointRequestPB*> updates;
  updates.reserve(req.updates_size());
  for (const auto& u : req.updates()) {
    Status s = ValidateCDCCheckpointUpdate(u);
    if (PREDICT_FALSE(!s.ok())) {
      KLOG_EVERY_N_SECS(WARNING, 60) << "CDC: rejected checkpoint update: " << s.ToString();
      continue;
    }
    updates.push_back(&u);
  }
  int num_skipped = 0;
  RETURN_NOT_OK(WriteCDCCheckpointUpdates(updates, &num_skipped));
  if (num_skipped > 0) {
    VLOG(1) << Substitute("CDC: skipped $0 of $1 checkpoint updates for streams "
                          "that are not active", num_skipped, updates.size());
  }
  return Status::OK();
}

Status CatalogManager::WriteCDCCheckpointUpdates(
    const vector<const UpdateCDCCheckpointRequestPB*>& updates,
    int* num_skipped) {
  *num_skipped = 0;
  // The updates grouped by row, in (stream, tablet) order. Every writer locks
  // rows in this order, so two concurrent batches cannot deadlock.
  std::map<std::pair<string, string>, vector<const UpdateCDCCheckpointRequestPB*>>
      updates_by_row;
  for (const auto* u : updates) {
    updates_by_row[{ u->stream_id(), u->tablet_id() }].push_back(u);
  }

  // Confirm each stream exists and is ACTIVE, and locate any existing
  // per-(stream, tablet) checkpoint rows in one shared-lock pass. Each tablet
  // keeps an independent row and lock, so a checkpoint does not rewrite the
  // whole stream proto. A stream that is not ACTIVE is treated as absent, as in
  // GetCDCStreamInfo: a DELETING stream is being reaped, and a row written now
  // could land after the reap removed the stream's rows and outlive it.
  const auto is_active = [](const scoped_refptr<CDCStreamInfo>& s) {
    CDCStreamMetadataLock l(s.get(), LockMode::READ);
    return l.data().pb.state() == SysCDCStreamEntryPB::ACTIVE;
  };
  std::map<string, scoped_refptr<CDCStreamInfo>> streams;
  struct Row {
    scoped_refptr<CDCTabletCheckpointInfo> info;
    const vector<const UpdateCDCCheckpointRequestPB*>* updates;
  };
  vector<Row> rows;
  rows.reserve(updates_by_row.size());
  bool missing_rows = false;
  {
    std::shared_lock<rw_spinlock> lock(lock_);
    for (const auto& e : updates_by_row) {
      const string& stream_id = e.first.first;
      auto stream_it = streams.find(stream_id);
      if (stream_it == streams.end()) {
        scoped_refptr<CDCStreamInfo> stream = FindPtrOrNull(cdc_stream_map_, stream_id);
        stream_it = streams.emplace(stream_id,
                                    stream && is_active(stream) ? stream : nullptr).first;
      }
      if (!stream_it->second) {
        *num_skipped += e.second.size();
        continue;
      }
      scoped_refptr<CDCTabletCheckpointInfo> info;
      auto sit = cdc_tablet_checkpoint_map_.find(stream_id);
      if (sit != cdc_tablet_checkpoint_map_.end()) {
        info = FindPtrOrNull(sit->second, e.first.second);
      }
      missing_rows |= !info;
      rows.push_back({ std::move(info), &e.second });
    }
  }
  // First checkpoint (or heartbeat) for a tablet: create the canonical row
  // object under a brief write lock. Double-checked because the shared lock was
  // dropped, so a concurrent create for the same tablet resolves to one object.
  if (missing_rows) {
    std::lock_guard lock(lock_);
    auto it = rows.begin();
    while (it != rows.end()) {
      if (it->info) {
        ++it;
        continue;
      }
      const auto* first = it->updates->front();
      const string& stream_id = first->stream_id();
      const auto& stream = streams[stream_id];
      if (!ContainsKey(cdc_stream_map_, stream_id) || !is_active(stream)) {
        *num_skipped += it->updates->size();
        it = rows.erase(it);
        continue;
      }
      auto& tablets = cdc_tablet_checkpoint_map_[stream_id];
      it->info = FindPtrOrNull(tablets, first->tablet_id());
      if (!it->info) {
        it->info = new CDCTabletCheckpointInfo(stream_id, first->tablet_id());
        tablets[first->tablet_id()] = it->info;
      }
      ++it;
    }
  }

  // Hold each stream's READ lock across the writes: DeleteCDCStream cannot
  // commit DELETING until they are done, so once a stream is DELETING no later
  // checkpoint can write a row behind the reap. lock_ is not held here, which
  // keeps the lock_ -> stream lock order used elsewhere. Streams are locked in
  // id order, before any row.
  vector<CDCStreamMetadataLock> stream_locks;
  stream_locks.reserve(streams.size());
  std::unordered_set<string> inactive_streams;
  for (const auto& e : streams) {
    if (!e.second) {
      continue;
    }
    stream_locks.emplace_back(e.second.get(), LockMode::READ);
    if (stream_locks.back().data().pb.state() != SysCDCStreamEntryPB::ACTIVE) {
      inactive_streams.insert(e.first);
    }
  }

  const int64_t now_micros = GetCurrentTimeMicros();
  vector<CDCTabletCheckpointMetadataLock> row_locks;
  row_locks.reserve(rows.size());
  vector<SysCDCTabletCheckpointEntryPB> pbs;
  pbs.reserve(rows.size());
  for (const auto& row : rows) {
    if (ContainsKey(inactive_streams, row.info->stream_id())) {
      *num_skipped += row.updates->size();
      continue;
    }
    // Record the report in memory before the sys-catalog write below, so a
    // consumer that keeps reporting is not expired while the durable write of
    // last_active_time_micros fails (see last_active_attempt_micros_).
    row.info->last_active_attempt_micros_.store(now_micros, std::memory_order_relaxed);
    row_locks.emplace_back(row.info.get(), LockMode::WRITE);
    auto* pb = &row_locks.back().mutable_data()->pb;
    for (const auto* u : *row.updates) {
      ApplyCDCCheckpointUpdate(*u, now_micros, row.info.get(), pb);
    }
    pbs.push_back(*pb);
  }

  // Write the rows in chunks. A failed chunk leaves its rows and all later
  // ones uncommitted (the locks abort their changes); earlier chunks are
  // durable and committed.
  for (size_t begin = 0; begin < pbs.size(); begin += kCDCCheckpointRowsPerWrite) {
    const size_t end = std::min(begin + kCDCCheckpointRowsPerWrite, pbs.size());
    const vector<SysCDCTabletCheckpointEntryPB> chunk(pbs.begin() + begin,
                                                      pbs.begin() + end);
    RETURN_NOT_OK(sys_catalog_->WriteCDCTabletCheckpoints(chunk));
    for (size_t i = begin; i < end; ++i) {
      row_locks[i].Commit();
    }
  }
  return Status::OK();
}

void CatalogManager::set_last_checkpoint_advance_attempt_micros_for_tests(
    const string& stream_id, const string& tablet_id, int64_t v) {
  std::shared_lock<rw_spinlock> lock(lock_);
  auto sit = cdc_tablet_checkpoint_map_.find(stream_id);
  if (sit == cdc_tablet_checkpoint_map_.end()) return;
  auto it = sit->second.find(tablet_id);
  if (it == sit->second.end()) return;
  it->second->last_checkpoint_advance_attempt_micros_.store(v, std::memory_order_relaxed);
}

bool CatalogManager::GetCDCBarrierReplicas(const string& tablet_id,
                                           scoped_refptr<TabletInfo>* tablet,
                                           vector<string>* replica_uuids) {
  {
    std::shared_lock<rw_spinlock> lock(lock_);
    *tablet = FindPtrOrNull(tablet_map_, tablet_id);
  }
  if (!*tablet) {
    return false;
  }
  TabletMetadataLock l(tablet->get(), LockMode::READ);
  // A deleted (dropped or replaced) tablet's replicas are being deleted along
  // with their WAL and barrier, so there is nothing to set or release, unless
  // the tablet is kept for CDC.
  if ((l.data().is_deleted() && !IsCDCRetainedDroppedTablet(tablet_id)) ||
      !l.data().pb.has_consensus_state()) {
    return false;
  }
  replica_uuids->clear();
  for (const auto& peer : l.data().pb.consensus_state().committed_config().peers()) {
    replica_uuids->emplace_back(peer.permanent_uuid());
  }
  return true;
}

void CatalogManager::SendCDCRetentionBarrierToAllReplicas(
    const string& tablet_id,
    int64_t min_retained_op_index,
    uint64_t history_safe_time_micros,
    int64_t barrier_seq,
    const string& release_consumer_stream_id,
    bool skip_barrier_update,
    vector<scoped_refptr<MonitoredTask>>* out_tasks,
    bool tablet_dropped) {
  if (!skip_barrier_update) {
    // This update replaces the barrier the last maintenance pass sent, so the
    // next pass must send its barrier to every replica again. The finished
    // tasks of the forgotten state are freed after the spinlock.
    decltype(cdc_barrier_replica_state_)::node_type forgotten;
    std::lock_guard l(cdc_barrier_replica_state_lock_);
    forgotten = cdc_barrier_replica_state_.extract(tablet_id);
  }
  scoped_refptr<TabletInfo> tablet;
  vector<string> replica_uuids;
  if (!GetCDCBarrierReplicas(tablet_id, &tablet, &replica_uuids)) {
    return;
  }
  for (const auto& uuid : replica_uuids) {
    scoped_refptr<AsyncUpdateCDCRetentionBarrier> task =
        new AsyncUpdateCDCRetentionBarrier(
            master_, uuid, tablet->table().get(),
            tablet_id, min_retained_op_index, history_safe_time_micros,
            barrier_seq, release_consumer_stream_id, skip_barrier_update, tablet_dropped);
    tablet->table()->AddTask(tablet_id, task);
    WARN_NOT_OK(task->Run(), Substitute(
        "Failed to send UpdateCDCRetentionBarrier for tablet $0", tablet_id));
    if (out_tasks) {
      out_tasks->push_back(task);
    }
  }
}

void CatalogManager::SetCDCBarrierOnReplicas(const string& tablet_id,
                                             int64_t min_retained_op_index,
                                             uint64_t history_safe_time_micros,
                                             int64_t barrier_seq,
                                             bool tablet_dropped) {
  scoped_refptr<TabletInfo> tablet;
  vector<string> replica_uuids;
  if (!GetCDCBarrierReplicas(tablet_id, &tablet, &replica_uuids)) {
    return;
  }
  // The instance sequence number of a tablet server changes when it restarts,
  // which drops the in-memory part of the barrier.
  vector<int64_t> ts_seqnos;
  ts_seqnos.reserve(replica_uuids.size());
  for (const auto& uuid : replica_uuids) {
    shared_ptr<TSDescriptor> ts_desc;
    ts_seqnos.push_back(master_->ts_manager()->LookupTSByUUID(uuid, &ts_desc)
                            ? ts_desc->latest_seqno() : -1);
  }
  const MonoTime now = MonoTime::Now();
  const MonoDelta refresh_interval =
      MonoDelta::FromMilliseconds(FLAGS_cdc_barrier_refresh_interval_ms);
  // The replicas to send the barrier to, and the finished tasks to free once
  // the spinlock is released.
  vector<size_t> send_to;
  vector<scoped_refptr<MonitoredTask>> finished;
  {
    std::lock_guard l(cdc_barrier_replica_state_lock_);
    auto& replicas = cdc_barrier_replica_state_[tablet_id];
    // Forget the replicas that left the config.
    for (auto it = replicas.begin(); it != replicas.end();) {
      if (std::find(replica_uuids.begin(), replica_uuids.end(), it->first) ==
          replica_uuids.end()) {
        finished.emplace_back(std::move(it->second.task));
        it = replicas.erase(it);
      } else {
        ++it;
      }
    }
    for (size_t i = 0; i < replica_uuids.size(); ++i) {
      auto* st = FindOrNull(replicas, replica_uuids[i]);
      if (!st) {
        send_to.push_back(i);
        continue;
      }
      if (st->task) {
        const CDCReleaseState state = GetCDCReleaseState(st->task);
        if (state == CDCReleaseState::kInFlight) {
          // Still trying to deliver an earlier barrier. The replica's sequence
          // gate orders it against this pass's barrier, which is sent once the
          // earlier task ends.
          continue;
        }
        st->delivered = state == CDCReleaseState::kDelivered;
        finished.emplace_back(std::move(st->task));
      }
      if (st->delivered &&
          st->min_retained_op_index == min_retained_op_index &&
          st->history_safe_time_micros == history_safe_time_micros &&
          st->tablet_dropped == tablet_dropped &&
          st->ts_instance_seqno == ts_seqnos[i] &&
          now - st->sent_time < refresh_interval) {
        continue;
      }
      send_to.push_back(i);
    }
  }
  finished.clear();
  if (send_to.empty()) {
    return;
  }

  vector<scoped_refptr<AsyncUpdateCDCRetentionBarrier>> tasks;
  tasks.reserve(send_to.size());
  for (size_t i : send_to) {
    tasks.emplace_back(new AsyncUpdateCDCRetentionBarrier(
        master_, replica_uuids[i], tablet->table().get(), tablet_id,
        min_retained_op_index, history_safe_time_micros, barrier_seq,
        /*release_consumer_stream_id=*/"", /*skip_barrier_update=*/false, tablet_dropped));
  }
  {
    std::lock_guard l(cdc_barrier_replica_state_lock_);
    auto& replicas = cdc_barrier_replica_state_[tablet_id];
    for (size_t j = 0; j < send_to.size(); ++j) {
      const size_t i = send_to[j];
      replicas[replica_uuids[i]] = { tasks[j], /*delivered=*/false, min_retained_op_index,
                                     history_safe_time_micros, tablet_dropped, ts_seqnos[i],
                                     now };
    }
  }
  for (const auto& task : tasks) {
    tablet->table()->AddTask(tablet_id, task);
    WARN_NOT_OK(task->Run(), Substitute(
        "Failed to send UpdateCDCRetentionBarrier for tablet $0", tablet_id));
  }
}

int CatalogManager::NumFinishedCDCBarrierTasksHeldForTests(const string& tablet_id) {
  std::lock_guard l(cdc_barrier_replica_state_lock_);
  const auto* replicas = FindOrNull(cdc_barrier_replica_state_, tablet_id);
  if (!replicas) {
    return 0;
  }
  int n = 0;
  for (const auto& e : *replicas) {
    if (e.second.task && GetCDCReleaseState(e.second.task) != CDCReleaseState::kInFlight) {
      ++n;
    }
  }
  return n;
}

void CatalogManager::GetActiveCDCRowsOfTablet(
    const string& tablet_id, vector<scoped_refptr<CDCTabletCheckpointInfo>>* rows,
    bool streaming_only) {
  rows->clear();
  std::shared_lock<rw_spinlock> lock(lock_);
  for (const auto& e : cdc_tablet_checkpoint_map_) {
    const auto* row = FindOrNull(e.second, tablet_id);
    const auto* stream = FindOrNull(cdc_stream_map_, e.first);
    if (!row || !stream) {
      continue;
    }
    CDCStreamMetadataLock l(stream->get(), LockMode::READ);
    if (l.data().pb.state() == SysCDCStreamEntryPB::ACTIVE &&
        (!streaming_only ||
         l.data().pb.config().snapshot_mode() != CDCStreamConfigPB::INITIAL_ONLY)) {
      rows->emplace_back(*row);
    }
  }
}

bool CatalogManager::RetainDroppedTabletForCDC(const string& tablet_id) {
  if (FLAGS_cdc_dropped_tablet_retention_secs == 0) {
    return false;
  }
  // A stream whose output is a snapshot only does not read the WAL.
  vector<scoped_refptr<CDCTabletCheckpointInfo>> rows;
  GetActiveCDCRowsOfTablet(tablet_id, &rows, /*streaming_only=*/true);
  bool needed = false;
  for (const auto& row : rows) {
    CDCTabletCheckpointMetadataLock l(row.get(), LockMode::READ);
    const auto& pb = l.data().pb;
    needed |= !pb.dropped_tablet_drained() && !pb.dropped_tablet_tail_lost();
  }
  if (!needed) {
    return false;
  }
  {
    std::lock_guard l(cdc_retained_dropped_tablets_lock_);
    cdc_retained_dropped_tablets_.insert(tablet_id);
  }
  LOG_WITH_PREFIX(INFO) << Substitute(
      "keeping tablet $0 of a dropped range partition for at most $1 s for CDC "
      "streams to read the rest of its changes", tablet_id,
      FLAGS_cdc_dropped_tablet_retention_secs);
  return true;
}

void CatalogManager::SendCDCDroppedTabletFence(const string& tablet_id) {
  // The replicas reject writes from now on. The barrier of each maintenance
  // pass tells them again.
  SendCDCRetentionBarrierToAllReplicas(tablet_id, /*min_retained_op_index=*/-1,
                                       /*history_safe_time_micros=*/0, /*barrier_seq=*/0,
                                       /*release_consumer_stream_id=*/"",
                                       /*skip_barrier_update=*/true, /*out_tasks=*/nullptr,
                                       /*tablet_dropped=*/true);
}

bool CatalogManager::IsCDCRetainedDroppedTablet(const string& tablet_id) const {
  std::lock_guard l(cdc_retained_dropped_tablets_lock_);
  return ContainsKey(cdc_retained_dropped_tablets_, tablet_id);
}

void CatalogManager::RebuildCDCRetainedDroppedTablets() {
  // Collect the rows of the active streams that read the WAL, and their
  // tablets, under lock_; read them under their own locks after.
  vector<std::pair<scoped_refptr<TabletInfo>, scoped_refptr<CDCTabletCheckpointInfo>>> rows;
  {
    std::shared_lock<rw_spinlock> lock(lock_);
    for (const auto& e : cdc_tablet_checkpoint_map_) {
      const auto* stream = FindOrNull(cdc_stream_map_, e.first);
      if (!stream) {
        continue;
      }
      CDCStreamMetadataLock l(stream->get(), LockMode::READ);
      if (l.data().pb.state() != SysCDCStreamEntryPB::ACTIVE ||
          l.data().pb.config().snapshot_mode() == CDCStreamConfigPB::INITIAL_ONLY) {
        continue;
      }
      for (const auto& t : e.second) {
        scoped_refptr<TabletInfo> tablet = FindPtrOrNull(tablet_map_, t.first);
        if (tablet) {
          rows.emplace_back(std::move(tablet), t.second);
        }
      }
    }
  }
  std::unordered_set<string> retained;
  for (const auto& [tablet, row] : rows) {
    {
      TableMetadataLock table_lock(tablet->table().get(), LockMode::READ);
      TabletMetadataLock tablet_lock(tablet.get(), LockMode::READ);
      // Only a tablet of a dropped range partition, which did run.
      if (table_lock.data().is_deleted() ||
          tablet_lock.data().pb.state() != SysTabletsEntryPB::DELETED ||
          !tablet_lock.data().pb.has_consensus_state()) {
        continue;
      }
    }
    CDCTabletCheckpointMetadataLock l(row.get(), LockMode::READ);
    if (!l.data().pb.dropped_tablet_drained() && !l.data().pb.dropped_tablet_tail_lost()) {
      retained.insert(tablet->id());
    }
  }
  if (!retained.empty()) {
    LOG_WITH_PREFIX(INFO) << Substitute(
        "$0 tablet(s) of dropped range partitions are kept for CDC streams", retained.size());
  }
  std::lock_guard l(cdc_retained_dropped_tablets_lock_);
  cdc_retained_dropped_tablets_.swap(retained);
}

Status CatalogManager::MarkCDCRowsTailLost(
    const TabletInfo* tablet,
    const vector<scoped_refptr<CDCTabletCheckpointInfo>>& rows) {
  // The consumer learns of the loss, and the rows to remove, from the row:
  // the master may forget the deleted tablet before it does.
  optional<PartitionPB> partition;
  string description;
  if (tablet) {
    TableMetadataLock table_lock(tablet->table().get(), LockMode::READ);
    TabletMetadataLock tablet_lock(tablet, LockMode::READ);
    partition = tablet_lock.data().pb.partition();
    description = CDCPartitionDescription(table_lock.data().pb, *partition);
  }
  for (const auto& row : rows) {
    CDCTabletCheckpointMetadataLock l(row.get(), LockMode::WRITE);
    auto* pb = &l.mutable_data()->pb;
    if (pb->dropped_tablet_drained() || pb->dropped_tablet_tail_lost()) {
      continue;
    }
    pb->set_stream_id(row->stream_id());
    pb->set_tablet_id(row->tablet_id());
    pb->set_dropped_tablet_tail_lost(true);
    if (partition) {
      *pb->mutable_dropped_tablet_partition() = *partition;
      pb->set_dropped_tablet_partition_description(description);
    }
    RETURN_NOT_OK(sys_catalog_->WriteCDCTabletCheckpoint(row->stream_id(), row->tablet_id(),
                                                         *pb));
    // Read before Commit(), which frees the mutable copy 'pb' points into.
    const string op_index = pb->has_op_index() ? std::to_string(pb->op_index()) : "<none>";
    l.Commit();
    LOG_WITH_PREFIX(WARNING) << Substitute(
        "CDC stream $0 did not read all changes of tablet $1, whose range partition "
        "$2 was dropped, before the tablet was deleted: the changes after op index $3 "
        "are lost to it. Its consumer must remove the rows it got from the tablet and "
        "acknowledge the loss", row->stream_id(), row->tablet_id(),
        description.empty() ? "<unknown>" : description, op_index);
  }
  return Status::OK();
}

void CatalogManager::ReleaseCDCRetainedDroppedTablets(
    const std::unordered_set<string>& needed_tablets) {
  vector<string> retained;
  {
    std::lock_guard l(cdc_retained_dropped_tablets_lock_);
    retained.assign(cdc_retained_dropped_tablets_.begin(), cdc_retained_dropped_tablets_.end());
  }
  const int64_t now = time(nullptr);
  for (const auto& tablet_id : retained) {
    scoped_refptr<TabletInfo> tablet;
    {
      std::shared_lock<rw_spinlock> lock(lock_);
      tablet = FindPtrOrNull(tablet_map_, tablet_id);
    }
    bool table_deleted = false;
    int64_t drop_time = 0;
    if (tablet) {
      TableMetadataLock table_lock(tablet->table().get(), LockMode::READ);
      TabletMetadataLock tablet_lock(tablet.get(), LockMode::READ);
      // The drop is not committed in memory yet (see AlterTable()).
      if (tablet_lock.data().pb.state() != SysTabletsEntryPB::DELETED) {
        continue;
      }
      table_deleted = table_lock.data().is_deleted();
      drop_time = tablet_lock.data().pb.delete_timestamp();
    }
    const bool retention_expired =
        now - drop_time >= FLAGS_cdc_dropped_tablet_retention_secs;
    if (tablet && !table_deleted && !retention_expired &&
        ContainsKey(needed_tablets, tablet_id)) {
      continue;
    }
    // Record which streams lose the rest of the tablet's changes before the
    // tablet is gone. Retried by the next pass if that fails.
    vector<scoped_refptr<CDCTabletCheckpointInfo>> rows;
    GetActiveCDCRowsOfTablet(tablet_id, &rows);
    Status s = MarkCDCRowsTailLost(tablet.get(), rows);
    if (!s.ok()) {
      KLOG_EVERY_N_SECS(WARNING, 60) << Substitute(
          "CDC: failed to record the streams that did not read all changes of dropped "
          "tablet $0: $1 (will retry on the next maintenance pass)", tablet_id, s.ToString());
      continue;
    }
    {
      std::lock_guard l(cdc_retained_dropped_tablets_lock_);
      cdc_retained_dropped_tablets_.erase(tablet_id);
    }
    if (!tablet) {
      continue;
    }
    LOG_WITH_PREFIX(INFO) << Substitute(
        "deleting tablet $0 of a dropped range partition, which was kept for CDC: $1",
        tablet_id, retention_expired ? "--cdc_dropped_tablet_retention_secs elapsed"
                                     : "no active CDC stream needs its changes any more");
    TabletMetadataLock l(tablet.get(), LockMode::READ);
    SendDeleteTabletRequest(tablet, l, l.data().pb.state_msg());
  }
}

void CatalogManager::RunCDCStreamMaintenance() {
  // 0a. Backstop: mark DELETING any ACTIVE stream whose referenced
  //     table has been dropped. DeleteTable already does this eagerly, but this
  //     pass self-heals across master failover and any best-effort eager failure
  //     (and catches ghost streams created before this logic existed). Runs
  //     before the reap so a stream condemned here is cleaned up this same pass.
  MarkDeletingStreamsForDroppedTables();

  // 0b. Finish any two-phase stream deletions (phase 2 of DeleteCDCStream) and
  //    reap orphaned checkpoint rows before computing barriers, so a DELETING
  //    stream's tablets are released this pass rather than lingering, and reaped
  //    streams are already out of the maps for the computation below.
  ReapDeletedCDCStreams();

  // 0c. Register tablets added by ADD_RANGE_PARTITION since the last pass.
  //     This is the crash-safe self-heal path: if the eager AlterTable hook
  //     (RegisterNewTabletsWithCDCStreams) was skipped or the master failed
  //     before it completed, this pass restores correct coverage. Runs after
  //     the reap so DELETING streams are already excluded, and the checkpoint
  //     rows written here are visible to the barrier snapshot below (step 1).
  ReconcileNewPartitionsForCDCStreams();

  // 1. Compute the per-tablet minimum checkpoint across all active, non-expired
  //    streams. The minimum is the furthest-behind consumer, i.e. the op index
  //    the WAL must still retain for that tablet. A stream idle beyond
  //    --cdc_stream_expiry_ms is excluded, so its barriers are released below.
  std::unordered_map<string, int64_t> tablet_min_index;
  // For FULL/snapshot streams: the per-tablet minimum (oldest) MVCC history floor
  // across those streams. Fanned out so followers retain the UNDO history that
  // before-image / snapshot reads need.
  std::unordered_map<string, uint64_t> tablet_min_history_floor;
  // Per active stream: the tablet ids it references, so stale (dropped-partition)
  // ones can be pruned from its metadata below.
  std::unordered_map<string, vector<string>> stream_refs;
  const int64_t now_micros = GetCurrentTimeMicros();
  // Taken before the barriers are computed, so an eager barrier pushed while
  // this pass runs (CreateCDCStream) outranks this pass's SETs.
  const int64_t pass_seq = NextCDCBarrierSeq();
  const int64_t staleness_micros = FLAGS_cdc_max_staleness_ms > 0
      ? FLAGS_cdc_max_staleness_ms * 1000 : 0;
  // Grace floor for the staleness guard and the expiry check: never count
  // staleness or idleness that accrued before this master leader was ready to
  // receive checkpoint persists and activity reports. A stream whose last
  // durable report predates this leader becoming ready (e.g. because the
  // previous master was unreachable and every PersistCheckpoint was failing) is
  // given a full window from readiness to report again. After the master has
  // been leader longer than the window this is a no-op (the floor is far in the
  // past), so a genuinely stuck or dead consumer is still released on schedule.
  const int64_t leader_ready_micros =
      cdc_leader_ready_micros_.load(std::memory_order_acquire);
  // Tablets whose rows are idle beyond the expiry window but still within the
  // window since this leader became ready (see 'in_expiry_grace' below), with
  // the minimum op index and history floor of those rows.
  std::unordered_map<string, int64_t> grace_min_index;
  std::unordered_map<string, uint64_t> grace_min_history_floor;
  // Snapshot each active stream (its record type and its per-tablet checkpoint
  // row refptrs) under lock_, so the per-row metadata locks below are taken
  // without holding lock_.
  struct StreamSnapshot {
    scoped_refptr<CDCStreamInfo> stream;
    bool is_full;
    bool ephemeral;
    // Whether the stream's output is a snapshot only.
    bool initial_only;
    vector<scoped_refptr<CDCTabletCheckpointInfo>> rows;
  };
  std::unordered_map<string, StreamSnapshot> snapshot;
  int64_t num_deleting_streams = 0;
  {
    std::shared_lock<rw_spinlock> lock(lock_);
    for (const auto& entry : cdc_stream_map_) {
      CDCStreamMetadataLock l(entry.second.get(), LockMode::READ);
      if (l.data().pb.state() != SysCDCStreamEntryPB::ACTIVE) {
        ++num_deleting_streams;
        continue;
      }
      StreamSnapshot ss;
      ss.stream = entry.second;
      ss.is_full = l.data().pb.config().record_type() == CDCStreamConfigPB::FULL;
      ss.ephemeral = l.data().pb.ephemeral();
      ss.initial_only =
          l.data().pb.config().snapshot_mode() == CDCStreamConfigPB::INITIAL_ONLY;
      auto cit = cdc_tablet_checkpoint_map_.find(entry.first);
      if (cit != cdc_tablet_checkpoint_map_.end()) {
        for (const auto& t : cit->second) {
          ss.rows.emplace_back(t.second);
        }
      }
      snapshot.emplace(entry.first, std::move(ss));
    }
  }

  // Expiry and staleness are now evaluated per (stream, tablet): activity and
  // checkpoint advancement are reported per tablet, so a single lagging or idle
  // tablet no longer drags the whole stream's retention (or vice versa).
  // Ephemeral streams all of whose tablets expired; deleted below.
  vector<scoped_refptr<CDCStreamInfo>> expired_ephemeral_streams;
  int64_t num_expired_rows = 0;
  int64_t num_stale_rows = 0;
  int64_t max_checkpoint_age_micros = 0;
  // The tablets that an active stream still needs: it has a live row for the
  // tablet that is not done with it (see the dropped_tablet_* fields).
  std::unordered_set<string> needed_tablets;
  // stream id -> the tablets whose row may be removed once the tablet is gone:
  // the stream drained the dropped tablet, or acknowledged that it lost the
  // tablet's changes (on a stream whose snapshot mode is INITIAL_ONLY: the row
  // recording the loss expired).
  std::unordered_map<string, std::unordered_set<string>> removable_rows;
  // stream id -> the tablets whose row records that the stream lost the
  // tablet's changes and is kept, also once the master forgot the tablet.
  std::unordered_map<string, std::unordered_set<string>> kept_tail_lost_rows;
  // The number of those rows of the streams that read the WAL, which wait for
  // their consumers to acknowledge the loss.
  int64_t num_tail_lost_rows = 0;
  // stream id -> tablet id -> its row, for the rows of dropped tablets to mark.
  std::unordered_map<string, std::unordered_map<string, scoped_refptr<CDCTabletCheckpointInfo>>>
      rows_by_tablet;
  for (const auto& entry : snapshot) {
    const string& stream_id = entry.first;
    const bool is_full = entry.second.is_full;
    const int64_t stream_expiry_micros = CDCStreamExpiryMicros(entry.second.ephemeral);
    bool all_rows_expired = !entry.second.rows.empty();
    auto& refs = stream_refs[stream_id];
    for (const auto& row : entry.second.rows) {
      const string& tablet_id = row->tablet_id();
      refs.emplace_back(tablet_id);
      CDCTabletCheckpointMetadataLock l(row.get(), LockMode::READ);
      const auto& pb = l.data().pb;
      const CDCCheckpointHealth health = GetCDCCheckpointHealth(
          pb, *row.get(), now_micros, leader_ready_micros, stream_expiry_micros,
          staleness_micros);
      const bool in_expiry_grace = health.in_expiry_grace;
      const bool expired = health.expired;
      const bool stale = health.stale;
      rows_by_tablet[stream_id][tablet_id] = row;
      // The stream is done with this dropped tablet: the row pins nothing. A
      // row that records that the stream lost the tablet's changes is kept
      // until the consumer acknowledged the loss, however long that takes, so
      // that the consumer learns of it and of the rows to remove. A stream
      // whose snapshot mode is INITIAL_ONLY does not acknowledge it: its row is
      // kept until it expires.
      if (pb.dropped_tablet_drained() || pb.dropped_tablet_tail_lost()) {
        if (pb.dropped_tablet_drained() || pb.dropped_tablet_tail_lost_acknowledged() ||
            (entry.second.initial_only && expired)) {
          removable_rows[stream_id].insert(tablet_id);
        } else {
          kept_tail_lost_rows[stream_id].insert(tablet_id);
          if (!entry.second.initial_only) {
            ++num_tail_lost_rows;
          }
        }
        continue;
      }
      all_rows_expired &= expired;
      const int64_t last_advance = pb.last_checkpoint_advance_time_micros();
      if (last_advance > 0) {
        max_checkpoint_age_micros =
            std::max(max_checkpoint_age_micros, now_micros - last_advance);
      }
      // Log and count each transition to expired or stale once.
      if (expired) {
        ++num_expired_rows;
        if (!row->expiry_reported_.exchange(true)) {
          LOG(INFO) << Substitute(
              "CDC stream $0 tablet $1 expired: no consumer activity for $2 ms "
              "(expiry $3 ms); releasing its retention barrier. A returning "
              "consumer must bootstrap again.",
              stream_id, tablet_id,
              (now_micros - pb.last_active_time_micros()) / 1000,
              stream_expiry_micros / 1000);
          cdc_tablet_checkpoint_expirations_.fetch_add(1);
          if (cdc_tablet_checkpoint_expirations_metric_) {
            cdc_tablet_checkpoint_expirations_metric_->Increment();
          }
        }
      } else {
        row->expiry_reported_.store(false);
      }
      if (stale && !expired) {
        ++num_stale_rows;
        if (!row->staleness_reported_.exchange(true)) {
          LOG(WARNING) << Substitute(
              "CDC stream $0 tablet $1 checkpoint has not advanced in $2 ms (limit "
              "--cdc_max_staleness_ms=$3); releasing its retention barrier. A "
              "returning consumer must re-bootstrap via snapshot.",
              stream_id, tablet_id, (now_micros - last_advance) / 1000,
              FLAGS_cdc_max_staleness_ms);
          cdc_tablet_checkpoint_stale_events_.fetch_add(1);
          if (cdc_tablet_checkpoint_stale_events_metric_) {
            cdc_tablet_checkpoint_stale_events_metric_->Increment();
          }
        }
      } else if (!stale) {
        row->staleness_reported_.store(false);
      }

      // Either condition releases this tablet's contribution to retention, the
      // WAL and the history floor. It does not end a snapshot in progress: the
      // row keeps snapshot_active and its cursor, and op_index stays the
      // streaming start point, which GetCDCStreamInfo does not report as a
      // checkpoint while the snapshot is active. A consumer that returns takes
      // the snapshot again, at its snap_ts if that history is still there, or
      // gets SNAPSHOT_SESSION_LOST; one that streamed from op_index would skip
      // the rows of the snapshot it did not read.
      if (expired || stale) {
        continue;
      }
      if (!entry.second.initial_only) {
        needed_tablets.insert(tablet_id);
      }
      // FULL streams need history for before-images, and a snapshot in
      // progress (of any record type) needs it at snap_ts, which is the row's
      // floor while the snapshot is active. Fanned out to every replica, so a
      // new leader can resume the snapshot.
      const bool needs_history = is_full || pb.snapshot_active();
      // A negative barrier index is a release, which a row must never turn
      // into: retain the whole WAL for a row with a negative index instead.
      // UpdateCDCCheckpoint rejects such an index.
      const int64_t row_op_index = std::max<int64_t>(pb.op_index(), 0);
      if (in_expiry_grace) {
        if (pb.has_op_index()) {
          auto it = grace_min_index.find(tablet_id);
          if (it == grace_min_index.end() || row_op_index < it->second) {
            grace_min_index[tablet_id] = row_op_index;
          }
        }
        if (needs_history && pb.history_safe_time_micros() > 0) {
          const uint64_t floor = pb.history_safe_time_micros();
          auto it = grace_min_history_floor.find(tablet_id);
          if (it == grace_min_history_floor.end() || floor < it->second) {
            grace_min_history_floor[tablet_id] = floor;
          }
        }
        continue;
      }
      // Only a tablet with a durable checkpoint pins WAL (a row carrying activity
      // but no checkpoint yet has op_index unset).
      if (pb.has_op_index()) {
        auto it = tablet_min_index.find(tablet_id);
        if (it == tablet_min_index.end() || row_op_index < it->second) {
          tablet_min_index[tablet_id] = row_op_index;
        }
      }
      if (needs_history && pb.history_safe_time_micros() > 0) {
        const uint64_t floor = pb.history_safe_time_micros();
        auto it = tablet_min_history_floor.find(tablet_id);
        if (it == tablet_min_history_floor.end() || floor < it->second) {
          tablet_min_history_floor[tablet_id] = floor;
        }
      }
    }
    if (entry.second.ephemeral && all_rows_expired) {
      expired_ephemeral_streams.emplace_back(entry.second.stream);
    }
  }
  cdc_streams_active_.store(static_cast<int64_t>(snapshot.size()));
  cdc_streams_deleting_.store(num_deleting_streams);
  cdc_tablet_checkpoints_expired_.store(num_expired_rows);
  cdc_tablet_checkpoints_stale_.store(num_stale_rows);
  cdc_max_checkpoint_age_micros_.store(max_checkpoint_age_micros);
  cdc_dropped_tablets_tail_lost_.store(num_tail_lost_rows);

  // An ephemeral stream whose consumer went away is deleted, so that it does
  // not linger: its client was expected to delete it. The reap of a later pass
  // releases its barriers.
  for (const auto& stream : expired_ephemeral_streams) {
    Status s = MarkCDCStreamDeleting(stream.get());
    if (s.ok()) {
      LOG(INFO) << Substitute("marked ephemeral CDC stream $0 DELETING: all its "
                              "tablets expired", stream->id());
    } else if (!s.IsAlreadyPresent()) {
      LOG(WARNING) << Substitute("failed to mark expired ephemeral CDC stream $0 "
                                 "DELETING: $1 (will retry on the next maintenance pass)",
                                 stream->id(), s.ToString());
    }
  }

  // Delete the dropped tablets kept for CDC that no active stream needs any
  // more. They are gone below.
  ReleaseCDCRetainedDroppedTablets(needed_tablets);

  // Determine which referenced tablets are gone (absent from tablet_map_, or
  // marked DELETED/REPLACED by a dropped range partition, unless kept for CDC).
  // The rows of the dropped (DELETED) ones are kept, see step 2. Tablet
  // metadata locks are taken outside lock_ to preserve lock ordering.
  std::unordered_set<string> gone_tablets;
  std::unordered_map<string, scoped_refptr<TabletInfo>> dropped_tablets;
  {
    std::unordered_set<string> referenced;
    for (const auto& e : stream_refs) {
      for (const auto& t : e.second) {
        referenced.insert(t);
      }
    }
    for (const auto& tablet_id : referenced) {
      scoped_refptr<TabletInfo> tablet;
      {
        std::shared_lock<rw_spinlock> lock(lock_);
        tablet = FindPtrOrNull(tablet_map_, tablet_id);
      }
      if (!tablet) {
        gone_tablets.insert(tablet_id);
        continue;
      }
      if (PREDICT_FALSE(FLAGS_catalog_manager_cdc_maintenance_wait_tablet_deleted_ms > 0)) {
        const MonoTime deadline = MonoTime::Now() + MonoDelta::FromMilliseconds(
            FLAGS_catalog_manager_cdc_maintenance_wait_tablet_deleted_ms);
        while (MonoTime::Now() < deadline) {
          {
            TabletMetadataLock l(tablet.get(), LockMode::READ);
            if (l.data().is_deleted()) {
              break;
            }
          }
          SleepFor(MonoDelta::FromMilliseconds(10));
        }
      }
      // A dropped tablet is added to the kept set before it is marked DELETED,
      // so the set must be checked after the state is read.
      TabletMetadataLock l(tablet.get(), LockMode::READ);
      if (l.data().is_deleted() && !IsCDCRetainedDroppedTablet(tablet_id)) {
        gone_tablets.insert(tablet_id);
        if (l.data().pb.state() == SysTabletsEntryPB::DELETED) {
          dropped_tablets.emplace(tablet_id, tablet);
        }
      }
    }
  }
  // A gone tablet must not be barriered.
  for (const auto& tablet_id : gone_tablets) {
    tablet_min_index.erase(tablet_id);
    tablet_min_history_floor.erase(tablet_id);
    grace_min_index.erase(tablet_id);
    grace_min_history_floor.erase(tablet_id);
  }

  // Rows in the expiry grace: where a live row pins the tablet anyway, include
  // them in the barrier (conservative). A tablet pinned only by such rows is
  // held: it gets neither a SET nor a RELEASE this pass, and stays in
  // cdc_barriered_tablets_ so that it is released once the grace ends.
  std::unordered_set<string> held_tablets;
  for (const auto& e : grace_min_index) {
    auto it = tablet_min_index.find(e.first);
    if (it == tablet_min_index.end()) {
      held_tablets.insert(e.first);
      continue;
    }
    it->second = std::min(it->second, e.second);
    if (auto hf = FindOrNull(grace_min_history_floor, e.first)) {
      auto fit = tablet_min_history_floor.find(e.first);
      if (fit == tablet_min_history_floor.end() || *hf < fit->second) {
        tablet_min_history_floor[e.first] = *hf;
      }
    }
  }

  // 2. Prune gone tablet checkpoint rows. The tablet and its WAL are already
  //    gone, so no release RPC is needed -- just delete the row and drop it
  //    from the in-memory map. The row of a dropped tablet that the stream did
  //    not drain records instead that the stream lost the tablet's changes,
  //    until the stream acknowledged it (see the loop above and
  //    GetCDCStreamInfo()). Best-effort per row: a failed write or delete is
  //    retried on a later pass.
  for (const auto& e : stream_refs) {
    vector<string> pruned;
    const auto* removable = FindOrNull(removable_rows, e.first);
    const auto* kept = FindOrNull(kept_tail_lost_rows, e.first);
    for (const auto& tablet_id : e.second) {
      if (!ContainsKey(gone_tablets, tablet_id) || (kept && ContainsKey(*kept, tablet_id))) {
        continue;
      }
      const auto* dropped = FindOrNull(dropped_tablets, tablet_id);
      if (dropped && (!removable || !ContainsKey(*removable, tablet_id))) {
        Status s = MarkCDCRowsTailLost(dropped->get(),
                                       { FindOrDie(FindOrDie(rows_by_tablet, e.first),
                                                   tablet_id) });
        if (!s.ok()) {
          KLOG_EVERY_N_SECS(WARNING, 60) << Substitute(
              "Failed to record that CDC stream $0 lost the changes of dropped tablet "
              "$1: $2", e.first, tablet_id, s.ToString());
        }
        continue;
      }
      Status s = sys_catalog_->RemoveCDCTabletCheckpoint(e.first, tablet_id);
      if (!s.ok()) {
        KLOG_EVERY_N_SECS(WARNING, 60) << Substitute(
            "Failed to prune dropped-partition tablet $0 from CDC stream $1: $2",
            tablet_id, e.first, s.ToString());
        continue;
      }
      pruned.emplace_back(tablet_id);
    }
    if (pruned.empty()) {
      continue;
    }
    std::lock_guard lock(lock_);
    auto sit = cdc_tablet_checkpoint_map_.find(e.first);
    if (sit != cdc_tablet_checkpoint_map_.end()) {
      for (const auto& tablet_id : pruned) {
        sit->second.erase(tablet_id);
      }
      if (sit->second.empty()) {
        cdc_tablet_checkpoint_map_.erase(sit);
      }
    }
  }

  // 3. Set the barrier on every replica of each pinned CDC tablet. A replica
  //    only gets it when it changed, when it needs a refresh, or when the
  //    previous one was not delivered (see SetCDCBarrierOnReplicas()).
  for (const auto& e : tablet_min_index) {
    uint64_t history_floor = 0;
    if (auto hf = FindOrNull(tablet_min_history_floor, e.first)) {
      history_floor = *hf;
    }
    // Stamp every barrier RPC with this pass's sequence so a slow SET from
    // this pass cannot land after a later pass's RELEASE and re-anchor the
    // replica (last-writer-wins on the replica side).
    SetCDCBarrierOnReplicas(e.first, e.second, history_floor, pass_seq,
                            IsCDCRetainedDroppedTablet(e.first));
  }
  {
    // Forget the replicas of the tablets that are no longer pinned, and free
    // their finished tasks after the spinlock.
    vector<decltype(cdc_barrier_replica_state_)::node_type> forgotten;
    std::lock_guard l(cdc_barrier_replica_state_lock_);
    for (auto it = cdc_barrier_replica_state_.begin();
         it != cdc_barrier_replica_state_.end();) {
      if (ContainsKey(tablet_min_index, it->first)) {
        ++it;
      } else {
        forgotten.emplace_back(cdc_barrier_replica_state_.extract(it++));
      }
    }
  }

  // 4. Release the barrier for tablets that were pinned on a previous pass but
  //    are no longer needed by any live stream (deleted/expired stream). Tablets
  //    that vanished from tablet_map_ (dropped partitions) need no RPC.
  //
  //    A mass expiry (many streams lapsing in one tick) could otherwise fan a
  //    release RPC to every dropped tablet at once, flooding the master's
  //    outbound RPC path. Cap the number of releases per pass; any excess stays
  //    in cdc_barriered_tablets_ (step 5 re-adds the un-released ones) so the
  //    next maintenance pass retries them. Releases are pure cleanup, so
  //    deferring them only delays WAL/history GC by a few passes -- it never
  //    risks losing data a live consumer needs (that is guarded by the barrier
  //    *sets* in step 3, which are never throttled).
  //
  //    A release is only done once every replica acknowledged it: the tablet
  //    stays tracked in cdc_pending_barrier_releases_ (and so in
  //    cdc_barriered_tablets_) while its tasks run, and is released again if a
  //    task failed or was aborted, e.g. because a replica was down for longer
  //    than --unresponsive_ts_rpc_timeout_ms. Re-sends count against the cap.
  //
  // Fold in tablets that received an eager barrier SET outside the pin path
  // (CreateCDCStream's initial push). They register a real anchor on their replicas,
  // but if the stream expires/goes stale before any pass pins them they would
  // never enter cdc_barriered_tablets_ and their anchor would leak. Draining
  // them here lets the release diff below reclaim them: a tablet still pinned
  // this pass (in tablet_min_index) is skipped by the release loop, while an
  // unpinned one is released like any other.
  {
    std::lock_guard lock(lock_);
    for (const auto& tablet_id : cdc_eager_barriered_tablets_) {
      cdc_barriered_tablets_.insert(tablet_id);
    }
    cdc_eager_barriered_tablets_.clear();
  }

  const int32_t max_releases = FLAGS_cdc_max_barrier_releases_per_run;
  int32_t released = 0;
  std::unordered_set<string> deferred_releases;
  for (const auto& tablet_id : cdc_barriered_tablets_) {
    if (ContainsKey(tablet_min_index, tablet_id)) {
      // Pinned again: this pass's SET supersedes any release still pending.
      cdc_pending_barrier_releases_.erase(tablet_id);
      continue;
    }
    if (ContainsKey(held_tablets, tablet_id)) {
      continue;
    }
    if (const auto* tasks = FindOrNull(cdc_pending_barrier_releases_, tablet_id)) {
      const CDCReleaseState state = GetCDCReleaseState(*tasks);
      if (state == CDCReleaseState::kInFlight) {
        continue;
      }
      if (state == CDCReleaseState::kDelivered) {
        cdc_pending_barrier_releases_.erase(tablet_id);
        continue;
      }
      // kFailed: send the release again below.
    }
    if (max_releases > 0 && released >= max_releases) {
      // Cap reached: defer this and all remaining releases to a later pass.
      deferred_releases.insert(tablet_id);
      continue;
    }
    vector<scoped_refptr<MonitoredTask>> tasks;
    SendCDCRetentionBarrierToAllReplicas(tablet_id, /*min_retained_op_index=*/-1,
                                         /*history_safe_time_micros=*/0,
                                         pass_seq,
                                         /*release_consumer_stream_id=*/"",
                                         /*skip_barrier_update=*/false,
                                         &tasks);
    if (tasks.empty()) {
      // No replica to contact (tablet unknown, deleted or without a config).
      cdc_pending_barrier_releases_.erase(tablet_id);
    } else {
      cdc_pending_barrier_releases_[tablet_id] = std::move(tasks);
    }
    ++released;
  }
  cdc_barrier_releases_total_.fetch_add(released);
  if (cdc_barrier_releases_total_metric_) {
    cdc_barrier_releases_total_metric_->IncrementBy(released);
  }
  if (!deferred_releases.empty()) {
    cdc_barrier_releases_deferred_total_.fetch_add(deferred_releases.size());
    if (cdc_barrier_releases_deferred_total_metric_) {
      cdc_barrier_releases_deferred_total_metric_->IncrementBy(deferred_releases.size());
    }
    KLOG_EVERY_N_SECS(INFO, 60) << Substitute(
        "CDC maintenance released $0 retention barriers this pass (cap "
        "--cdc_max_barrier_releases_per_run=$1); deferring $2 more to "
        "subsequent passes.",
        released, max_releases, deferred_releases.size());
  }

  // 5. Remember the set of tablets that may hold a barrier for the next pass's
  //    release diff: the currently-pinned and held tablets, any releases
  //    deferred by the cap above, and the releases not yet confirmed, so the
  //    deferred and failed ones are retried next pass.
  cdc_barriered_tablets_.clear();
  for (const auto& e : tablet_min_index) {
    cdc_barriered_tablets_.insert(e.first);
  }
  for (const auto& tablet_id : held_tablets) {
    cdc_barriered_tablets_.insert(tablet_id);
  }
  for (const auto& tablet_id : deferred_releases) {
    cdc_barriered_tablets_.insert(tablet_id);
  }
  for (const auto& e : cdc_pending_barrier_releases_) {
    cdc_barriered_tablets_.insert(e.first);
  }
  cdc_barriered_tablet_count_.store(cdc_barriered_tablets_.size());

  // Stamp liveness metrics for this completed pass. now_micros was captured at
  // the top of this function; end_micros is the wall clock after all work is done.
  const int64_t end_micros = GetCurrentTimeMicros();
  cdc_maintenance_last_run_micros_.store(end_micros);
  const int64_t run_duration = end_micros - now_micros;
  cdc_maintenance_last_run_duration_micros_.store(run_duration >= 0 ? run_duration : 0);
  if (cdc_maintenance_runs_) {
    cdc_maintenance_runs_->Increment();
  }
}

} // namespace master
} // namespace kudu
