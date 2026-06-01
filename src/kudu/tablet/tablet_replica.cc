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

#include "kudu/tablet/tablet_replica.h"

#include <algorithm>
#include <atomic>
#include <cerrno>
#include <cstdint>
#include <deque>
#include <functional>
#include <limits>
#include <memory>
#include <mutex>
#include <optional>
#include <ostream>
#include <string>
#include <type_traits>
#include <utility>
#include <vector>

#include <gflags/gflags.h>
#include <glog/logging.h>

#include "kudu/clock/hybrid_clock.h"
#include "kudu/common/common.pb.h"
#include "kudu/common/partition.h"
#include "kudu/common/timestamp.h"
#include "kudu/consensus/consensus.pb.h"
#include "kudu/consensus/consensus_meta_manager.h"
#include "kudu/consensus/consensus_peers.h"
#include "kudu/consensus/log.h"
#include "kudu/consensus/log_anchor_registry.h"
#include "kudu/consensus/log_reader.h"  // IWYU pragma: keep
#include "kudu/consensus/metadata.pb.h"
#include "kudu/consensus/opid.pb.h"
#include "kudu/consensus/quorum_util.h"
#include "kudu/consensus/raft_consensus.h"
#include "kudu/consensus/time_manager.h"
#include "kudu/fs/data_dirs.h"
#include "kudu/fs/fs_manager.h"
#include "kudu/gutil/basictypes.h"
#include "kudu/gutil/map-util.h"
#include "kudu/gutil/port.h"
#include "kudu/gutil/strings/substitute.h"
#include "kudu/gutil/walltime.h"
#include "kudu/rpc/result_tracker.h"
#include "kudu/rpc/rpc_header.pb.h"
#include "kudu/tablet/mvcc.h"
#include "kudu/tablet/ops/alter_schema_op.h"
#include "kudu/tablet/ops/op_driver.h"
#include "kudu/tablet/ops/participant_op.h"
#include "kudu/tablet/ops/write_op.h"
#include "kudu/tablet/tablet.h"
#include "kudu/tablet/tablet.pb.h"
#include "kudu/tablet/tablet_replica_mm_ops.h"
#include "kudu/tablet/txn_coordinator.h"
#include "kudu/tserver/tserver.pb.h"
#include "kudu/tserver/tserver_admin.pb.h"
#include "kudu/util/env_util.h"
#include "kudu/util/flag_tags.h"
#include "kudu/util/locks.h"
#include "kudu/util/logging.h"
#include "kudu/util/maintenance_manager.h"
#include "kudu/util/metrics.h"
#include "kudu/util/monotime.h"
#include "kudu/util/pb_util.h"
#include "kudu/util/scoped_cleanup.h"
#include "kudu/util/slice.h"
#include "kudu/util/stopwatch.h"
#include "kudu/util/threadpool.h"
#include "kudu/util/trace.h"

DEFINE_uint32(tablet_max_pending_txn_write_ops, 2,
              "Maximum number of write operations to be pending at leader "
              "tablet replica per transaction prior to registering the tablet "
              "as a participant in the corresponding transaction");
TAG_FLAG(tablet_max_pending_txn_write_ops, experimental);
TAG_FLAG(tablet_max_pending_txn_write_ops, runtime);

DEFINE_int32(cdc_wal_retention_secs, 3600,
             "For a CDC-enabled tablet (one with an active retention barrier), the "
             "minimum age in seconds below which WAL segments are retained by log GC "
             "regardless of consumer progress. This is a hard floor enforced locally "
             "in log GC, independent of the master's CDC maintenance loop. Set to 0 "
             "to disable. Note: this is a time-only floor, so a high-ingest CDC "
             "tablet retains about its ingest rate times this many seconds of WAL "
             "(see also --cdc_max_wal_retention_bytes).");
TAG_FLAG(cdc_wal_retention_secs, advanced);
TAG_FLAG(cdc_wal_retention_secs, runtime);

// Bounded-WAL guarantee: the flags below implement tserver-local release
// conditions (the CDC retention valve) that override the CDC retention barrier
// if it would otherwise allow the WAL to grow without bound. While the valve is
// open, GetRetentionIndexes() does not apply the barrier, which lets
// for_durability revert to the true Raft floor. This is durability-safe: it
// never lowers for_durability below its genuine value. Consumers whose WAL is
// subsequently GC'd receive WAL_EXPIRED on their next GetChanges call, which is
// the expected error for this case.

DEFINE_int64(cdc_stop_retaining_min_disk_mb, 100,
             "If the free disk space on the WAL directory of a CDC-enabled tablet, "
             "minus the space reserved by --fs_wal_dir_reserved_bytes, falls below "
             "this many MB (or below the size of two WAL segments, if that is "
             "larger), stop retaining WAL and UNDO history for CDC so normal GC can "
             "reclaim space before WAL allocation fails. Set to 0 to disable. "
             "Consumers whose WAL is reclaimed will receive WAL_EXPIRED on the next "
             "GetChanges call. This is a local override independent of the master's "
             "CDC maintenance loop.");
TAG_FLAG(cdc_stop_retaining_min_disk_mb, advanced);
TAG_FLAG(cdc_stop_retaining_min_disk_mb, runtime);

DEFINE_int64(cdc_max_wal_retention_secs, 86400,
             "Maximum number of seconds a CDC WAL retention barrier is honored after "
             "the leader master last set or refreshed it, measured with a monotonic "
             "clock on this tablet server. A healthy master refreshes every barrier "
             "at least every --cdc_barrier_refresh_interval_ms, so this limit is "
             "never reached under normal operation. It acts as a dead-master "
             "backstop: if the master stops pushing barrier updates (e.g. due to a "
             "prolonged outage), WAL GC resumes automatically after this many "
             "seconds. Set to 0 to disable; at most 100 years. Consumers whose WAL is "
             "reclaimed will receive WAL_EXPIRED on the next GetChanges. Must be "
             "well above the masters' --cdc_barrier_refresh_interval_ms, which is "
             "not checked here: a lower value releases the barriers of idle, "
             "healthy streams between refreshes.");
TAG_FLAG(cdc_max_wal_retention_secs, advanced);
TAG_FLAG(cdc_max_wal_retention_secs, runtime);

DEFINE_int64(cdc_max_wal_retention_bytes, 0,
             "Maximum number of bytes of WAL a CDC-enabled tablet may retain because "
             "of its CDC retention barrier and --cdc_wal_retention_secs. Once the "
             "tablet retains more than this, it stops retaining WAL and UNDO history "
             "for CDC. Set to 0 to disable. Consumers whose WAL is reclaimed will "
             "receive WAL_EXPIRED on the next GetChanges.");
TAG_FLAG(cdc_max_wal_retention_bytes, advanced);
TAG_FLAG(cdc_max_wal_retention_bytes, runtime);

DEFINE_int64(cdc_barrier_lease_secs, 24 * 3600,
             "Number of seconds a CDC WAL retention barrier is honored after the "
             "leader master last refreshed it. The master refreshes every barrier "
             "at least every --cdc_barrier_refresh_interval_ms, and the time of "
             "the last refresh is persisted, so a barrier that no master manages "
             "any more (for example after a master downgrade or the loss of the "
             "master's CDC metadata) stops retaining WAL and UNDO history after "
             "this long, also across tablet server restarts. Must be much larger "
             "than --cdc_barrier_refresh_interval_ms. Set to 0 to disable; at most "
             "100 years. Consumers whose WAL is reclaimed receive WAL_EXPIRED on "
             "the next GetChanges.");
TAG_FLAG(cdc_barrier_lease_secs, advanced);
TAG_FLAG(cdc_barrier_lease_secs, runtime);

namespace {

// A negative value would disable a CDC retention valve as 0 does, while the
// help text names 0 as the way to disable it.
template <typename T>
bool ValidateCDCRetentionFlagNonNegative(const char* name, T value) {
  if (value >= 0) {
    return true;
  }
  LOG(ERROR) << "--" << name << " must not be negative; got " << value;
  return false;
}

// The barrier age and lease are compared in microseconds and nanoseconds, so
// they are bounded to keep that arithmetic from overflowing. 100 years is far
// beyond any outage a barrier is meant to survive; 0 disables the limit.
constexpr int64_t kMaxCDCBarrierRetentionSecs = 100LL * 365 * 24 * 3600;

bool ValidateCDCBarrierRetentionSecs(const char* name, int64_t value) {
  if (!ValidateCDCRetentionFlagNonNegative(name, value)) {
    return false;
  }
  if (value > kMaxCDCBarrierRetentionSecs) {
    LOG(ERROR) << "--" << name << " must be at most " << kMaxCDCBarrierRetentionSecs
               << " (100 years); got " << value << " (use 0 to disable)";
    return false;
  }
  return true;
}

} // anonymous namespace

DEFINE_validator(cdc_wal_retention_secs, &ValidateCDCRetentionFlagNonNegative<int32_t>);
DEFINE_validator(cdc_stop_retaining_min_disk_mb, &ValidateCDCRetentionFlagNonNegative<int64_t>);
DEFINE_validator(cdc_max_wal_retention_bytes, &ValidateCDCRetentionFlagNonNegative<int64_t>);
DEFINE_validator(cdc_max_wal_retention_secs, &ValidateCDCBarrierRetentionSecs);
DEFINE_validator(cdc_barrier_lease_secs, &ValidateCDCBarrierRetentionSecs);

METRIC_DEFINE_histogram(tablet, op_prepare_queue_length, "Operation Prepare Queue Length",
                        kudu::MetricUnit::kTasks,
                        "Number of operations waiting to be prepared within this tablet. "
                        "High queue lengths indicate that the server is unable to process "
                        "operations as fast as they are being written to the WAL.",
                        kudu::MetricLevel::kInfo,
                        10000, 2);

METRIC_DEFINE_histogram(tablet, op_prepare_queue_time, "Operation Prepare Queue Time",
                        kudu::MetricUnit::kMicroseconds,
                        "Time that operations spent waiting in the prepare queue before being "
                        "processed. High queue times indicate that the server is unable to "
                        "process operations as fast as they are being written to the WAL.",
                        kudu::MetricLevel::kInfo,
                        10000000, 2);

METRIC_DEFINE_histogram(tablet, op_prepare_run_time, "Operation Prepare Run Time",
                        kudu::MetricUnit::kMicroseconds,
                        "Time that operations spent being prepared in the tablet. "
                        "High values may indicate that the server is under-provisioned or "
                        "that operations are experiencing high contention with one another for "
                        "locks.",
                        kudu::MetricLevel::kInfo,
                        10000000, 2);

METRIC_DEFINE_gauge_size(tablet, on_disk_size, "Tablet Size On Disk",
                         kudu::MetricUnit::kBytes,
                         "Space used by this tablet on disk, including metadata.",
                         kudu::MetricLevel::kInfo);
METRIC_DEFINE_gauge_string(tablet, state, "Tablet State",
                           kudu::MetricUnit::kState,
                           "State of this tablet.",
                           kudu::MetricLevel::kInfo);
METRIC_DEFINE_gauge_uint64(tablet, live_row_count, "Tablet Live Row Count",
                           kudu::MetricUnit::kRows,
                           "Number of live rows in this tablet, excludes deleted rows.",
                           kudu::MetricLevel::kInfo);

// Counter and gauge for the bounded-WAL guarantee: the CDC retention valve
// opens when disk pressure (--cdc_stop_retaining_min_disk_mb), the barrier-age
// ceiling (--cdc_max_wal_retention_secs), the barrier lease
// (--cdc_barrier_lease_secs) or the retained-bytes ceiling
// (--cdc_max_wal_retention_bytes) overrides the CDC retention barrier. Defined
// on the 'tablet' entity because each TabletReplica owns one barrier.
METRIC_DEFINE_counter(tablet, cdc_barrier_forced_releases,
                      "CDC Barrier Forced Releases",
                      kudu::MetricUnit::kUnits,
                      "Number of times this tablet stopped retaining WAL and UNDO "
                      "history for CDC locally, despite its CDC retention barrier, "
                      "because of disk pressure (--cdc_stop_retaining_min_disk_mb), "
                      "the max-WAL-retention ceiling (--cdc_max_wal_retention_secs), "
                      "the barrier lease (--cdc_barrier_lease_secs) or the "
                      "retained-bytes ceiling (--cdc_max_wal_retention_bytes). "
                      "Consumers may receive WAL_EXPIRED on their next GetChanges call.",
                      kudu::MetricLevel::kWarn);

METRIC_DEFINE_gauge_bool(tablet, cdc_barrier_valve_open,
                         "CDC Barrier Valve Open",
                         kudu::MetricUnit::kState,
                         "Whether this tablet currently does not retain WAL and UNDO "
                         "history for CDC despite its CDC retention barrier. See "
                         "cdc_barrier_forced_releases.",
                         kudu::MetricLevel::kWarn);

// Gauge: bytes of WAL retained on this tablet specifically because of the CDC
// retention barrier. Zero when no barrier is active. Computed as the difference
// in GC-able WAL between the true Raft durability retention (consensus floor
// only) and the CDC-clamped retention (including both the index barrier and the
// time-based --cdc_wal_retention_secs floor). Sampled by the metrics reader;
// the callback calls GetGCableDataSize twice, which is O(log-segments) but is
// acceptable for an occasional scrape and not on any write path.
METRIC_DEFINE_gauge_int64(tablet, cdc_wal_retained_bytes,
                          "CDC WAL Retained Bytes",
                          kudu::MetricUnit::kBytes,
                          "Bytes of WAL retained on this tablet specifically because of the "
                          "CDC retention barrier. Computed as the difference between the "
                          "GC-able bytes under the true Raft durability floor and the "
                          "GC-able bytes under the current CDC-clamped retention. Zero when "
                          "no CDC barrier is active.",
                          kudu::MetricLevel::kInfo);

// Gauge: age in microseconds of the CDC MVCC/UNDO history-retention floor
// (wall-clock now minus the floor's physical timestamp). Zero when the floor is
// unset (no active CDC history retention). A steadily rising value indicates
// that the CDC stream has not advanced its history floor recently.
METRIC_DEFINE_gauge_int64(tablet, cdc_history_floor_age_micros,
                          "CDC History Floor Age",
                          kudu::MetricUnit::kMicroseconds,
                          "Age in microseconds of the CDC MVCC/UNDO history-retention floor "
                          "on this tablet (wall-clock now minus the floor physical timestamp). "
                          "Zero when no floor is set. A rising value means the CDC stream "
                          "is not advancing its history floor.",
                          kudu::MetricLevel::kInfo);

DECLARE_bool(prevent_kudu_2233_corruption);
DECLARE_int32(log_segment_size_mb);
DECLARE_int64(fs_wal_dir_reserved_bytes);

using kudu::consensus::ALTER_SCHEMA_OP;
using kudu::consensus::ConsensusBootstrapInfo;
using kudu::consensus::ConsensusOptions;
using kudu::consensus::ConsensusRound;
using kudu::consensus::ConsensusStatePB;
using kudu::consensus::MarkDirtyCallback;
using kudu::consensus::OpId;
using kudu::consensus::PARTICIPANT_OP;
using kudu::consensus::PeerProxyFactory;
using kudu::consensus::RaftConfigPB;
using kudu::consensus::RaftConsensus;
using kudu::consensus::RaftPeerPB;
using kudu::consensus::RpcPeerProxyFactory;
using kudu::consensus::ServerContext;
using kudu::consensus::TimeManager;
using kudu::consensus::WRITE_OP;
using kudu::log::Log;
using kudu::log::LogAnchorRegistry;
using kudu::pb_util::SecureDebugString;
using kudu::pb_util::SecureShortDebugString;
using kudu::rpc::Messenger;
using kudu::rpc::ResultTracker;
using kudu::tserver::ParticipantOpPB;
using kudu::tserver::ParticipantRequestPB;
using kudu::tserver::TabletServerErrorPB;
using std::deque;
using std::map;
using std::make_shared;
using std::shared_ptr;
using std::string;
using std::unique_ptr;
using std::vector;
using strings::Substitute;

namespace kudu {
namespace tablet {

TabletReplica::TabletReplica(
    scoped_refptr<TabletMetadata> meta,
    scoped_refptr<consensus::ConsensusMetadataManager> cmeta_manager,
    consensus::RaftPeerPB local_peer_pb,
    ThreadPool* apply_pool,
    ThreadPool* reload_txn_status_tablet_pool,
    TxnCoordinatorFactory* txn_coordinator_factory,
    MarkDirtyCallback cb)
    : meta_(DCHECK_NOTNULL(std::move(meta))),
      cmeta_manager_(DCHECK_NOTNULL(std::move(cmeta_manager))),
      local_peer_pb_(std::move(local_peer_pb)),
      log_anchor_registry_(new LogAnchorRegistry),
      apply_pool_(apply_pool),
      reload_txn_status_tablet_pool_(reload_txn_status_tablet_pool),
      txn_coordinator_(meta_->table_type() &&
                       *meta_->table_type() == TableTypePB::TXN_STATUS_TABLE ?
                       DCHECK_NOTNULL(txn_coordinator_factory)->Create(this) : nullptr),
      txn_coordinator_task_counter_(0),
      mark_dirty_clbk_(meta_->table_type() &&
                       *meta_->table_type() == TableTypePB::TXN_STATUS_TABLE ?
                       [this, cb](const string& reason) {
                         cb(reason);
                         this->TxnStatusReplicaStateChanged(this->tablet_id(), reason);
                       } : std::move(cb)),
      state_(NOT_INITIALIZED),
      last_status_("Tablet initializing..."),
      cdc_valve_open_(false) {
}

TabletReplica::TabletReplica()
    : apply_pool_(nullptr),
      reload_txn_status_tablet_pool_(nullptr),
      state_(SHUTDOWN),
      last_status_("Fake replica created"),
      cdc_valve_open_(false) {
}

TabletReplica::~TabletReplica() {
  // We are required to call Shutdown() before destroying a TabletReplica.
  CHECK(state_ == SHUTDOWN || state_ == FAILED)
      << "TabletReplica not fully shut down. State: "
      << TabletStatePB_Name(state_);
}

Status TabletReplica::Init(ServerContext server_ctx) {
  CHECK_EQ(NOT_INITIALIZED, state_);
  TRACE("Creating consensus instance");
  SetStatusMessage("Initializing consensus...");
  ConsensusOptions options;
  options.tablet_id = meta_->tablet_id();
  shared_ptr<RaftConsensus> consensus;
  RETURN_NOT_OK(RaftConsensus::Create(std::move(options),
                                      local_peer_pb_,
                                      cmeta_manager_,
                                      std::move(server_ctx),
                                      &consensus));
  consensus_ = std::move(consensus);
  set_state(INITIALIZED);
  SetStatusMessage("Initialized. Waiting to start...");
  return Status::OK();
}

Status TabletReplica::Start(
    const ConsensusBootstrapInfo& bootstrap_info,
    shared_ptr<Tablet> tablet,
    clock::Clock* clock,
    shared_ptr<Messenger> messenger,
    scoped_refptr<ResultTracker> result_tracker,
    scoped_refptr<Log> log,
    consensus::MultiRaftManager* multi_raft_manager,
    ThreadPool* prepare_pool,
    DnsResolver* resolver) {
  DCHECK(tablet) << "A TabletReplica must be provided with a Tablet";
  DCHECK(log) << "A TabletReplica must be provided with a Log";

  {
    std::lock_guard state_change_guard(state_change_lock_);

    scoped_refptr<MetricEntity> metric_entity;
    unique_ptr<PeerProxyFactory> peer_proxy_factory;
    unique_ptr<TimeManager> time_manager;
    shared_ptr<Tablet> started_tablet;
    {
      std::lock_guard l(lock_);
      CHECK_EQ(BOOTSTRAPPING, state_);

      tablet_ = DCHECK_NOTNULL(std::move(tablet));
      clock_ = DCHECK_NOTNULL(clock);
      messenger_ = DCHECK_NOTNULL(std::move(messenger));
      result_tracker_ = std::move(result_tracker); // Passed null in tablet_replica-test
      log_ = DCHECK_NOTNULL(log); // Not moved because it's passed to RaftConsensus::Start() below.

      metric_entity = tablet_->GetMetricEntity();
      prepare_pool_token_ = prepare_pool->NewTokenWithMetrics(
          ThreadPool::ExecutionMode::SERIAL,
          {
              METRIC_op_prepare_queue_length.Instantiate(metric_entity),
              METRIC_op_prepare_queue_time.Instantiate(metric_entity),
              METRIC_op_prepare_run_time.Instantiate(metric_entity)
          });
      cdc_barrier_forced_releases_ =
          METRIC_cdc_barrier_forced_releases.Instantiate(metric_entity);

      if (tablet_->metrics() != nullptr) {
        TRACE("Starting instrumentation");
        op_tracker_.StartInstrumentation(tablet_->GetMetricEntity());

        METRIC_on_disk_size.InstantiateFunctionGauge(
            tablet_->GetMetricEntity(), [this]() { return this->OnDiskSize(); })
            ->AutoDetach(&metric_detacher_);
        METRIC_state.InstantiateFunctionGauge(
            tablet_->GetMetricEntity(), [this]() { return this->StateName(); })
            ->AutoDetach(&metric_detacher_);
        if (tablet_->metadata()->supports_live_row_count()) {
          METRIC_live_row_count.InstantiateFunctionGauge(
              tablet_->GetMetricEntity(), [this]() { return this->CountLiveRowsNoFail(); })
              ->AutoDetach(&metric_detacher_);
        } else {
          METRIC_live_row_count.InstantiateInvalid(tablet_->GetMetricEntity(), 0);
        }

        // CDC retention-cost gauges. They are sampled by the metrics
        // reader and are not on any write or GC hot path. They AutoDetach
        // before log_/consensus_/tablet_ are destroyed (metric_detacher_ is
        // the first member destroyed; see the NOTE in tablet_replica.h).

        // Bytes of WAL pinned by the CDC retention barrier: 0 while the CDC
        // retention valve is open, since GetRetentionIndexes() then ignores
        // the barrier. The valve conditions are not evaluated here, so a
        // scrape has no side effects.
        METRIC_cdc_wal_retained_bytes.InstantiateFunctionGauge(
            tablet_->GetMetricEntity(),
            [this]() -> int64_t {
              // The metric entity outlives Stop(), which closes the log.
              if (!CheckRunning().ok()) return 0;
              const int64_t cdc_min = meta_->cdc_min_retained_op_index();
              if (cdc_min < 0 || cdc_valve_open_.load(std::memory_order_relaxed)) {
                return 0;
              }
              return CDCRetainedBytes(consensus_->GetRetentionIndexes(), cdc_min);
            })
            ->AutoDetach(&metric_detacher_);
        METRIC_cdc_barrier_valve_open.InstantiateFunctionGauge(
            tablet_->GetMetricEntity(),
            [this]() { return cdc_valve_open_.load(std::memory_order_relaxed); })
            ->AutoDetach(&metric_detacher_);

        // Age of the CDC MVCC/UNDO history-retention floor in microseconds.
        // Snapshot tablet_ under lock_ because tablet_.reset() can race with
        // this callback during Stop() (before metric_detacher_ fires).
        METRIC_cdc_history_floor_age_micros.InstantiateFunctionGauge(
            tablet_->GetMetricEntity(),
            [this]() -> int64_t {
              shared_ptr<Tablet> t;
              {
                std::lock_guard l(lock_);
                t = tablet_;
              }
              if (!t) return 0;
              Timestamp floor = t->cdc_history_floor();
              if (floor == Timestamp(0)) return 0;
              uint64_t floor_us = kudu::clock::HybridClock::GetPhysicalValueMicros(floor);
              if (floor_us == 0) return 0;
              int64_t age = GetCurrentTimeMicros() - static_cast<int64_t>(floor_us);
              return age > 0 ? age : 0;
            })
            ->AutoDetach(&metric_detacher_);
      }
      op_tracker_.StartMemoryTracking(tablet_->mem_tracker());

      TRACE("Starting consensus");
      VLOG(2) << "T " << tablet_id() << " P " << consensus_->peer_uuid() << ": Peer starting";
      VLOG(2) << "RaftConfig before starting: " << SecureDebugString(consensus_->CommittedConfig());

      peer_proxy_factory.reset(new RpcPeerProxyFactory(messenger_, resolver));
      time_manager.reset(new TimeManager(clock_, tablet_->mvcc_manager()->GetCleanTimestamp()));
      started_tablet = tablet_;
    }

    // A CDC retention barrier update that reached this replica while it was
    // bootstrapping updated the tablet metadata only, since the tablet was not
    // published yet (see CDCServiceImpl::SetRetentionBarrier()), and the
    // tablet applied the master's history floor of the metadata when it was
    // opened, before that update. Apply it again now that the tablet is
    // published: an update that reads the tablet before this point updated
    // the metadata before, and one that reads it after applies its floor
    // itself. Without this, a release in that window would keep the floor of
    // the superblock, and so the history it pins, until the next restart.
    started_tablet->RefreshCDCMasterHistoryFloorHolder();

    // We cannot hold 'lock_' while we call RaftConsensus::Start() because it
    // may invoke TabletReplica::StartFollowerOp() during startup,
    // causing a self-deadlock. We take a ref to members protected by 'lock_'
    // before unlocking.
    RETURN_NOT_OK(consensus_->Start(
        bootstrap_info,
        std::move(peer_proxy_factory),
        log,
        multi_raft_manager,
        std::move(time_manager),
        this,
        metric_entity,
        mark_dirty_clbk_));

    std::lock_guard l(lock_);

    // If an error has been set (e.g. due to a disk failure from a separate
    // thread), error out.
    RETURN_NOT_OK(error_);

    CHECK_EQ(BOOTSTRAPPING, state_); // We are still protected by 'state_change_lock_'.
    set_state(RUNNING);
  }

  return Status::OK();
}

const string& TabletReplica::StateName() const {
  return TabletStatePB_Name(state());
}

const consensus::RaftConfigPB TabletReplica::RaftConfig() const {
  CHECK(consensus_) << "consensus is null";
  return consensus_->CommittedConfig();
}

void TabletReplica::Stop() {
  {
    std::unique_lock lock(lock_);
    if (state_ == STOPPING || state_ == STOPPED ||
        state_ == SHUTDOWN || state_ == FAILED) {
      lock.unlock();
      WaitUntilStopped();
      return;
    }
    LOG_WITH_PREFIX(INFO) << "stopping tablet replica";
    set_state(STOPPING);
  }

  WaitUntilTxnCoordinatorTasksFinished();
  std::lock_guard l(state_change_lock_);

  // Even though Tablet::Shutdown() also unregisters its ops, we have to do it here
  // to ensure that any currently running operation finishes before we proceed with
  // the rest of the shutdown sequence. In particular, a maintenance operation could
  // indirectly end up calling into the log, which we are about to shut down.
  if (tablet_) tablet_->UnregisterMaintenanceOps();
  UnregisterMaintenanceOps();

  if (consensus_) consensus_->Stop();

  // TODO(KUDU-183): Keep track of the pending tasks and send an "abort" message.
  LOG_SLOW_EXECUTION(WARNING, 1000,
      Substitute("TabletReplica: tablet $0: Waiting for Ops to complete", tablet_id())) {
    op_tracker_.WaitForAllToFinish();
  }

  if (prepare_pool_token_) {
    prepare_pool_token_->Shutdown();
  }

  if (log_) {
    WARN_NOT_OK(log_->Close(), "Error closing the Log.");
  }

  if (tablet_) {
    tablet_->Shutdown();
  }

  if (txn_coordinator_) {
    txn_coordinator_->Shutdown();
  }

  // Only mark the peer as STOPPED when all other components have shut down.
  {
    std::lock_guard lock(lock_);
    tablet_.reset();
    set_state(STOPPED);
  }

  VLOG(1) << "TabletReplica: tablet " << tablet_id() << " shut down!";
}

void TabletReplica::Shutdown() {
  Stop();
  if (consensus_) consensus_->Shutdown();
  std::lock_guard lock(lock_);
  if (state_ == SHUTDOWN || state_ == FAILED) return;
  if (!error_.ok()) {
    set_state(FAILED);
    return;
  }
  set_state(SHUTDOWN);
}

void TabletReplica::WaitUntilStopped() {
  while (true) {
    {
      std::lock_guard lock(lock_);
      if (state_ == STOPPED || state_ == SHUTDOWN || state_ == FAILED) {
        return;
      }
    }
    SleepFor(MonoDelta::FromMilliseconds(10));
  }
}

void TabletReplica::WaitUntilTxnCoordinatorTasksFinished() {
  if (!txn_coordinator_) {
    return;
  }

  while (true) {
    {
      std::lock_guard lock(lock_);
      if (txn_coordinator_task_counter_ == 0) {
        return;
      }
    }
    SleepFor(MonoDelta::FromMilliseconds(10));
  }
}

void TabletReplica::TxnStatusReplicaStateChanged(const string& tablet_id, const string& reason) {
  if (PREDICT_FALSE(!ShouldRunTxnCoordinatorStateChangedTask())) {
    return;
  }
  auto decrement_on_failure = MakeScopedCleanup([&] {
    DecreaseTxnCoordinatorTaskCounter();
  });
  CHECK_EQ(tablet_id, this->tablet_id());
  shared_ptr<RaftConsensus> consensus = shared_consensus();
  if (!consensus) {
    LOG_WITH_PREFIX(WARNING) << "Received notification of TxnStatusTablet state change "
                             << "but the raft consensus is not initialized. Tablet ID: "
                             << tablet_id << ". Reason: " << reason;
    return;
  }
  ConsensusStatePB cstate;
  Status s = consensus->ConsensusState(&cstate);
  if (PREDICT_FALSE(!s.ok())) {
    LOG_WITH_PREFIX(WARNING) << "Consensus state is not available. " << s.ToString();
    return;
  }
  LOG_WITH_PREFIX(INFO) << "TxnStatusTablet state changed. Reason: " << reason << ". "
                        << "Latest consensus state: " << SecureShortDebugString(cstate);
  RaftPeerPB::Role new_role = GetConsensusRole(permanent_uuid(), cstate);
  LOG_WITH_PREFIX(INFO) << "This TxnStatusTablet replica's current role is: "
                        << RaftPeerPB::Role_Name(new_role);

  if (new_role == RaftPeerPB::LEADER) {
    // If we're going to schedule a task, only decrement our task count when
    // that task finishes.
    decrement_on_failure.cancel();
    CHECK_OK(reload_txn_status_tablet_pool_->Submit([this] {
      txn_coordinator_->PrepareLeadershipTask();
      DecreaseTxnCoordinatorTaskCounter();
    }));
  }
}

void TabletReplica::set_state(TabletStatePB new_state) {
  switch (new_state) {
    case NOT_INITIALIZED:
      LOG(FATAL) << "Cannot transition to NOT_INITIALIZED state";
      return;
    case INITIALIZED:
      CHECK_EQ(NOT_INITIALIZED, state_);
      break;
    case BOOTSTRAPPING:
      CHECK_EQ(INITIALIZED, state_);
      break;
    case RUNNING:
      CHECK_EQ(BOOTSTRAPPING, state_);
      break;
    case STOPPING:
      CHECK_NE(STOPPED, state_);
      CHECK_NE(SHUTDOWN, state_);
      break;
    case STOPPED:
      CHECK_EQ(STOPPING, state_);
      break;
    case SHUTDOWN: [[fallthrough]];
    case FAILED:
      CHECK_EQ(STOPPED, state_) << TabletStatePB_Name(state_);
      break;
    default:
      break;
  }
  state_ = new_state;
}

Status TabletReplica::CheckRunning() const {
  {
    std::lock_guard lock(lock_);
    if (state_ != RUNNING) {
      return Status::IllegalState(Substitute("The tablet is not in a running state: $0",
                                             TabletStatePB_Name(state_)));
    }
  }
  return Status::OK();
}

bool TabletReplica::IsShuttingDown() const {
  std::lock_guard l(lock_);
  if (state_ == STOPPING || state_ == STOPPED) {
    return true;
  }
  return false;
}

Status TabletReplica::WaitUntilConsensusRunning(const MonoDelta& timeout) {
  MonoTime start(MonoTime::Now());

  int backoff_exp = 0;
  const int kMaxBackoffExp = 8;
  while (true) {
    bool has_consensus = false;
    TabletStatePB cached_state;
    {
      std::lock_guard lock(lock_);
      cached_state = state_;
      if (consensus_) {
        has_consensus = true; // consensus_ is a set-once object.
      }
    }
    if (cached_state == STOPPING || cached_state == STOPPED) {
      return Status::IllegalState(
          Substitute("The tablet is already shutting down or shutdown. State: $0",
                     TabletStatePB_Name(cached_state)));
    }
    if (cached_state == RUNNING && has_consensus && consensus_->IsRunning()) {
      break;
    }
    MonoTime now(MonoTime::Now());
    MonoDelta elapsed(now - start);
    if (elapsed > timeout) {
      return Status::TimedOut(Substitute("Raft Consensus is not running after waiting for $0: $1",
                                         elapsed.ToString(), TabletStatePB_Name(cached_state)));
    }
    SleepFor(MonoDelta::FromMilliseconds(1L << backoff_exp));
    backoff_exp = std::min(backoff_exp + 1, kMaxBackoffExp);
  }
  return Status::OK();
}

Status TabletReplica::SubmitTxnWrite(
    std::unique_ptr<WriteOpState> op_state,
    const std::function<Status(int64_t txn_id, RegisteredTxnCallback cb)>& scheduler) {
  DCHECK(op_state);
  DCHECK(op_state->request()->has_txn_id());

  RETURN_NOT_OK(CheckRunning());
  op_state->SetResultTracker(result_tracker_);

  const int64_t txn_id = op_state->request()->txn_id();
  shared_ptr<TxnOpDispatcher> dispatcher;
  {
    std::lock_guard guard(txn_op_dispatchers_lock_);
    dispatcher = LookupOrEmplace(
        &txn_op_dispatchers_,
        txn_id,
        std::make_shared<TxnOpDispatcher>(
            this, FLAGS_tablet_max_pending_txn_write_ops));
  }
  return dispatcher->Dispatch(std::move(op_state), scheduler);
}

Status TabletReplica::UnregisterTxnOpDispatcher(int64_t txn_id,
                                                bool abort_pending_ops) {
  Status unregister_status;
  VLOG(3) << Substitute(
      "received request to unregister TxnOpDispatcher (txn ID $0)", txn_id);
  std::lock_guard guard(txn_op_dispatchers_lock_);
  auto it = txn_op_dispatchers_.find(txn_id);
  // It might happen that TxnOpDispatcher isn't there, and that's completely
  // fine. One possible scenario that might lead to such condition is:
  //   * There was a change in replica leadership, and the former leader replica
  //     received all the write requests in the scope of the transaction, while
  //     this new leader replica hasn't received any since its start. Now this
  //     replica is receiving BEGIN_COMMIT transaction coordination request
  //     for the participant (i.e. for the tablet) from TxnStatusManager.
  if (it != txn_op_dispatchers_.end()) {
    auto& dispatcher = it->second;
    unregister_status = dispatcher->MarkUnregistered();
    if (abort_pending_ops) {
      dispatcher->Cancel(Status::Aborted("operation has been aborted"),
                         TabletServerErrorPB::TXN_ILLEGAL_STATE);
      unregister_status = Status::OK();
    }
    if (unregister_status.ok()) {
      txn_op_dispatchers_.erase(it);
    }
    VLOG(1) << Substitute("TxnOpDispatcher (txn ID $0) unregistration: $1",
                          txn_id, unregister_status.ToString());
  }
  return unregister_status;
}

Status TabletReplica::SubmitWrite(unique_ptr<WriteOpState> op_state,
                                  MonoTime deadline) {
  RETURN_NOT_OK(CheckRunning());

  op_state->SetResultTracker(result_tracker_);
  unique_ptr<WriteOp> op(new WriteOp(std::move(op_state), consensus::LEADER));
  shared_ptr<OpDriver> driver;
  {
    // Registering the op in the op tracker under the lock lets a reader of
    // a dropped tablet's ops tell that no more writes come.
    std::shared_lock l(dropped_tablet_lock_);
    if (PREDICT_FALSE(meta_->cdc_tablet_dropped())) {
      return Status::NotFound(Substitute(
          "the range partition of tablet $0 was dropped", tablet_id()));
    }
    RETURN_NOT_OK(NewLeaderOpDriver(std::move(op), &driver, deadline));
  }
  driver->ExecuteAsync();
  return Status::OK();
}

bool TabletReplica::RejectWritesOfDroppedTablet() {
  std::lock_guard l(dropped_tablet_lock_);
  return meta_->SetCDCTabletDropped();
}

bool TabletReplica::rejects_writes_of_dropped_tablet() const {
  return meta_->cdc_tablet_dropped();
}

Status TabletReplica::SubmitTxnParticipantOp(std::unique_ptr<ParticipantOpState> op_state) {
  RETURN_NOT_OK(CheckRunning());

  op_state->SetResultTracker(result_tracker_);
  unique_ptr<ParticipantOp> op(new ParticipantOp(std::move(op_state), consensus::LEADER));
  shared_ptr<OpDriver> driver;
  RETURN_NOT_OK(NewLeaderOpDriver(std::move(op), &driver, MonoTime::Max()));
  driver->ExecuteAsync();
  return Status::OK();
}

Status TabletReplica::SubmitAlterSchema(unique_ptr<AlterSchemaOpState> state,
                                        MonoTime deadline) {
  RETURN_NOT_OK(CheckRunning());

  unique_ptr<AlterSchemaOp> op(
      new AlterSchemaOp(std::move(state), consensus::LEADER));
  shared_ptr<OpDriver> driver;
  RETURN_NOT_OK(NewLeaderOpDriver(std::move(op), &driver, deadline));
  driver->ExecuteAsync();
  return Status::OK();
}

void TabletReplica::GetTabletStatusPB(TabletStatusPB* status_pb_out) const {
  DCHECK(status_pb_out != nullptr);
  {
    std::lock_guard lock(lock_);
    status_pb_out->set_state(state_);
    status_pb_out->set_last_status(last_status_);
  }
  const string& tablet_id = meta_->tablet_id();
  status_pb_out->set_tablet_id(tablet_id);
  status_pb_out->set_table_name(meta_->table_name());
  status_pb_out->set_table_id(meta_->table_id());
  meta_->partition().ToPB(status_pb_out->mutable_partition());
  status_pb_out->set_tablet_data_state(meta_->tablet_data_state());
  status_pb_out->set_estimated_on_disk_size(OnDiskSize());
  // There are circumstances where the call to 'FindDataDirsByTabletId' may
  // fail, like if the tablet is tombstoned or failed. It's alright to return
  // an empty 'data_dirs' in this case-- the state and last status will inform
  // the caller.
  vector<string> data_dirs;
  ignore_result(
      meta_->fs_manager()->dd_manager()->FindDataDirsByTabletId(tablet_id,
                                                                &data_dirs));
  for (auto& dir : data_dirs) {
    status_pb_out->add_data_dirs(std::move(dir));
  }
}

void TabletReplica::RunLogGC() {
  if (PREDICT_FALSE(!CheckRunning().ok())) {
    return;
  }
  int32_t num_gced;
  const auto s = log_->GC(GetRetentionIndexes(), &num_gced);
  if (PREDICT_FALSE(!s.ok())) {
    LOG(ERROR) << LogPrefix() << "unexpected error while running log GC: " << s.ToString();
  } else if (num_gced > 0) {
    // The schemas of the ops that are no longer in the WAL are not needed.
    const int64_t min_index = log_->reader()->GetMinReplicateIndex();
    if (min_index > 0) {
      meta_->TrimSchemaHistory(min_index);
    }
  }
}

void TabletReplica::SetBootstrapping() {
  std::lock_guard lock(lock_);
  set_state(BOOTSTRAPPING);
}

void TabletReplica::SetStatusMessage(string status) {
  std::lock_guard lock(lock_);
  last_status_ = std::move(status);
}

string TabletReplica::last_status() const {
  std::lock_guard lock(lock_);
  return last_status_;
}

void TabletReplica::SetError(const Status& error) {
  std::lock_guard lock(lock_);
  CHECK(!error.ok());
  error_ = error;
  last_status_ = error.ToString();
}

string TabletReplica::HumanReadableState() const {
  std::lock_guard lock(lock_);
  TabletDataState data_state = meta_->tablet_data_state();
  // If failed, any number of things could have gone wrong.
  if (state_ == FAILED) {
    return Substitute("$0 ($1): $2", TabletStatePB_Name(state_),
                      TabletDataState_Name(data_state),
                      error_.ToString());
  // If it's copying, or tombstoned, that is the important thing
  // to show.
  } else if (data_state != TABLET_DATA_READY) {
    return TabletDataState_Name(data_state);
  }
  // Otherwise, the tablet's data is in a "normal" state, so we just display
  // the runtime state (BOOTSTRAPPING, RUNNING, etc).
  return TabletStatePB_Name(state_);
}

void TabletReplica::GetInFlightOps(Op::TraceType trace_type,
                                   vector<consensus::OpStatusPB>* out) const {
  const auto pending_ops = op_tracker_.GetPendingOps();
  for (const auto& driver : pending_ops) {
    if (driver->state() != nullptr) {
      consensus::OpStatusPB status_pb;
      status_pb.mutable_op_id()->CopyFrom(driver->GetOpId());
      switch (driver->op_type()) {
        case Op::WRITE_OP:
          status_pb.set_op_type(consensus::WRITE_OP);
          break;
        case Op::ALTER_SCHEMA_OP:
          status_pb.set_op_type(consensus::ALTER_SCHEMA_OP);
          break;
        case Op::PARTICIPANT_OP:
          status_pb.set_op_type(consensus::PARTICIPANT_OP);
          break;
      }
      status_pb.set_description(driver->ToString());
      int64_t running_for_micros =
          (MonoTime::Now() - driver->start_time()).ToMicroseconds();
      status_pb.set_running_for_micros(running_for_micros);
      if (trace_type == Op::TRACE_OPS) {
        status_pb.set_trace_buffer(driver->trace()->DumpToString());
      }
      out->push_back(status_pb);
    }
  }
}

log::RetentionIndexes TabletReplica::GetRetentionIndexes() const {
  // Let consensus set a minimum index that should be anchored.
  // This ensures that we:
  //   (a) don't GC any operations which are still in flight
  //   (b) don't GC any operations that are needed to catch up lagging peers.
  log::RetentionIndexes ret = consensus_->GetRetentionIndexes();
  VLOG_WITH_PREFIX(4) << "Log GC: With Consensus retention: "
                      << Substitute("{dur: $0, peers: $1}", ret.for_durability, ret.for_peers);

  // CDC retention. A tablet is CDC-enabled iff a retention barrier is currently
  // persisted (the master pushes one to every replica while a stream is active and
  // clears it on release). The barrier is read straight from the tablet metadata,
  // so it is honored on the very first GC after a restart or leader change,
  // without waiting for the master's next maintenance pass. It is the only
  // long-lived CDC retention: the CDC service anchors the WAL only for the
  // duration of a read, so no LogAnchorRegistry anchor below re-pins the WAL
  // while the CDC retention valve is open.
  const int64_t cdc_min_op_index = meta_->cdc_min_retained_op_index();
  if (cdc_min_op_index >= 0) {
    if (!CDCRetentionValveOpen(ret, cdc_min_op_index)) {
      ret = ApplyCDCRetention(ret, cdc_min_op_index);
    }
  } else {
    cdc_valve_open_.store(false, std::memory_order_relaxed);
    ReleaseCDCHistoryOnLowDiskSpace();
  }

  // If we never have written to the log, no need to proceed.
  if (ret.for_durability == 0) return ret;

  // Next, we interrogate the anchor registry.
  // Returns OK if minimum known, NotFound if no anchors are registered.
  {
    int64_t min_anchor_index;
    Status s = log_anchor_registry_->GetEarliestRegisteredLogIndex(&min_anchor_index);
    if (PREDICT_FALSE(!s.ok())) {
      DCHECK(s.IsNotFound()) << "Unexpected error calling LogAnchorRegistry: " << s.ToString();
    } else {
      ret.for_durability = std::min(ret.for_durability, min_anchor_index);
    }
  }
  VLOG_WITH_PREFIX(4) << "Log GC: With Anchor retention: "
                      << Substitute("{dur: $0, peers: $1}", ret.for_durability, ret.for_peers);

  // Next, interrogate the OpTracker.
  const auto pending_ops = op_tracker_.GetPendingOps();
  for (const auto& driver : pending_ops) {
    OpId op_id = driver->GetOpId();
    // A op which doesn't have an opid hasn't been submitted for replication yet and
    // thus has no need to anchor the log.
    if (op_id.IsInitialized()) {
      ret.for_durability = std::min(ret.for_durability, op_id.index());
    }
  }
  VLOG_WITH_PREFIX(4) << "Log GC: With Op retention: "
                      << Substitute("{dur: $0, peers: $1}", ret.for_durability, ret.for_peers);

  return ret;
}

log::RetentionIndexes TabletReplica::ApplyCDCRetention(log::RetentionIndexes raft_ret,
                                                       int64_t cdc_min_op_index) {
  // (a) WAL index floor: never GC below the barrier the master computed from
  // the durable consumer checkpoints.
  raft_ret.for_durability = std::min(raft_ret.for_durability, cdc_min_op_index);
  // (b) Hard time-based WAL floor: retain any segment younger than
  // --cdc_wal_retention_secs. Enforced in GetPrefixSizeToGC() against the
  // segment footer's wall-clock close time, so it does not depend on any op
  // index or on polling.
  if (FLAGS_cdc_wal_retention_secs > 0) {
    raft_ret.cdc_wal_retention_deadline_micros =
        GetCurrentTimeMicros() -
        static_cast<int64_t>(FLAGS_cdc_wal_retention_secs) * 1000000L;
  }
  return raft_ret;
}

int64_t TabletReplica::CDCRetainedBytes(const log::RetentionIndexes& raft_ret,
                                        int64_t cdc_min_op_index) const {
  // The log can still be closed concurrently with this call.
  int64_t gcable_raft = 0;
  int64_t gcable_cdc = 0;
  if (!log_ ||
      !log_->TryGetGCableDataSize(raft_ret, &gcable_raft).ok() ||
      !log_->TryGetGCableDataSize(ApplyCDCRetention(raft_ret, cdc_min_op_index),
                                  &gcable_cdc).ok()) {
    return 0;
  }
  return std::max<int64_t>(0, gcable_raft - gcable_cdc);
}

string TabletReplica::CDCLowDiskSpaceReason() const {
  // Release the barrier before the next WAL segment allocation fails, i.e.
  // while the free space is still above the WAL reservation
  // (--fs_wal_dir_reserved_bytes) by --cdc_stop_retaining_min_disk_mb, and by
  // at least two segments.
  const int64_t min_disk_mb = FLAGS_cdc_stop_retaining_min_disk_mb;
  if (min_disk_mb <= 0) {
    return "";
  }
  constexpr int64_t kMiB = 1024 * 1024;
  const int64_t headroom_bytes =
      std::max(min_disk_mb > std::numeric_limits<int64_t>::max() / kMiB
                   ? std::numeric_limits<int64_t>::max() : min_disk_mb * kMiB,
               2 * FLAGS_log_segment_size_mb * kMiB);
  const Status s = env_util::VerifySufficientDiskSpace(
      meta_->fs_manager()->GetEnv(), meta_->fs_manager()->GetTabletWalDir(tablet_id()),
      headroom_bytes, FLAGS_fs_wal_dir_reserved_bytes, /*available_bytes=*/nullptr);
  if (s.IsIOError() && s.posix_code() == ENOSPC) {
    return Substitute("low disk space (--cdc_stop_retaining_min_disk_mb=$0): $1",
                      min_disk_mb, s.message().ToString());
  }
  return "";
}

void TabletReplica::ReleaseCDCHistoryOnLowDiskSpace() const {
  // Most tablets hold no CDC history floor: check that first, so they do not
  // pay for a disk space check on every evaluation.
  std::shared_ptr<Tablet> tablet = shared_tablet();
  if (!tablet || tablet->cdc_history_floor() == Timestamp(0)) {
    return;
  }
  const string reason = CDCLowDiskSpaceReason();
  if (reason.empty()) {
    return;
  }
  // A snapshot session pins the floor again on its next page, so this may
  // repeat on every evaluation while the disk space stays low.
  KLOG_EVERY_N_SECS(WARNING, 60) << LogPrefix() << Substitute(
      "CDC: no longer retaining UNDO history: $0", reason);
  meta_->ClearCDCHistorySafeTime();
  tablet->ClearCDCHistoryFloorHolders();
}

bool TabletReplica::CDCRetentionValveOpen(const log::RetentionIndexes& raft_ret,
                                          int64_t cdc_min_op_index) const {
  // The conditions below release the barrier. The age, lease and bytes
  // conditions only apply when the barrier actually pins WAL, i.e. lies below
  // the Raft durability floor; disk pressure applies regardless, since it also
  // releases the UNDO history.
  const bool pins_wal = cdc_min_op_index < raft_ret.for_durability;
  string reason;

  // Disk pressure.
  reason = CDCLowDiskSpaceReason();

  // Barrier age: the master has not set or refreshed the barrier for more than
  // --cdc_max_wal_retention_secs, measured with a monotonic clock. A healthy
  // master refreshes the barrier at least every
  // --cdc_barrier_refresh_interval_ms, so this triggers only when the master
  // has been partitioned or stopped for an extended time. A restart resets the
  // clock; --cdc_barrier_lease_secs covers that.
  const int64_t max_retain_secs = FLAGS_cdc_max_wal_retention_secs;
  if (reason.empty() && pins_wal && max_retain_secs > 0) {
    const MonoDelta age = MonoTime::Now() - meta_->cdc_barrier_refresh_monotime();
    if (age > MonoDelta::FromSeconds(max_retain_secs)) {
      reason = Substitute("the master has not refreshed the barrier for $0 "
                          "(--cdc_max_wal_retention_secs=$1)",
                          age.ToString(), max_retain_secs);
    }
  }

  // Barrier lease: like the age ceiling, but measured against the persisted
  // wall-clock refresh time, so a restart does not extend it.
  const int64_t lease_secs = FLAGS_cdc_barrier_lease_secs;
  const int64_t refreshed_us = meta_->cdc_barrier_refresh_micros();
  if (reason.empty() && pins_wal && lease_secs > 0 && refreshed_us > 0) {
    const int64_t since_refresh_us = GetCurrentTimeMicros() - refreshed_us;
    if (since_refresh_us > lease_secs * 1000000LL) {
      reason = Substitute("the master has not refreshed the barrier for $0 secs "
                          "(--cdc_barrier_lease_secs=$1)",
                          since_refresh_us / 1000000LL, lease_secs);
    }
  }

  // Retained bytes: the barrier and the time floor retain more WAL than
  // --cdc_max_wal_retention_bytes.
  const int64_t max_retain_bytes = FLAGS_cdc_max_wal_retention_bytes;
  if (reason.empty() && pins_wal && max_retain_bytes > 0) {
    const int64_t retained = CDCRetainedBytes(raft_ret, cdc_min_op_index);
    if (retained > max_retain_bytes) {
      reason = Substitute("it retains $0 bytes of WAL (--cdc_max_wal_retention_bytes=$1)",
                          retained, max_retain_bytes);
    }
  }

  const bool open = !reason.empty();
  bool was_open = !open;
  if (cdc_valve_open_.compare_exchange_strong(was_open, open,
                                              std::memory_order_relaxed)) {
    // A transition. Count and log it once, not on every evaluation:
    // GetRetentionIndexes() also runs from the maintenance manager's stats
    // path, several times a second.
    if (open) {
      if (cdc_barrier_forced_releases_) {
        cdc_barrier_forced_releases_->Increment();
      }
      LOG_WITH_PREFIX(WARNING) << Substitute(
          "CDC: no longer retaining WAL and UNDO history for the retention barrier "
          "at op index $0: $1", cdc_min_op_index, reason);
    } else {
      LOG_WITH_PREFIX(INFO) << Substitute(
          "CDC: retaining WAL and UNDO history for the retention barrier at op "
          "index $0 again", cdc_min_op_index);
    }
  }
  if (open) {
    // Release the MVCC/UNDO history floor too. Skipping only the WAL clamp
    // would leave the valve half-open: WAL GC resumes but
    // GetTabletAncientHistoryMark() keeps clamping the AHM to the stale
    // history floor, so compaction/flush-UNDO GC cannot reclaim rowset history
    // during the very disk-full event the valve exists to relieve. Every floor
    // holder is dropped (the master's and the local sessions'), and so is the
    // persisted floor, so a restart does not re-pin it; the next superblock
    // flush persists the clear. A master push or a CDC session may re-raise
    // the floor while the valve is open, so it is cleared again on every
    // evaluation, which does nothing once the floor is clear. A subsequently
    // GC'd FULL/snapshot consumer receives HISTORY_EXPIRED (or
    // SNAPSHOT_SESSION_LOST), mirroring the WAL_EXPIRED of the WAL side.
    meta_->ClearCDCHistorySafeTime();
    if (std::shared_ptr<Tablet> tablet = shared_tablet()) {
      if (tablet->cdc_history_floor() != Timestamp(0)) {
        tablet->ClearCDCHistoryFloorHolders();
      }
    }
  }
  return open;
}

Status TabletReplica::GetReplaySizeMap(map<int64_t, int64_t>* replay_size_map) const {
  RETURN_NOT_OK(CheckRunning());
  log_->GetReplaySizeMap(replay_size_map);
  return Status::OK();
}

Status TabletReplica::GetGCableDataSize(int64_t* retention_size) const {
  RETURN_NOT_OK(CheckRunning());
  *retention_size = log_->GetGCableDataSize(GetRetentionIndexes());
  return Status::OK();
}

Status TabletReplica::StartFollowerOp(const scoped_refptr<ConsensusRound>& round) {
  {
    std::lock_guard lock(lock_);
    if (state_ != RUNNING && state_ != BOOTSTRAPPING) {
      return Status::IllegalState(TabletStatePB_Name(state_));
    }
  }

  consensus::ReplicateMsg* replicate_msg = round->replicate_msg();
  DCHECK(replicate_msg->has_timestamp());
  unique_ptr<Op> op;
  switch (replicate_msg->op_type()) {
    case WRITE_OP:
    {
      DCHECK(replicate_msg->has_write_request()) << "WRITE_OP replica"
          " op must receive a WriteRequestPB";
      unique_ptr<WriteOpState> op_state(
          new WriteOpState(
              this,
              &replicate_msg->write_request(),
              replicate_msg->has_request_id() ? &replicate_msg->request_id() : nullptr));
      op_state->SetResultTracker(result_tracker_);
      op.reset(new WriteOp(std::move(op_state), consensus::FOLLOWER));
      break;
    }
    case PARTICIPANT_OP:
    {
      DCHECK(replicate_msg->has_participant_request()) << "PARTICIPANT_OP replica"
          " op must receive an ParticipantRequestPB";
      unique_ptr<ParticipantOpState> op_state(
          new ParticipantOpState(
              this,
              tablet_->txn_participant(),
              &replicate_msg->participant_request()));
      op_state->SetResultTracker(result_tracker_);
      op.reset(new ParticipantOp(std::move(op_state), consensus::FOLLOWER));
      break;
    }
    case ALTER_SCHEMA_OP:
    {
      DCHECK(replicate_msg->has_alter_schema_request()) << "ALTER_SCHEMA_OP replica"
          " op must receive an AlterSchemaRequestPB";
      unique_ptr<AlterSchemaOpState> op_state(
          new AlterSchemaOpState(this, &replicate_msg->alter_schema_request(),
                                 nullptr));
      op.reset(
          new AlterSchemaOp(std::move(op_state), consensus::FOLLOWER));
      break;
    }
    default:
      LOG(FATAL) << "Unsupported Operation Type";
  }

  // TODO(todd) Look at wiring the stuff below on the driver
  OpState* state = op->state();
  state->set_consensus_round(round);

  shared_ptr<OpDriver> driver;
  RETURN_NOT_OK(NewFollowerOpDriver(std::move(op), &driver));

  // A weak pointer is required to avoid a refcount cycle.
  // TODO(aserbin): is the comment above still relevant?
  std::weak_ptr<OpDriver> wp(driver);
  state->consensus_round()->SetConsensusReplicatedCallback(
      [wp = std::move(wp)](const Status& s) {
        shared_ptr<OpDriver> sp(wp.lock());
        if (PREDICT_TRUE(sp)) {
          sp->ReplicationFinished(s);
        } else {
          // TODO(aserbin): is this even possible?
          LOG(DFATAL) << "OpDriver isn't around: has ReplicationFinished() "
                         "been called already?";
        }
      });

  driver->ExecuteAsync();
  return Status::OK();
}

void TabletReplica::FinishConsensusOnlyRound(ConsensusRound* round) {
  consensus::ReplicateMsg* replicate_msg = round->replicate_msg();
  consensus::OperationType op_type = replicate_msg->op_type();

  // The timestamp of a Raft no-op used to assert term leadership is guaranteed
  // to be lower than the timestamps of writes in the same terms and those
  // thereafter. As such, we are able to bump the MVCC safe time with the
  // timestamps of such no-ops, as further op timestamps are
  // guaranteed to be higher than them.
  //
  // It is important for MVCC safe time updates to be serialized with respect
  // to ops. To ensure that we only advance the safe time with the
  // no-op of term N after all ops of term N-1 have been prepared, we
  // run the adjustment function on the prepare thread, which is the same
  // mechanism we use to serialize ops.
  //
  // If the 'timestamp_in_opid_order' flag is unset, the no-op is assumed to be
  // the Raft leadership no-op from a version of Kudu that only supported creating
  // a no-op to assert a new leadership term, in which case it would be in order.
  if (op_type == consensus::NO_OP &&
      (!replicate_msg->noop_request().has_timestamp_in_opid_order() ||
       replicate_msg->noop_request().timestamp_in_opid_order()) &&
      PREDICT_TRUE(FLAGS_prevent_kudu_2233_corruption)) {
    DCHECK(replicate_msg->has_noop_request());
    int64_t ts = replicate_msg->timestamp();
    // We are guaranteed that the prepare pool token is running now because
    // TabletReplica::Stop() stops RaftConsensus before it stops the prepare
    // pool token and this callback is invoked while the RaftConsensus lock is
    // held.
    CHECK_OK(prepare_pool_token_->Submit([this, ts] {
      std::lock_guard l(lock_);
      if (state_ == RUNNING || state_ == BOOTSTRAPPING) {
        tablet_->mvcc_manager()->AdjustNewOpLowerBound(Timestamp(ts));
      }
    }));
  }
}

Status TabletReplica::NewLeaderOpDriver(unique_ptr<Op> op,
                                        shared_ptr<OpDriver>* driver,
                                        MonoTime deadline) {
  auto op_driver = OpDriver::make_shared(
      &op_tracker_,
      consensus_.get(),
      log_.get(),
      prepare_pool_token_.get(),
      apply_pool_,
      &op_order_verifier_,
      deadline);
  RETURN_NOT_OK(op_driver->Init(std::move(op), consensus::LEADER));
  *driver = std::move(op_driver);

  return Status::OK();
}

Status TabletReplica::NewFollowerOpDriver(unique_ptr<Op> op,
                                          shared_ptr<OpDriver>* driver) {
  auto op_driver = OpDriver::make_shared(
      &op_tracker_,
      consensus_.get(),
      log_.get(),
      prepare_pool_token_.get(),
      apply_pool_,
      &op_order_verifier_);
  RETURN_NOT_OK(op_driver->Init(std::move(op), consensus::FOLLOWER));
  *driver = std::move(op_driver);

  return Status::OK();
}

void TabletReplica::RegisterMaintenanceOps(MaintenanceManager* maint_mgr) {
  // Taking state_change_lock_ ensures that we don't shut down concurrently with
  // this last start-up task.
  std::lock_guard state_change_lock(state_change_lock_);

  if (state() != RUNNING) {
    LOG(WARNING) << "Not registering maintenance operations for " << tablet_
                 << ": tablet not in RUNNING state";
    return;
  }

  vector<unique_ptr<MaintenanceOp>> maintenance_ops;

  maintenance_ops.emplace_back(new FlushMRSOp(this));
  maint_mgr->RegisterOp(maintenance_ops.back().get());

  maintenance_ops.emplace_back(new FlushDeltaMemStoresOp(this));
  maint_mgr->RegisterOp(maintenance_ops.back().get());

  maintenance_ops.emplace_back(new LogGCOp(this));
  maint_mgr->RegisterOp(maintenance_ops.back().get());

  std::shared_ptr<Tablet> tablet;
  {
    std::lock_guard l(lock_);
    DCHECK(maintenance_ops_.empty());
    maintenance_ops_ = std::move(maintenance_ops);
    tablet = tablet_;
  }
  tablet->RegisterMaintenanceOps(maint_mgr);
}

void TabletReplica::CancelMaintenanceOpsForTests() {
  std::lock_guard l(lock_);
  for (auto& op : maintenance_ops_) {
    op->CancelAndDisable();
  }
}

void TabletReplica::UnregisterMaintenanceOps() {
  DCHECK(state_change_lock_.is_locked());
  decltype(maintenance_ops_) ops;
  {
    std::lock_guard l(lock_);
    ops = std::move(maintenance_ops_);
    maintenance_ops_.clear();
  }
  for (auto& op : ops) {
    op->Unregister();
  }
}

size_t TabletReplica::OnDiskSize() const {
  size_t ret = 0;

  // Consensus metadata.
  if (consensus_ != nullptr) {
    ret += consensus_->MetadataOnDiskSize();
  }

  shared_ptr<Tablet> tablet;
  scoped_refptr<Log> log;
  {
    std::lock_guard l(lock_);
    tablet = tablet_;
    log = log_;
  }
  if (tablet) {
    ret += tablet->OnDiskSize();
  }
  if (log) {
    ret += log->OnDiskSize();
  }
  return ret;
}

Status TabletReplica::CountLiveRows(uint64_t* live_row_count) const {
  shared_ptr<Tablet> tablet;
  {
    std::lock_guard l(lock_);
    tablet = tablet_;
  }

  if (!tablet) {
    return Status::IllegalState("The tablet is shutdown.");
  }

  return tablet->CountLiveRows(live_row_count);
}

uint64_t TabletReplica::CountLiveRowsNoFail() const {
  uint64_t live_row_count = 0;
  ignore_result(CountLiveRows(&live_row_count));
  return live_row_count;
}

void TabletReplica::UpdateTabletStats(vector<string>* dirty_tablets) {
  // It's necessary to check the state before visiting the "consensus_".
  if (RUNNING != state()) {
    return;
  }

  ReportedTabletStatsPB pb;
  pb.set_on_disk_size(OnDiskSize());
  uint64_t live_row_count;
  Status s = CountLiveRows(&live_row_count);
  if (s.ok()) {
    pb.set_live_row_count(live_row_count);
  }

  // We cannot hold 'lock_' while calling RaftConsensus::role() because
  // it may invoke TabletReplica::StartFollowerOp() and lead to
  // a deadlock.
  RaftPeerPB::Role role = consensus_->role();

  std::lock_guard l(lock_);
  if (stats_pb_.on_disk_size() != pb.on_disk_size() ||
      stats_pb_.live_row_count() != pb.live_row_count()) {
    if (consensus::RaftPeerPB_Role_LEADER == role) {
      dirty_tablets->emplace_back(tablet_id());
    }
    stats_pb_ = std::move(pb);
  }
}

ReportedTabletStatsPB TabletReplica::GetTabletStats() const {
  std::lock_guard l(lock_);
  return stats_pb_;
}

bool TabletReplica::ShouldRunTxnCoordinatorStalenessTask() {
  if (!txn_coordinator_) {
    return false;
  }
  std::lock_guard l(lock_);
  if (state_ != RUNNING) {
    LOG(WARNING) << Substitute("The tablet is not running. State: $0",
                               TabletStatePB_Name(state_));
    return false;
  }
  txn_coordinator_task_counter_++;
  return true;
}

bool TabletReplica::ShouldRunTxnCoordinatorStateChangedTask() {
  if (!txn_coordinator_) {
    return false;
  }
  std::lock_guard l(lock_);
  // We only check if the tablet is shutting down here, since replica
  // state change can happen even when the tablet is not running yet.
  if (state_ == STOPPING || state_ == STOPPED) {
    LOG(WARNING) << Substitute("The tablet is already shutting down or shutdown. State: $0",
                               TabletStatePB_Name(state_));
    return false;
  }
  txn_coordinator_task_counter_++;
  return true;
}

void TabletReplica::DecreaseTxnCoordinatorTaskCounter() {
  DCHECK(txn_coordinator_);
  std::lock_guard l(lock_);
  txn_coordinator_task_counter_--;
  DCHECK_GE(txn_coordinator_task_counter_, 0);
}

class ParticipantBeginTxnCallback : public OpCompletionCallback {
 public:
  ParticipantBeginTxnCallback(RegisteredTxnCallback cb,
                              unique_ptr<ParticipantRequestPB> req)
      : cb_(std::move(cb)),
        req_(std::move(req)),
        txn_id_(req_->op().txn_id()) {
    DCHECK(req_->has_tablet_id());
    DCHECK(req_->has_op());
    DCHECK(req_->op().has_txn_id());
    DCHECK(req_->op().has_type());
    DCHECK_EQ(ParticipantOpPB::BEGIN_TXN, req_->op().type());
    DCHECK_LE(0, txn_id_);
  }

  void OpCompleted() override {
    if (status_.IsIllegalState() &&
        code_ == TabletServerErrorPB::TXN_OP_ALREADY_APPLIED) {
      // This is the case of duplicate calls to TxnStatusManager to begin
      // transaction for a participant tablet. Those calls may happen if a
      // a transactional write request arrives to a tablet server which
      // hasn't yet served a write request in the context of the specified
      // transaction.
      return cb_(Status::OK(), TabletServerErrorPB::UNKNOWN_ERROR);
    }
    return cb_(status_, code_);
  }

 private:
  RegisteredTxnCallback cb_;
  unique_ptr<ParticipantRequestPB> req_;
  const int64_t txn_id_;
};

void TabletReplica::BeginTxnParticipantOp(int64_t txn_id, RegisteredTxnCallback began_txn_cb) {
  auto s = CheckRunning();
  if (PREDICT_FALSE(!s.ok())) {
    return began_txn_cb(s, TabletServerErrorPB::UNKNOWN_ERROR);
  }

  unique_ptr<ParticipantRequestPB> req(new ParticipantRequestPB);
  req->set_tablet_id(tablet_id());
  {
    ParticipantOpPB op_pb;
    op_pb.set_txn_id(txn_id);
    op_pb.set_type(ParticipantOpPB::BEGIN_TXN);
    *req->mutable_op() = std::move(op_pb);
  }
  unique_ptr<ParticipantOpState> op_state(
      new ParticipantOpState(this, tablet()->txn_participant(), req.get()));
  op_state->set_completion_callback(unique_ptr<OpCompletionCallback>(
      new ParticipantBeginTxnCallback(began_txn_cb, std::move(req))));
  s = SubmitTxnParticipantOp(std::move(op_state));
  VLOG(3) << Substitute(
      "submitting BEGIN_TXN for participant $0 (txn ID $1): $2",
      tablet_id(), txn_id, s.ToString());
  if (PREDICT_FALSE(!s.ok())) {
    // Now it's time to respond with appropriate error status to the RPCs
    // corresponding to the pending write operations.
    return began_txn_cb(s, TabletServerErrorPB::UNKNOWN_ERROR);
  }
}

void TabletReplica::MakeUnavailable(const Status& error) {
  std::shared_ptr<Tablet> tablet;
  {
    std::lock_guard lock(lock_);
    tablet = tablet_;
    for (auto& op : maintenance_ops_) {
      op->CancelAndDisable();
    }
  }
  // Stop the Tablet from doing further I/O.
  if (tablet) {
    tablet->Stop();
  }

  // Set the error; when the replica is shut down, it will end up FAILED.
  SetError(error);
}

Status TabletReplica::TxnOpDispatcher::Dispatch(
    std::unique_ptr<WriteOpState> op,
    const std::function<Status(int64_t txn_id, RegisteredTxnCallback cb)>& scheduler) {
  const auto txn_id = op->request()->txn_id();
  std::lock_guard guard(lock_);
  if (PREDICT_FALSE(unregistered_)) {
    KLOG_EVERY_N_SECS(WARNING, 10)
        << Substitute("received request for unregistered TxnOpDispatcher (txn ID $0)",
                      txn_id)
        << THROTTLE_MSG;
    // TODO(aserbin): Status::ServiceUnavailable() is more appropriate here?
    return Status::IllegalState(
        "tablet replica could not accept txn write operation");
  }

  if (preliminary_tasks_completed_) {
    // All preparatory work is done: submit the write operation directly.
    DCHECK(ops_queue_.empty());
    return replica_->SubmitWrite(std::move(op));
  }

  DCHECK(!preliminary_tasks_completed_);
  if (!inflight_status_.ok()) {
    // Still in process of cleaning up from prior error conditition: a request
    // can be retried later.
    return Status::ServiceUnavailable(Substitute(
        "cleaning up from failure of prior write operation: $0",
        inflight_status_.ToString()));
  }

  // This lambda is used as a status callback by the scheduler of "preliminary"
  // tasks. In case of success, the callback is invoked after completion
  // of the preliminary tasks with Status::OK(). In case of any failure down
  // the road, the callback is called with corresponding non-OK status.
  auto cb = [self = shared_from_this(), txn_id](const Status& s, TabletServerErrorPB::Code code) {
    if (PREDICT_TRUE(s.ok())) {
      // The all-is-well case: it's time to submit all the write operations
      // accumulated in the queue.
      auto submit_status = self->Submit();
      if (PREDICT_FALSE(!submit_status.ok())) {
        // If submitting the accumulated write operations fails, it's necessary
        // to remove this TxnOpDispatcher entry from the registry.
        WARN_NOT_OK(submit_status, "fail to submit pending txn write requests");
        CHECK_OK(self->replica_->UnregisterTxnOpDispatcher(
            txn_id, false/*abort_pending_ops*/));
      }
    } else {
      // Something went wrong: cancel all the pending write operations
      self->Cancel(s, code);
      CHECK_OK(self->replica_->UnregisterTxnOpDispatcher(
          txn_id, false/*abort_pending_ops*/));
    }
  };

  // If nothing is in the queue yet after checking for the state of all other
  // related fields above, this is the very first request received by this
  // dispatcher and it's time to schedule the preliminary tasks.
  if (ops_queue_.empty()) {
    RETURN_NOT_OK(scheduler(txn_id, std::move(cb)));
  }
  return EnqueueUnlocked(std::move(op));
}

Status TabletReplica::TxnOpDispatcher::Submit() {
  decltype(ops_queue_) failed_ops;
  Status failed_status;
  {
    std::lock_guard guard(lock_);
    DCHECK(!preliminary_tasks_completed_);
    while (!ops_queue_.empty()) {
      auto op = std::move(ops_queue_.front());
      ops_queue_.pop_front();
      // Store the information necessary to recreate WriteOp instance: this is
      // useful if TabletReplica::SubmitWrite() returns non-OK status.
      // The pointers to the replica, request, and response are kept valid until
      // the corresponding RPC is responded to, and the RPC response is sent
      // upon invoking completion callback for the 'op'. Receiving non-OK status
      // from TabletReplica::SubmitWrite() is a guarantee that the completion
      // callback hasn't been called yet, so these pointers stay valid.
      TabletReplica* replica = op->tablet_replica();
      const tserver::WriteRequestPB* request = op->request();
      const bool has_request_id = op->has_request_id();
      rpc::RequestIdPB request_id;
      if (has_request_id) {
        request_id = op->request_id();
      }
      tserver::WriteResponsePB* response = op->response();
      auto s = replica_->SubmitWrite(std::move(op));
      if (PREDICT_FALSE(!s.ok())) {
        // Put the operation back into the queue if SubmitWrite() fails: this
        // is necessary to respond back to the corresponding RPC, as needed.
        ops_queue_.emplace_front(new WriteOpState(
            replica, request, has_request_id ? &request_id : nullptr, response));
        inflight_status_ = s;
        break;
      }
    }
    if (PREDICT_TRUE(inflight_status_.ok())) {
      DCHECK(ops_queue_.empty());
      preliminary_tasks_completed_ = true;
      return Status::OK();
    }

    DCHECK(!inflight_status_.ok());
    DCHECK(!ops_queue_.empty());
    failed_status = inflight_status_;
    std::swap(failed_ops, ops_queue_);
  }

  return RespondWithStatus(failed_status,
                           TabletServerErrorPB::UNKNOWN_ERROR,
                           std::move(failed_ops));
}

void TabletReplica::TxnOpDispatcher::Cancel(const Status& status,
                                            TabletServerErrorPB::Code code) {
  CHECK(!status.ok());
  KLOG_EVERY_N_SECS(WARNING, 1)
      << Substitute("$0: cancelling pending write operations",
                    status.ToString()) << THROTTLE_MSG;
  decltype(ops_queue_) ops;
  {
    std::lock_guard guard(lock_);
    inflight_status_ = status;
    std::swap(ops, ops_queue_);
  }

  ignore_result(RespondWithStatus(status, code, std::move(ops)));
}

Status TabletReplica::TxnOpDispatcher::MarkUnregistered() {
  std::lock_guard guard(lock_);
  unregistered_ = true;

  // If there are still pending write operations, return ServiceUnavailable()
  // to let the caller retry later, if needed: there is a chance that pending
  // write operations will complete when the call is retried.
  if (PREDICT_FALSE(!ops_queue_.empty())) {
    // It might be Status::IllegalState() instead, but ServiceUnavailable()
    // refers to the transient nature of this state.
    return Status::ServiceUnavailable("there are pending txn write operations");
  }

  return Status::OK();
}

Status TabletReplica::TxnOpDispatcher::EnqueueUnlocked(unique_ptr<WriteOpState> op) {
  // TODO(aserbin): do we need to track username coming with write operations
  //                to make sure there is no way to slip in write operations for
  //                transactions of other users?
  DCHECK(lock_.is_locked());
  if (PREDICT_FALSE(ops_queue_.size() >= max_queue_size_)) {
    return Status::ServiceUnavailable("pending operations queue is at capacity");
  }
  if (PREDICT_FALSE(!inflight_status_.ok())) {
    return inflight_status_;
  }
  ops_queue_.emplace_back(std::move(op));
  return Status::OK();
}

Status TabletReplica::TxnOpDispatcher::RespondWithStatus(
    const Status& status,
    TabletServerErrorPB::Code code,
    deque<unique_ptr<WriteOpState>> ops) {
  // Invoke the callback for every operation in the queue.
  for (auto& op : ops) {
    auto* cb = op->completion_callback();
    DCHECK(cb);
    cb->set_error(status, code);
    cb->OpCompleted();
  }
  return status;
}

Status FlushInflightsToLogCallback::WaitForInflightsAndFlushLog() {
  // This callback is triggered prior to any TabletMetadata flush.
  // The guarantee that we are trying to enforce is this:
  //
  //   If an operation has been flushed to stable storage (eg a DRS or DeltaFile)
  //   then its COMMIT message must be present in the log.
  //
  // The purpose for this is so that, during bootstrap, we can accurately identify
  // whether each operation has been flushed. If we don't see a COMMIT message for
  // an operation, then we assume it was not completely applied and needs to be
  // re-applied. Thus, if we had something on disk but with no COMMIT message,
  // we'd attempt to double-apply the write, resulting in an error (eg trying to
  // delete an already-deleted row).
  //
  // So, to enforce this property, we do two steps:
  //
  // 1) Wait for any operations which are already mid-Apply() to FinishApplying() in MVCC.
  //
  // Because the operations always enqueue their COMMIT message to the log
  // before calling FinishApplying(), this ensures that any in-flight operations have
  // their commit messages "en route".
  //
  // NOTE: we only wait for those operations that have started their Apply() phase.
  // Any operations which haven't yet started applying haven't made any changes
  // to in-memory state: thus, they obviously couldn't have made any changes to
  // on-disk storage either (data can only get to the disk by going through an in-memory
  // store). Only those that have started Apply() could have potentially written some
  // data which is now on disk.
  //
  // Perhaps more importantly, if we waited on operations that hadn't started their
  // Apply() phase, we might be waiting forever -- for example, if a follower has been
  // partitioned from its leader, it may have operations sitting around in flight
  // for quite a long time before eventually aborting or committing. This would
  // end up blocking all flushes if we waited on it.
  //
  // 2) Flush the log
  //
  // This ensures that the above-mentioned commit messages are not just enqueued
  // to the log, but also on disk.
  VLOG(1) << "T " << tablet_->metadata()->tablet_id()
      <<  ": waiting for in-flight ops to apply";
  LOG_SLOW_EXECUTION(WARNING, 200, "applying in-flights took a long time") {
    RETURN_NOT_OK(tablet_->mvcc_manager()->WaitForApplyingOpsToApply());
  }
  VLOG(1) << "T " << tablet_->metadata()->tablet_id()
      << ": waiting for the log queue to be flushed";
  LOG_SLOW_EXECUTION(WARNING, 200, "flushing the Log queue took a long time") {
    RETURN_NOT_OK(log_->WaitUntilAllFlushed());
  }
  return Status::OK();
}


}  // namespace tablet
}  // namespace kudu
