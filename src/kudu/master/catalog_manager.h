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

#pragma once

#include <sys/types.h>

#include <atomic>
#include <cstdint>
#include <functional>
#include <iosfwd>
#include <map>
#include <memory>
#include <mutex>
#include <optional>
#include <set>
#include <shared_mutex>
#include <string>
#include <unordered_map>
#include <unordered_set>
#include <utility>
#include <vector>

#include <glog/logging.h>
#include <gtest/gtest_prod.h>
#include <sparsehash/dense_hash_map>

#include "kudu/common/partition.h"
#include "kudu/consensus/metadata.pb.h"
#include "kudu/consensus/raft_consensus.h"
#include "kudu/gutil/integral_types.h"
#include "kudu/gutil/macros.h"
#include "kudu/gutil/ref_counted.h"
#include "kudu/gutil/strings/stringpiece.h"
#include "kudu/gutil/walltime.h"
#include "kudu/master/master.pb.h"
#include "kudu/server/monitored_task.h"
#include "kudu/tablet/metadata.pb.h"
#include "kudu/tserver/tablet_replica_lookup.h"
#include "kudu/tserver/tserver.pb.h"
#include "kudu/util/cow_object.h"
#include "kudu/util/locks.h"
#include "kudu/util/metrics.h"
#include "kudu/util/monotime.h"
#include "kudu/util/oid_generator.h"
#include "kudu/util/random.h"
#include "kudu/util/rw_mutex.h"
#include "kudu/util/status.h"

namespace google {
namespace protobuf {
class Arena;
}  // namespace protobuf
}  // namespace google

namespace kudu {

class AuthzTokenTest_TestSingleMasterUnavailable_Test;
class CreateTableStressTest_TestConcurrentCreateTableAndReloadMetadata_Test;
class HostPort;
class NodeInstancePB;
class PartitionPB;
class Schema;
class TableExtraConfigPB;
class ThreadPool;
struct ColumnId;

// Working around FRIEND_TEST() ugliness.
namespace client {
class ClientTest_TestSoftDeleteAndReserveTable_Test;
class ServiceUnavailableRetryClientTest_CreateTable_Test;
} // namespace client

namespace consensus {
class StartTabletCopyRequestPB;
} // namespace consensus

namespace hms {
class HmsCatalog;
} // namespace hms

namespace rpc {
class RpcContext;
} // namespace rpc

namespace security {
class Cert;
class PrivateKey;
class TokenSigner;
class TokenSigningPublicKeyPB;
} // namespace security

namespace tserver {
class TsTabletManagerITest_TestTableStats_Test;
} // namespace tserver

namespace tablet {
class TabletReplica;
} // namespace tablet

namespace master {

class AuthzProvider;
class AutoLeaderRebalancerTask;
class AutoRebalancerTask;
class CatalogManagerBgTasks;
class HmsNotificationLogListenerTask;
class Master;
class PlacementPolicy;
class SysCatalogTable;
class TSDescriptor;
class TableInfo;
class TableLocationsCache;
struct DeferredAssignmentActions;
struct TableMetrics;

// The data related to a tablet which is persisted on disk.
// This portion of TableInfo is managed via CowObject.
// It wraps the underlying protobuf to add useful accessors.
struct PersistentTabletInfo {
  bool is_running() const {
    return pb.state() == SysTabletsEntryPB::RUNNING ||
           pb.state() == SysTabletsEntryPB::SOFT_DELETED;
  }

  bool is_deleted() const {
    return pb.state() == SysTabletsEntryPB::REPLACED ||
           pb.state() == SysTabletsEntryPB::DELETED;
  }

  bool is_creating() const {
    return pb.state() == SysTabletsEntryPB::CREATING ||
           pb.state() == SysTabletsEntryPB::PREPARING;
  }

  bool is_soft_deleted() const {
    return pb.state() == SysTabletsEntryPB::SOFT_DELETED;
  }

  // Helper to set the state of the tablet with a custom message.
  // Requires that the caller has prepared this object for write.
  // The change will only be visible after Commit().
  void set_state(SysTabletsEntryPB::State state, const std::string& msg);

  SysTabletsEntryPB pb;
};

// The information about a single tablet which exists in the cluster.
//
// This object uses copy-on-write for the portions of data which are persisted
// on disk. This allows the mutated data to be staged and written to disk
// while readers continue to access the previous version. These portions
// of data are in PersistentTabletInfo above, and typically accessed using
// TabletMetadataLock. For example:
//
//   TabletInfo* tablet = ...;
//   TabletMetadataLock l(tablet, TabletMetadataLock::READ);
//   if (l.data().is_running()) { ... }
//
// The non-persistent information about the tablet is protected by an internal
// spin-lock.
//
// The object is owned/managed by the CatalogManager, and exposed for testing.
class TabletInfo : public RefCountedThreadSafe<TabletInfo> {
 public:
  typedef PersistentTabletInfo cow_state;

  enum {
    // Schema version when the tablet has yet to report.
    //
    // This value must be less than all possible schema versions. -1 is
    // appropriate; schema versions range from 0 to UINT32_MAX.
    NOT_YET_REPORTED = -1L
  };

  TabletInfo(scoped_refptr<TableInfo> table, std::string tablet_id);

  const std::string& id() const { return tablet_id_; }
  const scoped_refptr<TableInfo>& table() const { return table_; }

  // Access the persistent metadata. Typically you should use
  // TabletMetadataLock to gain access to this data.
  const CowObject<PersistentTabletInfo>& metadata() const { return metadata_; }
  CowObject<PersistentTabletInfo>* mutable_metadata() { return &metadata_; }

  // Accessors for the last time create tablet RPCs were sent for this tablet.
  void set_last_create_tablet_time(const MonoTime& ts);
  MonoTime last_create_tablet_time() const;

  // Sets the reported schema version to 'version' provided it's not already
  // equal to or greater than it.
  //
  // Also reflects the version change to the table's schema version map.
  void set_reported_schema_version(int64_t version);

  // Simple accessor for reported_schema_version_.
  int64_t reported_schema_version() const;

  // No synchronization needed.
  std::string ToString() const;

  // Update the stats.
  void UpdateStats(tablet::ReportedTabletStatsPB stats);

  // Return the stats.
  tablet::ReportedTabletStatsPB GetStats() const;

 private:
  friend class RefCountedThreadSafe<TabletInfo>;
  ~TabletInfo();

  const std::string tablet_id_;
  const scoped_refptr<TableInfo> table_;

  CowObject<PersistentTabletInfo> metadata_;

  // Lock protecting the below mutable fields.
  // This doesn't protect metadata_ (the on-disk portion).
  mutable simple_spinlock lock_;

  // The last time the master sent create tablet RPCs for the tablet.
  MonoTime last_create_tablet_time_;

  // Reported schema version (in-memory only).
  //
  // Set to NOT_YET_REPORTED when the tablet hasn't yet reported.
  int64_t reported_schema_version_;

  // Cached stats for the LEADER replica.
  tablet::ReportedTabletStatsPB stats_;

  DISALLOW_COPY_AND_ASSIGN(TabletInfo);
};

// The data related to a table which is persisted on disk.
// This portion of TableInfo is managed via CowObject.
// It wraps the underlying protobuf to add useful accessors.
struct PersistentTableInfo {
  bool is_deleted() const {
    return pb.state() == SysTablesEntryPB::REMOVED;
  }

  bool is_running() const {
    return pb.state() == SysTablesEntryPB::RUNNING ||
           pb.state() == SysTablesEntryPB::ALTERING ||
           pb.state() == SysTablesEntryPB::SOFT_DELETED;
  }

  // To improve the efficiency of the GC scheduler during the soft
  // deletion process, we need to disable the corresponding table's
  // compaction through 'AlterTable'. This is why we introduced a new
  // approach to determine the soft deletion status based on the table's
  // status and reserved time, as the existing approach using state to
  // determine the soft deletion status may return an incorrect result
  // during the Alter table process.
  bool is_soft_deleted() const {
    return pb.state() == SysTablesEntryPB::SOFT_DELETED ||
        (pb.state() != SysTablesEntryPB::REMOVED &&
         pb.has_soft_deleted_reserved_seconds() &&
         pb.soft_deleted_reserved_seconds() != UINT32_MAX);
  }

  // Expired table must in SOFT_DELETED state.
  bool is_expired() const {
    if (!is_soft_deleted() ||
        !pb.has_delete_timestamp() ||
        !pb.has_soft_deleted_reserved_seconds()) {
      return false;
    }

    return pb.delete_timestamp() + pb.soft_deleted_reserved_seconds()
            <= static_cast<uint64_t>(WallTime_Now());
  }

  // Return the table's name.
  const std::string& name() const {
    return pb.name();
  }

  // Return the table's owner.
  const std::string& owner() const {
    return pb.owner();
  }

  // Return the table's comment.
  const std::string& comment() const {
    return pb.comment();
  }

  // Helper to set the state of the table with a custom message.
  void set_state(SysTablesEntryPB::State state, const std::string& msg);

  // Helper to set the delete_timestamp of the table.
  void set_delete_timestamp(int64 timestamp) {
    pb.set_delete_timestamp(timestamp);
  }

  // Helper to set the soft_deleted_reserved_seconds of the table.
  void set_soft_deleted_reserved_seconds(uint32 reserve_seconds) {
    pb.set_soft_deleted_reserved_seconds(reserve_seconds);
  }

  SysTablesEntryPB pb;
};

// The information about a table, including its state and tablets.
//
// This object uses copy-on-write techniques similarly to TabletInfo.
// Please see the TabletInfo class doc above for more information.
//
// The non-persistent information about the table is protected by an internal
// spin-lock.
class TableInfo : public RefCountedThreadSafe<TableInfo> {
 public:
  enum {
    // It is useful to place size limits on tables that may be ingested to
    // by long-lived applications. To avoid breaking existing tables, there
    // is no limit enforced.
    // The default value -1 means no limit.
    TABLE_WRITE_DEFAULT_LIMIT = -1L
  };

  typedef PersistentTableInfo cow_state;
  typedef std::map<PartitionKey, scoped_refptr<TabletInfo>> TabletInfoMap;

  explicit TableInfo(std::string table_id);

  std::string ToString() const;

  std::string table_name() const;

  uint32_t schema_version() const;

  // Return the table's ID. Does not require synchronization.
  const std::string& id() const { return table_id_; }

  // Atomically add and remove multiple tablets from this table.
  //
  // Tablet locks in READ mode or greater must be held for all tablets to be
  // added or dropped.
  void AddRemoveTablets(const std::vector<scoped_refptr<TabletInfo>>& tablets_to_add,
                        const std::vector<scoped_refptr<TabletInfo>>& tablets_to_drop);

  // This is only applicable to the tablets which are in RUNNING state. The
  // method returns Status::InvalidArgument() status if the request happen to
  // specify the range boundaries with legacy fields
  // GetTableLocationsRequestPB::{partition_key_start,partition_key_end} when
  // in fact the table has ranges with custom hash schemas.
  Status GetTabletsInRange(const GetTableLocationsRequestPB* req,
                           std::vector<scoped_refptr<TabletInfo>>* ret) const;

  // Fills the vector with all tablets in partition key sorted order.
  void GetAllTablets(std::vector<scoped_refptr<TabletInfo>>* ret) const;

  // Access the persistent metadata. Typically you should use
  // TableMetadataLock to gain access to this data.
  const CowObject<PersistentTableInfo>& metadata() const { return metadata_; }
  CowObject<PersistentTableInfo>* mutable_metadata() { return &metadata_; }

  // Returns true if the table creation is in-progress
  bool IsCreateInProgress() const;

  // Returns true if an "Alter" operation is in-progress
  bool IsAlterInProgress(uint32_t version) const;

  void AddTask(const std::string& tablet_id, const scoped_refptr<MonitoredTask>& task);
  void RemoveTask(const std::string& tablet_id, MonitoredTask* task);
  void AbortTasks();
  void WaitTasksCompletion();

  // Returns true if pending_tasks_ contains a task whose description
  // is the same as task_description.
  bool ContainsTask(const std::string& tablet_id, const std::string& task_description);

  // Allow for showing outstanding tasks in the master UI.
  void GetTaskList(std::vector<scoped_refptr<MonitoredTask> > *tasks);

  // Returns a snapshot copy of the table info's tablet map.
  TabletInfoMap tablet_map() const {
    std::shared_lock l(lock_);
    TabletInfoMap ret;
    for (const auto& e : tablet_map_) {
      ret.emplace(e.first, make_scoped_refptr(e.second));
    }
    return ret;
  }

  // Returns the number of tablets.
  int num_tablets() const {
    std::shared_lock l(lock_);
    return tablet_map_.size();
  }

  // Register metrics for the table.
  void RegisterMetrics(MetricRegistry* metric_registry, const std::string& table_name);

  // Unregister metrics for the table.
  void UnregisterMetrics();

  // Update stats belonging to 'tablet_id' in the table's metrics.
  void UpdateStatsMetrics(const std::string& tablet_id,
                          const tablet::ReportedTabletStatsPB& old_stats,
                          const tablet::ReportedTabletStatsPB& new_stats);

  // Update table's schema related metrics, for exapmle, schema version,
  // column count, and etc.
  void UpdateSchemaMetrics();

  // Invalidate stats belonging to 'tablet_id' in the table's metrics.
  void InvalidateMetrics(const std::string& tablet_id);

  // Remove stats belonging to 'tablet_id' from table metrics.
  void RemoveMetrics(const std::string& tablet_id,
                     const tablet::ReportedTabletStatsPB& old_stats);

  // Update the attributes of the metrics.
  void UpdateMetricsAttrs(const std::string& new_table_name);

  // Return the metrics.
  const TableMetrics* GetMetrics() const;

 private:
  friend class RefCountedThreadSafe<TableInfo>;
  friend class TabletInfo;
  FRIEND_TEST(kudu::tserver::TsTabletManagerITest, TestTableStats);

  ~TableInfo();

  // Increments or decrements the value for the key 'version' in
  // 'schema_version_counts'.
  //
  // Must be called with 'lock_' held for writing.
  void IncrementSchemaVersionCountUnlocked(int64_t version);
  void DecrementSchemaVersionCountUnlocked(int64_t version);

  const std::string table_id_;

  // Sorted index of tablet start partition-keys to TabletInfo.
  //
  // Every TabletInfo has a strong backpointer to its TableInfo, so these
  // pointers must be raw.
  typedef std::map<PartitionKey, TabletInfo*> RawTabletInfoMap;
  RawTabletInfoMap tablet_map_;

  // Protects tablet_map_, pending_tasks_, and schema_version_counts_.
  mutable rw_spinlock lock_;

  CowObject<PersistentTableInfo> metadata_;

  // Map of tablet_id to pending tasks (e.g. create/alter tablet requests).
  std::unordered_multimap<std::string, scoped_refptr<MonitoredTask>> pending_tasks_;

  // Map of schema version to the number of tablets that reported that version.
  //
  // All tablets are represented here regardless of whether they've reported.
  // Tablets yet to report will count towards the special NOT_YET_REPORTED key.
  //
  // The contents of this map are equivalent to iterating over every table in
  // tablet_map_ and summing up the tablets' reported schema versions.
  std::map<int64_t, int64_t> schema_version_counts_;

  scoped_refptr<MetricEntity> metric_entity_;
  std::unique_ptr<TableMetrics> metrics_;

  DISALLOW_COPY_AND_ASSIGN(TableInfo);
};

// Helper to manage locking on the persistent metadata of multiple TabletInfo
// or TableInfo objects.
template<class MetadataClass>
class MetadataGroupLock : public CowGroupLock<std::string,
                                              typename MetadataClass::cow_state> {
 public:
  typedef CowGroupLock<std::string, typename MetadataClass::cow_state> super;
  explicit MetadataGroupLock(LockMode mode)
      : super(mode) {
  }

  void AddInfo(const MetadataClass& info) {
    this->AddObject(info.id(), &info.metadata());
  }

  void AddMutableInfo(MetadataClass* info) {
    this->AddMutableObject(info->id(), info->mutable_metadata());
  }

  void AddInfos(const std::vector<scoped_refptr<MetadataClass>>& infos) {
    for (const auto& i : infos) {
      AddInfo(*i);
    }
  }

  void AddMutableInfos(const std::vector<scoped_refptr<MetadataClass>>& infos) {
    for (const auto& i : infos) {
      AddMutableInfo(i.get());
    }
  }
};

// Convenience aliases for the above lock guards.
typedef MetadataLock<TableInfo> TableMetadataLock;
typedef MetadataLock<TabletInfo> TabletMetadataLock;
typedef MetadataGroupLock<TableInfo> TableMetadataGroupLock;
typedef MetadataGroupLock<TabletInfo> TabletMetadataGroupLock;

// The persistent metadata for a CDC stream, managed via CowObject.
struct PersistentCDCStreamInfo {
  SysCDCStreamEntryPB pb;
};

// In-memory representation of a CDC stream registered with the master.
class CDCStreamInfo : public RefCountedThreadSafe<CDCStreamInfo> {
 public:
  typedef PersistentCDCStreamInfo cow_state;

  explicit CDCStreamInfo(std::string stream_id)
      : stream_id_(std::move(stream_id)) {}

  const std::string& id() const { return stream_id_; }

  const CowObject<PersistentCDCStreamInfo>& metadata() const { return metadata_; }
  CowObject<PersistentCDCStreamInfo>* mutable_metadata() { return &metadata_; }

  std::string ToString() const { return stream_id_; }

 private:
  friend class RefCountedThreadSafe<CDCStreamInfo>;
  ~CDCStreamInfo() = default;

  const std::string stream_id_;
  CowObject<PersistentCDCStreamInfo> metadata_;

  DISALLOW_COPY_AND_ASSIGN(CDCStreamInfo);
};

typedef MetadataLock<CDCStreamInfo> CDCStreamMetadataLock;
typedef std::unordered_map<std::string, scoped_refptr<CDCStreamInfo>> CDCStreamInfoMap;

// The persistent metadata for one (stream, tablet) CDC checkpoint, managed via
// CowObject. Stored as its own sys-catalog row so a Checkpoint() RPC updates a
// single small row under its own lock instead of rewriting the whole stream
// entry under the per-stream lock.
struct PersistentCDCTabletCheckpointInfo {
  SysCDCTabletCheckpointEntryPB pb;
};

// In-memory representation of one (stream, tablet) CDC checkpoint.
class CDCTabletCheckpointInfo : public RefCountedThreadSafe<CDCTabletCheckpointInfo> {
 public:
  typedef PersistentCDCTabletCheckpointInfo cow_state;

  CDCTabletCheckpointInfo(std::string stream_id, std::string tablet_id)
      : stream_id_(std::move(stream_id)), tablet_id_(std::move(tablet_id)) {}

  const std::string& stream_id() const { return stream_id_; }
  const std::string& tablet_id() const { return tablet_id_; }

  const CowObject<PersistentCDCTabletCheckpointInfo>& metadata() const {
    return metadata_;
  }
  CowObject<PersistentCDCTabletCheckpointInfo>* mutable_metadata() {
    return &metadata_;
  }

  std::string ToString() const { return stream_id_ + "/" + tablet_id_; }

  // Wall-clock time (microseconds since the Unix epoch) of the most recent
  // checkpoint advance ATTEMPT for this (stream, tablet), as seen by the
  // master's UpdateCDCCheckpoint handler. Stamped whenever the incoming
  // op_index strictly advances the stored one, BEFORE the sys-catalog write,
  // so it is updated even if the durable write subsequently fails.
  //
  // Pure in-memory: not persisted across master restarts. Resets to 0 on
  // failover, at which point cdc_leader_ready_micros_ provides the
  // equivalent grace. After the leader has been up longer than the staleness
  // window, this being 0 is harmless -- the consumer either re-persists (and
  // this is refreshed) or is genuinely stuck and staleness fires normally.
  //
  // Used by RunCDCStreamMaintenance as a third term in effective_advance
  // (alongside last_checkpoint_advance_time_micros from sys-catalog and
  // cdc_leader_ready_micros_) to suppress spurious staleness releases while
  // the consumer IS advancing but sys-catalog writes are failing.
  std::atomic<int64_t> last_checkpoint_advance_attempt_micros_{0};

  // Wall-clock time (microseconds since the Unix epoch) of the most recent
  // UpdateCDCCheckpoint for this (stream, tablet), stamped BEFORE the
  // sys-catalog write. The expiry counterpart of the advance-attempt time
  // above: a consumer that keeps reporting while the durable write of
  // last_active_time_micros fails is not expired. Pure in-memory; resets to 0 on
  // failover, where the leader-ready grace applies instead.
  std::atomic<int64_t> last_active_attempt_micros_{0};

  // Whether RunCDCStreamMaintenance already logged and counted this checkpoint
  // as expired, or as stale. Cleared when the checkpoint is live again, so each
  // transition is reported once. Pure in-memory.
  std::atomic<bool> expiry_reported_{false};
  std::atomic<bool> staleness_reported_{false};

 private:
  friend class RefCountedThreadSafe<CDCTabletCheckpointInfo>;
  ~CDCTabletCheckpointInfo() = default;

  const std::string stream_id_;
  const std::string tablet_id_;
  CowObject<PersistentCDCTabletCheckpointInfo> metadata_;

  DISALLOW_COPY_AND_ASSIGN(CDCTabletCheckpointInfo);
};

typedef MetadataLock<CDCTabletCheckpointInfo> CDCTabletCheckpointMetadataLock;
// stream_id -> (tablet_id -> checkpoint). The nested map allows cheap
// enumeration of a single stream's tablets (GetCDCStreamInfo, DeleteCDCStream)
// while each checkpoint carries its own CowObject lock.
typedef std::unordered_map<
    std::string,
    std::unordered_map<std::string, scoped_refptr<CDCTabletCheckpointInfo>>>
        CDCTabletCheckpointMap;

// The component of the master which tracks the state and location
// of tables/tablets in the cluster.
//
// This is the master-side counterpart of TSTabletManager, which tracks
// the state of each tablet on a given tablet-server.
//
// Thread-safe.
class CatalogManager : public tserver::TabletReplicaLookupIf {
 public:

  // Scoped "shared lock" to serialize master leader elections.
  //
  // While in scope, blocks the catalog manager in the event that it becomes
  // the leader of its Raft configuration and needs to reload its persistent
  // metadata. Once destroyed, the catalog manager is unblocked.
  //
  // Usage:
  //
  // void MasterServiceImpl::CreateTable(const CreateTableRequestPB* req,
  //                                     CreateTableResponsePB* resp,
  //                                     rpc::RpcContext* rpc) {
  //   CatalogManager::ScopedLeaderSharedLock l(server_->catalog_manager());
  //   if (!l.CheckIsInitializedAndIsLeaderOrRespond(resp, rpc)) {
  //     return;
  //   }
  //
  //   Status s = server_->catalog_manager()->CreateTable(req, resp, rpc);
  //   CheckRespErrorOrSetUnknown(s, resp);
  //   rpc->RespondSuccess();
  // }
  //
  class ScopedLeaderSharedLock {
   public:
    // Creates a new shared lock, trying to acquire the catalog manager's
    // leader_lock_ for reading in the process. If acquired, the lock is
    // released when this object is destroyed.
    //
    // In most common use cases, where write lock semantics is assumed, call
    // CheckIsInitializedAndIsLeaderOrRespond() to verify that the leader_lock_
    // has been acquired (as shown in the class-wide comment above). In rare
    // cases, where both read and write semantics are applicable, use the
    // combination of CheckIsInitializedOrRespond() and owns_lock() methods
    // to verify that the leader_lock_ is acquired.
    //
    // The object pointed by the 'catalog' parameter must outlive this object.
    explicit ScopedLeaderSharedLock(CatalogManager* catalog);

    // General status of the catalog manager. If not OK (e.g. the catalog
    // manager is still being initialized), all operations are illegal and
    // leader_status() should not be trusted.
    const Status& catalog_status() const { return catalog_status_; }

    // Leadership status of the catalog manager. If not OK, the catalog
    // manager is not the leader, but some operations may still be legal.
    const Status& leader_status() const {
      DCHECK(catalog_status_.ok());
      return leader_status_;
    }

    // First non-OK status of the catalog manager, adhering to the checking
    // order specified above.
    const Status& first_failed_status() const {
      if (!catalog_status_.ok()) {
        return catalog_status_;
      }
      return leader_status_;
    }

    // Whether the underlying leader lock of the system catalog is acquired.
    bool owns_lock() const {
      return leader_shared_lock_.owns_lock();
    }

    // Check whether the consensus configuration term has changed from the term
    // captured at object construction (initial_term_).
    // Requires: leader_status() returns OK().
    bool has_term_changed() const;

    // Check that the catalog manager is initialized. It may or may not be the
    // leader of its Raft configuration.
    //
    // If not initialized, writes the corresponding error to 'resp',
    // responds to 'rpc', and returns false.
    template<typename RespClass>
    bool CheckIsInitializedOrRespond(RespClass* resp, rpc::RpcContext* rpc);

    // Check that the catalog manager is initialized and that it is the leader
    // of its Raft configuration. Initialization status takes precedence over
    // leadership status.
    //
    // If not initialized or if not the leader, writes the corresponding error
    // to 'resp', responds to 'rpc', and returns false.
    template<typename RespClass>
    bool CheckIsInitializedAndIsLeaderOrRespond(RespClass* resp, rpc::RpcContext* rpc);

   private:
    CatalogManager* catalog_;
    std::shared_lock<RWMutex> leader_shared_lock_;
    Status catalog_status_;
    Status leader_status_;
    int64_t initial_term_;

    DISALLOW_COPY_AND_ASSIGN(ScopedLeaderSharedLock);
  };

  // Temporarily forces the catalog manager to be a follower. Only for tests!
  class ScopedLeaderDisablerForTests {
   public:
    explicit ScopedLeaderDisablerForTests(CatalogManager* catalog)
        : catalog_(catalog),
        old_leader_ready_term_(catalog->leader_ready_term_) {
      std::lock_guard l(catalog_->state_lock_);
      catalog_->leader_ready_term_ = -1;
    }

    virtual ~ScopedLeaderDisablerForTests() {
      std::lock_guard l(catalog_->state_lock_);
      catalog_->leader_ready_term_ = old_leader_ready_term_;
    }

   private:
    CatalogManager* catalog_;
    int64_t old_leader_ready_term_;

    DISALLOW_COPY_AND_ASSIGN(ScopedLeaderDisablerForTests);
  };

  explicit CatalogManager(Master *master);
  virtual ~CatalogManager();

  Status Init(bool is_first_run);

  void Shutdown();

  // Used to indicate if the current master is joining an existing set of masters.
  // If we are setting this to true from false, we shutdown the catalog manager to
  // avoid incorrect state propagation to the leader master.
  Status SetJoiningCluster(bool joining_existing_cluster);

  bool IsJoiningCluster() const;

  enum TableInfoMapType {
    kNormalTableType = 1 << 0,        // normalized_table_names_map_
    kSoftDeletedTableType = 1 << 1,   // soft_deleted_table_names_map_
    kAllTableType = 0b00000011
  };

  // Create a new Table with the specified attributes.
  //
  // The RPC context is provded for logging/tracing purposes,
  // but this function does not itself respond to the RPC.
  Status CreateTable(const CreateTableRequestPB* req,
                     CreateTableResponsePB* resp,
                     rpc::RpcContext* rpc);

  // Create a new Table with the specified attributes.
  Status CreateTableWithUser(const CreateTableRequestPB* req,
                             CreateTableResponsePB* resp,
                             const std::optional<std::string>& user);

  // Get the information about an in-progress create operation. If 'user' is
  // provided, checks that the user is authorized to get such information.
  Status IsCreateTableDone(const IsCreateTableDoneRequestPB* req,
                           IsCreateTableDoneResponsePB* resp,
                           const std::optional<std::string>& user);

  // Delete the specified table in response to a DeleteTableRequest RPC.
  //
  // The RPC context is provided for logging/tracing purposes,
  // but this function does not itself respond to the RPC.
  Status DeleteTableRpc(const DeleteTableRequestPB& req,
                        DeleteTableResponsePB* resp,
                        rpc::RpcContext* rpc);

  // Delete the specified table.
  Status DeleteTableWithUser(const DeleteTableRequestPB& req,
                             DeleteTableResponsePB* resp,
                             const std::optional<std::string>& user);

  // Mark the table as soft-deleted with ability to restore it back within
  // the soft-delete reservation period.
  Status SoftDeleteTableRpc(const DeleteTableRequestPB& req,
                            DeleteTableResponsePB* resp,
                            rpc::RpcContext* rpc);

  // Delete the specified table in response to a 'DROP TABLE' HMS notification
  // log listener event.
  Status DeleteTableHms(const std::string& table_name,
                        const std::string& table_id,
                        int64_t notification_log_event_id);

  // Recall a table in response to a RecallDeletedTableRequestPB RPC.
  //
  // The RPC context is provided for logging/tracing purposes,
  // but this function does not itself respond to the RPC.
  Status RecallDeletedTableRpc(const RecallDeletedTableRequestPB& req,
                               RecallDeletedTableResponsePB* resp,
                               rpc::RpcContext* rpc);

  enum class AlterType {
    // Only normal type tables are allowed to be altered, not soft-deleted tables.
    kNormal = 0,
    // Alterations are allowed for both normal type tables and soft-deleted tables.
    kForceToSoftDeleted
  };

  // Alter the specified table in response to an AlterTableRequest RPC.
  //
  // The RPC context is provided for logging/tracing purposes,
  // but this function does not itself respond to the RPC.
  // The 'alter_type' used by soft-delete function, which means the table
  // state will not change to 'ALTERING' for disable the compaction.
  Status AlterTableRpc(const AlterTableRequestPB& req,
                       AlterTableResponsePB* resp,
                       rpc::RpcContext* rpc,
                       AlterType alter_type = AlterType::kNormal);

  // Alter the specified table in response to an AlterTableRequest.
  Status AlterTableWithUser(const AlterTableRequestPB& req,
                            AlterTableResponsePB* resp,
                            const std::optional<std::string>& user,
                            AlterType alter_type = AlterType::kNormal);

  // Alter the specified table in response to an 'ALTER TABLE' HMS
  // notification log listener event.
  Status AlterTableHms(const std::string& table_id,
                        const std::string& table_name,
                        const std::optional<std::string>& new_table_name,
                        const std::optional<std::string>& new_table_owner,
                        const std::optional<std::string>& new_table_comment,
                        int64_t notification_log_event_id);

  // Get the information about an in-progress alter operation. If 'user' is
  // provided, checks that the user is authorized to get such information.
  Status IsAlterTableDone(const IsAlterTableDoneRequestPB* req,
                          IsAlterTableDoneResponsePB* resp,
                          const std::optional<std::string>& user);

  // Get the information about the specified table. If 'user' is provided,
  // checks that the user is authorized to get such information. If a token
  // signer is provided (e.g. authz token generation is enabled), an authz
  // token will be attached to the response.
  Status GetTableSchema(const GetTableSchemaRequestPB* req,
                        GetTableSchemaResponsePB* resp,
                        const std::optional<std::string>& user,
                        const security::TokenSigner* token_signer,
                        TableInfoMapType map_type = kAllTableType);

  // List all the tables in the process of being created or altered.
  Status ListInFlightTables(const ListInFlightTablesRequestPB* req,
                            ListInFlightTablesResponsePB* resp);

  // Lists all the running tables. If 'user' is provided, only lists those that
  // the given user is authorized to see.
  Status ListTables(const ListTablesRequestPB* req,
                    ListTablesResponsePB* resp,
                    const std::optional<std::string>& user);

  // Get table statistics. If 'user' is provided, checks if the user is
  // authorized to get such statistics.
  Status GetTableStatistics(const GetTableStatisticsRequestPB* req,
                            GetTableStatisticsResponsePB* resp,
                            const std::optional<std::string>& user);

  // Lookup the tablets contained in the partition range of the request. If 'user'
  // is provided, checks that the user is authorized to get such information.
  //
  // Returns an error if any of the tablets are not running.
  Status GetTableLocations(const GetTableLocationsRequestPB* req,
                           GetTableLocationsResponsePB* resp,
                           bool use_external_addr,
                           const std::optional<std::string>& user);

  // Dictionary mapping tablet servers to indexes, so that when a GetTableLocations
  // response returns many replicas mapping to the same UUID, they can be sent
  // only once in the returned protobuf and referred to by an index.
  class TSInfosDict {
   public:
    // If 'arena' is non-NULL, the TSInfoPBs allocated by 'LookupOrAdd' will be
    // allocated from the arena. Otherwise, they will be heap-allocated and freed
    // when the TSInfosDict is destructed.
    explicit TSInfosDict(google::protobuf::Arena* arena = nullptr) : arena_(arena) {
      uuid_to_idx_.set_empty_key(StringPiece());
    }
    ~TSInfosDict();

    // Lookup the index for the given tablet server UUID. If that UUID has not been
    // added yet, allocates a new TSInfoPB and calls 'creator(pb)' to fill it in,
    // returning the index of the newly-added TS.
    int LookupOrAdd(const std::string& uuid,
                    const std::function<bool(TSInfoPB*)>& creator);

    const std::vector<TSInfoPB*>& ts_info_pbs() const { return ts_info_pbs_; }

   private:
    std::vector<TSInfoPB*> ts_info_pbs_;
    google::dense_hash_map<StringPiece, int, GoodFastHash<StringPiece>> uuid_to_idx_;

    // If non-null, the TSInfoPBs are allocated from this Arena.
    google::protobuf::Arena* const arena_;
  };

  // Look up the locations of the given tablet. If 'user' is provided, checks
  // that the user is authorized to get such information. Adds only information
  // on replicas which satisfy the 'filter'. The locations vector is overwritten
  // (not appended to).
  //
  // If 'ts_infos_dict' is not null, the returned locations use it as a dictionary
  // to reference TSInfoPBs instead of making many copies.
  //
  // If the tablet is not found, returns Status::NotFound.
  // If the tablet is not running, returns Status::ServiceUnavailable.
  // Otherwise, returns Status::OK and puts the result in 'locs_pb'.
  // This only returns tablets which are in RUNNING state.
  Status GetTabletLocations(const std::string& tablet_id,
                            master::ReplicaTypeFilter filter,
                            bool use_external_addr,
                            TabletLocationsPB* locs_pb,
                            TSInfosDict* ts_infos_dict,
                            const std::optional<std::string>& user);

  // Retrieve the committed consensus state for the given tablet from the
  // master's in-memory catalog. Caller must hold leader_lock_ for reading.
  // Returns Status::NotFound if the tablet is unknown or has no consensus state.
  Status GetTabletConsensusState(const std::string& tablet_id,
                                 consensus::ConsensusStatePB* cstate) const;

  // Replace the given tablet with a new, empty one. The replaced tablet is
  // deleted and its data is permanently lost.
  Status ReplaceTablet(const std::string& tablet_id, master::ReplaceTabletResponsePB* resp);

  // Handle a tablet report from the given tablet server.
  //
  // The RPC context is provided for logging/tracing purposes,
  // but this function does not itself respond to the RPC.
  Status ProcessTabletReport(TSDescriptor* ts_desc,
                             const TabletReportPB& full_report,
                             TabletReportUpdatesPB* full_report_update,
                             rpc::RpcContext* rpc);

  std::string GetClusterId() const;

  // Returns the latest handled Hive Metastore notification log event ID.
  int64_t GetLatestNotificationLogEventId();

  // Loads CDC streams from the sys catalog into cdc_stream_map_ after leader
  // election, and rebuilds the set of dropped tablets whose deletion CDC defers
  // (see RebuildCDCRetainedDroppedTablets()). The rebuild reads the checkpoint
  // rows, so LoadCDCTabletCheckpoints() must already have run.
  Status LoadCDCStreams();

  // Loads per-(stream, tablet) CDC checkpoint rows from the sys catalog into
  // cdc_tablet_checkpoint_map_ after leader election, and resets the per-term
  // CDC barrier bookkeeping (see cdc_barriered_tablets_). Must run before
  // LoadCDCStreams().
  Status LoadCDCTabletCheckpoints();

  // Initializes the cached latest handled Hive Metastore notification log event ID
  // after a leader election.
  Status InitLatestNotificationLogEventId();

  // Stores the latest handled Hive Metastore notification log event ID.
  //
  // Must only be called by the singleton notification log listener thread.
  Status StoreLatestNotificationLogEventId(int64_t event_id);

  SysCatalogTable* sys_catalog() { return sys_catalog_.get(); }

  // Returns the Master tablet's RaftConsensus instance if it is initialized, or
  // else a nullptr.
  std::shared_ptr<consensus::RaftConsensus> master_consensus() const;

  // Dump all of the current state about tables and tablets to the
  // given output stream. This is verbose, meant for debugging.
  void DumpState(std::ostream* out) const;

  // Retrieve a table by ID, or null if no such table exists. May fail if the
  // catalog manager is not yet running. Caller must hold leader_lock_.
  //
  // NOTE: This should only be used by tests or web-ui.
  Status GetTableInfo(const std::string& table_id, scoped_refptr<TableInfo>* table);

  // Retrieve a table by table_name, or null if no such table exists.
  //
  // NOTE: This should only be used by tests.
  void GetTableInfoByName(const std::string& table_name, scoped_refptr<TableInfo>* table);

  // Retrieve all known tables, even those that are not running. May fail if
  // the catalog manager is not yet running. Caller must hold leader_lock_.
  //
  // NOTE: This should only be used by tests or web-ui
  void GetAllTables(std::vector<scoped_refptr<TableInfo>>* tables);

  // Retrieve all tables from the normalized_table_names_map_.
  // The normalized_table_names_map_ inherently does not contain soft-deleted
  // or not running tables, so no manual exclusion is needed. May fail if
  // the catalog manager is not yet running. Caller must hold leader_lock_.
  //
  // NOTE: This should only be used by tests or web-ui
  void GetNormalizedTables(std::vector<scoped_refptr<TableInfo>>* tables);

  // Check if a table exists by name, setting 'exist' appropriately. May fail
  // if the catalog manager is not yet running. Caller must hold leader_lock_.
  //
  // NOTE: This should only be used by tests
  Status TableNameExists(const std::string& table_name, bool* exists);

  // Used by ConsensusService to retrieve the TabletReplica for a system
  // table specified by 'tablet_id'.
  //
  // See also: TabletReplicaLookupIf, ConsensusServiceImpl.
  Status GetTabletReplica(const std::string& tablet_id,
                          scoped_refptr<tablet::TabletReplica>* replica) const override;

  void GetTabletReplicas(
      std::vector<scoped_refptr<tablet::TabletReplica>>* replicas) const override;

  const NodeInstancePB& NodeInstance() const override;

  bool IsInitialized() const;

  virtual void StartTabletCopy(
      const consensus::StartTabletCopyRequestPB* req,
      std::function<void(const Status&, tserver::TabletServerErrorPB::Code)> cb) override;

  // Returns this CatalogManager's role in a consensus configuration.
  // CatalogManager is expected to be initialized before calling this method otherwise
  // UNKNOWN_ROLE is returned.
  consensus::RaftPeerPB::Role Role() const;

  // Returns this CatalogManager's role and member type in a consensus configuration.
  // CatalogManager is expected to be initialized before calling this method otherwise
  // <UNKNOWN_ROLE, UNKNOWN_MEMBER_TYPE> is returned.
  consensus::RaftConsensus::RoleAndMemberType GetRoleAndMemberType() const;

  hms::HmsCatalog* hms_catalog() const {
    return hms_catalog_.get();
  }

  master::AuthzProvider* authz_provider() const {
    return authz_provider_.get();
  }

  master::AutoRebalancerTask* auto_rebalancer() const {
    return auto_rebalancer_.get();
  }

  master::AutoLeaderRebalancerTask* auto_leader_rebalancer() const {
    return auto_leader_rebalancer_.get();
  }

  // Returns the normalized form of the provided table name.
  //
  // If the HMS integration is configured and the table name is a valid HMS
  // table name, the normalized form is returned (see HmsCatalog::NormalizeTableName),
  // otherwise a copy of the original table name is returned.
  //
  // If the HMS integration is not configured then a copy of the original table
  // name is returned.
  static std::string NormalizeTableName(const std::string& table_name);

  enum ChangeConfigOp {
    kAddMaster,
    kRemoveMaster
  };

  // Add/remove a master specified by 'hp' and 'uuid' by initiating change config request.
  // RpContext 'rpc' will be used to respond back to the client asynchronously.
  // Returns the status of submission of the request.
  Status InitiateMasterChangeConfig(ChangeConfigOp op, const HostPort& hp,
                                    const std::string& uuid, rpc::RpcContext* rpc);

  // Check whether the reservation period for a soft-deleted table has expired.
  Status GetTableStates(const TableIdentifierPB& table_identifier,
                        TableInfoMapType map_type,
                        bool* is_soft_deleted_table,
                        bool* is_expired_table = nullptr);

  // Move the deleted table to soft-deleted map for keep it temporarily.
  Status MoveToSoftDeletedContainer(const DeleteTableRequestPB& req);

  // Move the soft-deleted table to normal map for recall.
  Status MoveToNormalContainer(const RecallDeletedTableRequestPB& req);

  // Use for seach table with table name.
  scoped_refptr<TableInfo> FindTableWithNameUnlocked(const std::string& table_name,
                                                     TableInfoMapType map_type = kAllTableType);

  void set_ipki_private_key_password(std::string ipki_private_key_password) {
    ipki_private_key_password_ = std::move(ipki_private_key_password);
  }

  void set_tsk_private_key_password(std::string tsk_private_key_password) {
    tsk_private_key_password_ = std::move(tsk_private_key_password);
  }

  // CDC stream management. If 'user' is set, the call is authorized for it,
  // unless it is the service user or a superuser (see the request messages in
  // master.proto). An unset 'user' skips authorization.
  Status CreateCDCStream(const CreateCDCStreamRequestPB* req,
                         CreateCDCStreamResponsePB* resp,
                         const std::optional<std::string>& user);
  Status DeleteCDCStream(const DeleteCDCStreamRequestPB* req,
                         DeleteCDCStreamResponsePB* resp,
                         const std::optional<std::string>& user);
  Status ListCDCStreams(const ListCDCStreamsRequestPB* req,
                        ListCDCStreamsResponsePB* resp,
                        const std::optional<std::string>& user);
  Status GetCDCStreamInfo(const GetCDCStreamInfoRequestPB* req,
                          GetCDCStreamInfoResponsePB* resp,
                          const std::optional<std::string>& user);
  Status AcknowledgeCDCTailLost(const AcknowledgeCDCTailLostRequestPB* req,
                                AcknowledgeCDCTailLostResponsePB* resp,
                                const std::optional<std::string>& user);
  Status UpdateCDCCheckpoint(const UpdateCDCCheckpointRequestPB* req,
                             UpdateCDCCheckpointResponsePB* resp);
  // Applies a batch of checkpoint updates; see UpdateCDCCheckpointsRequestPB.
  Status UpdateCDCCheckpoints(const UpdateCDCCheckpointsRequestPB& req);

  // Recomputes the per-tablet minimum CDC checkpoint across all active,
  // non-expired streams and pushes a WAL (and, for FULL streams, MVCC history)
  // retention barrier to every replica of each CDC tablet. Also releases the
  // barrier for tablets no longer pinned by any live stream, and prunes
  // dropped-partition tablet entries from stream metadata. Run periodically from
  // the catalog manager background task on the leader.
  void RunCDCStreamMaintenance();

  // Phase 2 of the two-phase CDC stream delete (see DeleteCDCStream). Idempotent:
  // for every stream marked DELETING -- and every stream_id with checkpoint rows
  // but no stream row (orphaned rows) -- fans out the retention-barrier RELEASE
  // RPCs to all replicas, removes the per-tablet checkpoint rows, then removes the
  // stream row and drops both in-memory map entries. Safe to re-run on any leader
  // after failover; runs at the start of each RunCDCStreamMaintenance pass.
  // Public so tests can exercise the reap in isolation from the rest of the
  // maintenance pass (barrier recompute / dropped-partition pruning).
  void ReapDeletedCDCStreams();

  // Marks every ACTIVE CDC stream that references a dropped table (one absent
  // from table_ids_map_, or present but in the REMOVED/is_deleted() state) as
  // DELETING, persisting the transition to sys_catalog. The subsequent
  // ReapDeletedCDCStreams pass then releases its barriers and removes its rows.
  //
  // A table drop otherwise leaves its stream ACTIVE in sys_catalog forever (a
  // ghost in ListCDCStreams whose barrier SETs target tablets that no longer
  // exist). This closes it. Called eagerly from DeleteTable (the sole
  // table -> REMOVED transition) and again at the start of every
  // RunCDCStreamMaintenance pass, so it is a durable backstop that self-heals
  // across master failover and the eager call's best-effort failures. Soft-
  // deleted (recallable) tables are deliberately NOT treated as dropped, so a
  // recall leaves the stream intact.
  //
  // Public so tests can exercise it in isolation.
  void MarkDeletingStreamsForDroppedTables();

  // Durably marks the ACTIVE 'stream' DELETING, for the reap to finish.
  // Returns AlreadyPresent if it is not ACTIVE (already being deleted).
  Status MarkCDCStreamDeleting(CDCStreamInfo* stream);

  // Returns ServiceUnavailable if creating the stream of 'req' would exceed
  // --cdc_max_streams or --cdc_max_streams_per_table.
  Status CheckCDCStreamQuotas(const CreateCDCStreamRequestPB& req);

  // Checks that 'user' may create a CDC stream over 'table', which the caller
  // holds locked as 'l': it requires SELECT on all columns plus ALTER, or ALL.
  Status AuthorizeCreateCDCStream(const TableInfo& table,
                                  const TableMetadataLock& l,
                                  const std::string& user);

  // Removes from 'table_ids' the tables whose metadata 'user' may not see.
  // Tables that no longer exist cannot be authorized against: they are removed
  // too, and added to 'dropped_table_ids'.
  Status FilterCDCTablesVisibleToUser(const std::string& user,
                                      std::unordered_set<std::string>* table_ids,
                                      std::unordered_set<std::string>* dropped_table_ids);

  // Whether 'user' may see 'stream', given the tables that
  // FilterCDCTablesVisibleToUser() let it see and found dropped: it must see
  // every table of the stream, except that the owner of the stream also sees
  // it over tables that were dropped.
  static bool IsCDCStreamVisibleToUser(
      const SysCDCStreamEntryPB& stream,
      const std::string& user,
      const std::unordered_set<std::string>& visible_table_ids,
      const std::unordered_set<std::string>& dropped_table_ids);

  // Returns InvalidArgument if 'req' must not be applied: it has a negative
  // op index, or its tablet is not a tablet of its stream.
  Status ValidateCDCCheckpointUpdate(const UpdateCDCCheckpointRequestPB& req);

  // Reconciles CDC stream coverage after ADD_RANGE_PARTITION: for each active
  // stream, enumerates every referenced table's current tablets and writes an
  // op_index=0 checkpoint row (plus a best-effort initial barrier) for any
  // tablet not already present in cdc_tablet_checkpoint_map_. Idempotent;
  // called from RunCDCStreamMaintenance after ReapDeletedCDCStreams so newly
  // written rows are included in the barrier snapshot of the same pass.
  //
  // This is the crash-safe self-heal path: if RegisterNewTabletsWithCDCStreams
  // (the eager AlterTable hook) was skipped or the master failed before it
  // completed, this pass restores correct coverage on the new leader.
  //
  // Public so unit tests can exercise the maintenance-loop path in isolation.
  void ReconcileNewPartitionsForCDCStreams();

 private:
  // Applies 'updates' to the checkpoint rows they name and writes the changed
  // rows to the sys catalog, kCDCCheckpointRowsPerWrite rows per write. The
  // updates for one row are applied in the given order. An update for a stream
  // that is missing or not ACTIVE is skipped and counted in '*num_skipped'.
  // Rows are locked in (stream, tablet) order, and each stream's lock is held
  // in READ mode across the writes, so that a stream cannot become DELETING
  // while a row for it is being written.
  Status WriteCDCCheckpointUpdates(
      const std::vector<const UpdateCDCCheckpointRequestPB*>& updates,
      int* num_skipped);

  // Writes an op_index=0 checkpoint row for (stream_id, tablet_id), a tablet
  // added after the stream was created (the row is marked
  // registered_by_partition_add), into sys_catalog and adds the entry to
  // cdc_tablet_checkpoint_map_ under lock_. 'history_safe_time_micros' is the
  // row's initial history floor (0 for none). Returns OK on success. On failure
  // the caller logs and skips; the next ReconcileNewPartitionsForCDCStreams
  // pass self-heals. 'predecessor_tablet_ids' are the row's
  // predecessor_tablet_ids, see GetCDCPredecessorsOfNewTablet().
  // Returns IllegalState, naming them, if live tablet servers do not advertise
  // the CDC feature in their registration (ServerRegistrationPB.
  // supported_features): tablet servers not upgraded yet, during a rolling
  // upgrade. A tablet server that is down is not checked.
  Status CheckTabletServersSupportCDC() const;

  Status WriteInitialCDCCheckpointForTablet(
      const std::string& stream_id,
      const std::string& tablet_id,
      int64_t now_micros,
      uint64_t history_safe_time_micros,
      const std::vector<std::string>& predecessor_tablet_ids);

  // Returns, sorted, the tablets of dropped range partitions whose range
  // overlaps the range of 'tablet', a tablet added to the table, and whose
  // drop stream 'stream_id' has not acknowledged: the predecessors of
  // 'tablet' in the stream (see
  // SysCDCTabletCheckpointEntryPB.predecessor_tablet_ids). Those are the
  // tablets the stream has a row for that is not drained and either kept for
  // it or, unless the stream's snapshot mode is INITIAL_ONLY, tail-lost (or
  // about to be: the tablet is deleted) and not acknowledged. Such a tablet
  // was dropped before 'tablet' was created, since two tablets of the table
  // never cover the same range at once. Call it only after the AlterTable
  // that created 'tablet' committed its dropped tablets (see AlterTable()).
  std::vector<std::string> GetCDCPredecessorsOfNewTablet(const std::string& stream_id,
                                                         const TabletInfo& tablet);

  // Gives a checkpoint row that has no checkpoint (no op_index: it was created
  // by a tablet server's report for a tablet that had no row, before the
  // tablet was registered) the start of a registered one: op_index 0, the
  // history floor of a FULL stream, and the tablet's predecessors. A no-op if
  // the row has a checkpoint or an active snapshot by now. Sets
  // '*registered' if it wrote the row.
  Status RegisterCDCRowWithoutCheckpoint(const scoped_refptr<CDCTabletCheckpointInfo>& row,
                                         const TabletInfo& tablet, bool is_full,
                                         int64_t now_micros, bool* registered);

  // Returns the MVCC history floor (physical microseconds, 0 for none) that the
  // checkpoint rows of ACTIVE streams require on 'tablet_id': the minimum over
  // the rows of FULL streams and the rows with an active snapshot. Unlike the
  // maintenance pass it applies no expiry or staleness, which only makes it
  // more conservative. The eager barrier pushes send it so that they do not
  // clear the floor other streams need until the next maintenance pass.
  uint64_t GetCDCTabletHistoryFloor(const std::string& tablet_id);

  // Eagerly writes op_index=0 checkpoint rows for 'new_tablets' against every
  // active CDC stream whose table_ids contains 'table_id'. Called from
  // AlterTable after the new tablets are durable in sys_catalog and added to
  // the table, but before SendAlterTableRequest creates them on the tservers.
  // op_index=0 retains WAL from the start of the tablet's life, so the barrier
  // is established before any write can arrive. Best-effort: write failures are
  // logged but do not fail the AlterTable. ReconcileNewPartitionsForCDCStreams
  // self-heals on the next maintenance pass.
  void RegisterNewTabletsWithCDCStreams(
      const std::string& table_id,
      const std::vector<scoped_refptr<TabletInfo>>& new_tablets);

  // Sends an UpdateCDCRetentionBarrier RPC to every replica of 'tablet_id'.
  // 'min_retained_op_index' == -1 releases the WAL anchor; 'history_safe_time_micros'
  // == 0 releases the MVCC history floor. No-op if the tablet is unknown,
  // deleted or has no committed config. Does not hold lock_ across task
  // dispatch.
  // 'barrier_seq' is a sequence from NextCDCBarrierSeq() stamped on the RPC so
  // replicas can discard reordered SET/RELEASE updates (last-writer-wins). See
  // UpdateCDCRetentionBarrierRequestPB.barrier_seq. Unless only a consumer
  // anchor is released, this also makes the next maintenance pass send its
  // barrier for the tablet to every replica (see SetCDCBarrierOnReplicas()).
  //
  // If 'release_consumer_stream_id' is non-empty, each replica also releases the
  // per-(stream, tablet) consumer anchor for that stream (used on stream
  // deletion; see UpdateCDCRetentionBarrierRequestPB.release_consumer_stream_id).
  // If 'skip_barrier_update' is true, only that consumer-anchor release is
  // performed and the aggregate barrier is left untouched (used when the tablet
  // still has other live streams).
  // 'out_tasks', if non-null, receives a scoped_refptr for every RPC task
  // dispatched (one per replica per tablet). Used to confirm that a release
  // reached every replica (see cdc_pending_barrier_releases_).
  // 'tablet_dropped' tells the replicas to reject writes (see
  // UpdateCDCRetentionBarrierRequestPB.tablet_dropped).
  void SendCDCRetentionBarrierToAllReplicas(
      const std::string& tablet_id,
      int64_t min_retained_op_index,
      uint64_t history_safe_time_micros,
      int64_t barrier_seq,
      const std::string& release_consumer_stream_id = "",
      bool skip_barrier_update = false,
      std::vector<scoped_refptr<MonitoredTask>>* out_tasks = nullptr,
      bool tablet_dropped = false);

  // Sends the barrier SET of a maintenance pass to the replicas of 'tablet_id'
  // that need it. A replica gets no new task while its previous one is still
  // running, and an unchanged barrier that a replica acknowledged is sent again
  // only after --cdc_barrier_refresh_interval_ms, or once its tablet server has
  // restarted. 'tablet_dropped' is as for
  // SendCDCRetentionBarrierToAllReplicas(). Called from the catalog manager
  // background task thread only.
  void SetCDCBarrierOnReplicas(const std::string& tablet_id,
                               int64_t min_retained_op_index,
                               uint64_t history_safe_time_micros,
                               int64_t barrier_seq,
                               bool tablet_dropped);

  // Returns the tablet 'tablet_id' and the uuids of the replicas in its
  // committed config, or false if the tablet is unknown, deleted (unless it
  // is kept for CDC, see RetainDroppedTabletForCDC()) or has no committed
  // config.
  bool GetCDCBarrierReplicas(const std::string& tablet_id,
                             scoped_refptr<TabletInfo>* tablet,
                             std::vector<std::string>* replica_uuids);

  // Called when the range partition of tablet 'tablet_id' is dropped, after
  // the drop is durable and before it is committed in memory. Unless
  // --cdc_dropped_tablet_retention_secs is 0, keeps the tablet, instead of
  // deleting it, if an active CDC stream that reads the WAL has not read all
  // of its changes yet. Returns whether it kept it; then the caller sends
  // SendCDCDroppedTabletFence() once the drop is committed. See
  // ReleaseCDCRetainedDroppedTablets() for when the tablet is deleted.
  bool RetainDroppedTabletForCDC(const std::string& tablet_id);

  // Tells the replicas of the dropped tablet 'tablet_id', which is kept for
  // CDC, to reject writes.
  void SendCDCDroppedTabletFence(const std::string& tablet_id);

  // Whether the dropped tablet 'tablet_id' is kept for CDC. Thread-safe; takes
  // only a leaf lock.
  bool IsCDCRetainedDroppedTablet(const std::string& tablet_id) const;

  // Rebuilds cdc_retained_dropped_tablets_ from the checkpoint rows: a dropped
  // tablet is kept while an active stream has a row for it that is neither
  // drained nor tail-lost (see RetainDroppedTabletForCDC()). Called when this
  // master becomes the leader, after the streams and checkpoint rows are
  // loaded.
  void RebuildCDCRetainedDroppedTablets();

  // Deletes the kept dropped tablets that are not in 'needed_tablets' (the
  // tablets an active stream that reads the WAL still needs), or that were dropped more than
  // --cdc_dropped_tablet_retention_secs ago. Before deleting a tablet, marks
  // the rows of the active streams that have not read all of its changes as
  // tail-lost. Called from RunCDCStreamMaintenance().
  void ReleaseCDCRetainedDroppedTablets(
      const std::unordered_set<std::string>& needed_tablets);

  // If 'tablet' is the tablet of a dropped range partition, or 'row', the
  // checkpoint row of the stream for it, is tail-lost, adds the tablet with
  // the state of 'row' to the dropped tablets of 'info', unless the stream
  // acknowledged the loss, and returns true. 'tablet' is null if the master
  // does not know the tablet (any more).
  bool FillCDCDroppedTablet(const TabletInfo* tablet,
                            const CDCTabletCheckpointInfo& row,
                            CDCStreamInfoPB* info);

  // Sets 'rows' to the checkpoint rows of the active streams for 'tablet_id',
  // with 'streaming_only' only those of the streams that read the WAL (whose
  // snapshot mode is not INITIAL_ONLY).
  void GetActiveCDCRowsOfTablet(const std::string& tablet_id,
                                std::vector<scoped_refptr<CDCTabletCheckpointInfo>>* rows,
                                bool streaming_only = false);

  // Marks the checkpoint rows 'rows' of the deleted tablet 'tablet' as
  // tail-lost, except those that are drained or tail-lost already, and
  // records the tablet's partition in them. 'tablet' is null if the master
  // does not know the tablet any more. Returns an error if a row could not
  // be written.
  Status MarkCDCRowsTailLost(const TabletInfo* tablet,
                             const std::vector<scoped_refptr<CDCTabletCheckpointInfo>>& rows);

  // Returns the sequence for the next CDC barrier update: (leader term << 32)
  // | counter, where the counter restarts at each leadership term (see
  // PrepareForLeadershipTask()). Updates of a newer term therefore always
  // outrank those of an older one, whatever the masters' clocks say.
  int64_t NextCDCBarrierSeq() {
    return cdc_barrier_seq_.fetch_add(1, std::memory_order_relaxed) + 1;
  }

  // These tests calls ElectedAsLeaderCb() directly.
  FRIEND_TEST(kudu::client::ClientTest, TestSoftDeleteAndReserveTable);
  FRIEND_TEST(MasterTest, TestShutdownDuringTableVisit);
  FRIEND_TEST(MasterTest, TestGetTableLocationsDuringRepeatedTableVisit);
  FRIEND_TEST(kudu::AuthzTokenTest, TestSingleMasterUnavailable);
  // This test uses ScopedCatalogManagerNotReadyForTests.
  FRIEND_TEST(MasterTest, PrometheusServiceDiscoveryWhenCatalogManagerNotReady);

  // This test calls VisitTablesAndTablets() directly.
  FRIEND_TEST(kudu::CreateTableStressTest, TestConcurrentCreateTableAndReloadMetadata);

  // This test exclusively acquires the leader_lock_ directly.
  FRIEND_TEST(kudu::client::ServiceUnavailableRetryClientTest, CreateTable);

  // // This test calls GetAllTabletsForTests() directly.
  FRIEND_TEST(MasterTest, TestDeletedTablesAndTabletsCleanup);

  friend class AutoRebalancerTest;
  friend class TableLoader;
  friend class TabletLoader;

  typedef std::unordered_map<std::string, scoped_refptr<TableInfo>> TableInfoMap;
  typedef std::unordered_map<std::string, scoped_refptr<TabletInfo>> TabletInfoMap;

  void GetAllTabletsForTests(std::vector<scoped_refptr<TabletInfo>>* tablets);

  // Soft delete the specified table and keep it for reserve time.
  // If 'user' is provided, checks that the user is authorized to delete the table.
  // Otherwise, it indicates its an internal operation (originates from catalog
  // manager).
  Status SoftDeleteTable(const DeleteTableRequestPB& req,
                         DeleteTableResponsePB* resp,
                         rpc::RpcContext* rpc);

  // Recall the specified table. If the table is in soft-deleted state and within the
  // reservation period, the operation make sense. Otherwise, the request will be
  // rejected.
  Status RecallDeletedTable(const RecallDeletedTableRequestPB& req,
                            RecallDeletedTableResponsePB* resp,
                            rpc::RpcContext* rpc);

  // Disable compaction for soft deleted table to improve the scheduling performance
  // of the compaction.
  Status DisableCompactionForSoftDeletedTable(const DeleteTableRequestPB& req,
                                              rpc::RpcContext* rpc);

  // Enable compaction for recalled table to make the recalled table turn to normal.
  Status EnableCompactionforRecalledTable(const RecallDeletedTableRequestPB& req,
                                          rpc::RpcContext* rpc);

  // Check whether the table's write limit is reached,
  // if true, the write permission should be disabled.
  static bool IsTableWriteDisabled(const scoped_refptr<TableInfo>& table,
                                   const std::string& table_name);

  static Status ApplyAlterSchemaSteps(
      const SysTablesEntryPB& current_pb,
      const std::vector<AlterTableRequestPB::Step>& steps,
      Schema* new_schema,
      ColumnId* next_col_id,
      bool* needs_range_bounds_refresh);

  // Common logic for CreateTable and CreateTableWithUser.
  // The rpc context is optional because this function is used by both CreateTable (RPC API)
  // and CreateTableWithUser (REST API). CreateTable passes an RPC context, which provides
  // authentication details, whereas CreateTableWithUser does not and instead relies on
  // an explicitly provided username for authentication.
  Status CreateTableHelper(const CreateTableRequestPB* req,
                          CreateTableResponsePB* resp,
                          rpc::RpcContext* rpc,
                          const std::optional<std::string>& username);

  // Common logic for DeleteTableRpc and DeleteTableWithUser.
  // The rpc context is optional because this function is used by both DeleteTableRpc (RPC API)
  // and DeleteTableWithUser (REST API). DeleteTableRpc passes an RPC context, which provides
  // authentication details, whereas DeleteTableWithUser does not and instead relies on
  // an explicitly provided username for authentication.
  Status DeleteTableHelper(const DeleteTableRequestPB& req,
                           DeleteTableResponsePB* resp,
                           rpc::RpcContext* rpc,
                           const std::optional<std::string>& username);

  // Delete the specified table in the catalog. If 'user' is provided,
  // checks that the user is authorized to delete the table. Otherwise,
  // it indicates its an internal operation (originates from catalog
  // manager).
  //
  // If a notification log event ID is provided, it will be written to the sys
  // catalog.
  Status DeleteTable(const DeleteTableRequestPB& req,
                     DeleteTableResponsePB* resp,
                     std::optional<int64_t> hms_notification_log_event_id,
                     const std::optional<std::string>& user);

  // Common logic for AlterTableRpc and AlterTableWithUser.
  // The rpc context is optional because this function is used by both AlterTableRpc (RPC API)
  // and AlterTableWithUser (REST API). AlterTableRpc passes an RPC context, which provides
  // authentication details, whereas AlterTableWithUser does not and instead relies on
  // an explicitly provided username for authentication.
  Status AlterTableHelper(const AlterTableRequestPB& req,
                          AlterTableResponsePB* resp,
                          rpc::RpcContext* rpc,
                          const std::optional<std::string>& username,
                          AlterType alter_type = AlterType::kNormal);

  // Alter the specified table in the catalog. If 'user' is provided,
  // checks that the user is authorized to alter the table. Otherwise,
  // it indicates its an internal operation (originates from catalog
  // manager).
  //
  // If a notification log event ID is provided, it will be written to the sys
  // catalog along with the altered table metadata.
  Status AlterTable(const AlterTableRequestPB& req,
                    AlterTableResponsePB* resp,
                    std::optional<int64_t> hms_notification_log_event_id,
                    const std::optional<std::string>& user);

  // Called by SysCatalog::SysCatalogStateChanged when this node
  // becomes the leader of a consensus configuration. Executes
  // PrepareForLeadershipTask() via 'worker_pool_'.
  Status ElectedAsLeaderCb();

  // Loops and sleeps until one of the following conditions occurs:
  // 1. The current node is the leader master in the current term
  //    and at least one op from the current term is committed. Returns OK.
  // 2. The current node is not the leader master.
  //    Returns IllegalState.
  // 3. The provided timeout expires. Returns TimedOut.
  //
  // This method is intended to ensure that all operations replicated by
  // previous masters are committed and visible to the local node before
  // reading that data, to ensure consistency across failovers.
  Status WaitUntilCaughtUpAsLeader(const MonoDelta& timeout);

  // Performs several checks before calling VisitTablesAndTablets() to actually
  // reload table/tablet metadata into memory and do other work to update the
  // internal state of this object upon becoming the leader.
  void PrepareForLeadershipTask();

  // Perform necessary work to prepare for running in the follower role.
  // Currently, it's about having a means to authenticate clients by authn tokens.
  Status PrepareFollower(MonoTime* last_tspk_run);

  // Load the cluster ID for the follower catalog manager.
  Status PrepareFollowerClusterId();

  // Prepare CA-related information for the follower catalog manager. Currently,
  // this includes reading the CA information from the system table, creating
  // TLS server certificate request, signing it with the CA key, and installing
  // the certificate TLS server certificates.
  Status PrepareFollowerCaInfo();

  // Read currently active TSK keys from the system table and import their
  // public parts into the token verifier, so it's possible to verify signatures
  // of authn tokens.
  Status PrepareFollowerTokenVerifier();

  // Clears out the existing metadata (by-name map, table-id map, and tablet
  // map), and loads table and tablet metadata into memory.
  Status VisitTablesAndTabletsUnlocked();
  // This is called by tests only.
  Status VisitTablesAndTablets();

  // Helper for initializing 'sys_catalog_'. After calling this
  // method, the caller should call WaitUntilRunning() on sys_catalog_
  // WITHOUT holding 'lock_' to wait for consensus to start for
  // sys_catalog_.
  //
  // This method is thread-safe.
  Status InitSysCatalogAsync(bool is_first_run);

  // Initialize the cluster ID: load the cluster ID record
  // from the system table. If a cluster ID record is not present in the
  // table, generate and store a new one.
  Status InitClusterId();

  // Initialize the IPKI certificate authority: load the CA information record
  // from the system table. If the CA information record is not present in the
  // table, generate and store a new one.
  Status InitCertAuthority();

  // Initialize the IPKI certificate authority with the specified private key
  // and certificate.
  Status InitCertAuthorityWith(std::unique_ptr<security::PrivateKey> key,
                               std::unique_ptr<security::Cert> cert);

  // Load the cluster ID from the system table.
  // If the cluster ID is not found in the table, return Status::NotFound.
  Status LoadClusterId(std::string* cluster_id);

  // Load the IPKI certficate authority information from the system
  // table: the private key and the certificate. If the CA info entry is not
  // found in the table, return Status::NotFound.
  Status LoadCertAuthorityInfo(std::unique_ptr<security::PrivateKey>* key,
                               std::unique_ptr<security::Cert>* cert);

  // Same as above, but it doesn't try to decrypt it even if
  // ipki_private_key_password_ is set, and if it's able to load it, then it
  // encrypts it using the above password and rewrites the system table entry.
  Status LoadAndEncryptCertAuthorityInfo(std::unique_ptr<security::PrivateKey>* key,
                                         std::unique_ptr<security::Cert>* cert);

  // Store cluster ID into the system table.
  Status StoreClusterId(const std::string& cluster_id);

  // Store the IPKI certificate authority information into the system table.
  Status StoreCertAuthorityInfo(const security::PrivateKey& key,
                                const security::Cert& cert);

  // 1. Initialize the TokenSigner (the component which signs authn tokens):
  //      a. Load TSK records from the system table.
  //      b. Import the newly loaded TSK records into the TokenSigner.
  // 2. Check whether it's time to generate a new token signing key.
  //    If yes, then:
  //      a. Generate a new TSK.
  //      b. Store the new TSK one into the system catalog table.
  // 3. Purge expired TSKs from the system table.
  Status InitTokenSigner();

  // Helper for creating the initial TableInfo state
  // Leaves the table "write locked" with the new info in the
  // "dirty" state field.
  scoped_refptr<TableInfo> CreateTableInfo(const CreateTableRequestPB& req,
                                           const Schema& schema,
                                           const PartitionSchema& partition_schema,
                                           TableExtraConfigPB extra_config_pb);

  // Helper for creating the initial TabletInfo state.
  // Leaves the tablet "write locked" with the new info in the
  // "dirty" state field.
  scoped_refptr<TabletInfo> CreateTabletInfo(const scoped_refptr<TableInfo>& table,
                                             const PartitionPB& partition,
                                             const std::optional<std::string>& dimension_label);

  // Builds the TabletLocationsPB for a tablet based on the provided TabletInfo
  // and the replica type filter specified. Populates locs_pb and returns
  // Status::OK on success.
  //
  // If 'ts_infos_dict' is not null, the returned locations use it as a dictionary
  // to reference TSInfoPBs.
  //
  // Returns Status::ServiceUnavailable if tablet is not running.
  Status BuildLocationsForTablet(const scoped_refptr<TabletInfo>& tablet,
                                 master::ReplicaTypeFilter filter,
                                 bool use_external_addr,
                                 TabletLocationsPB* locs_pb,
                                 TSInfosDict* ts_infos_dict);

  // Looks up the table, locks it with the provided lock mode, and, if 'user' is
  // provided, checks that the user is authorized to operate on the table.
  //
  // We expect that our external authorization metadata store uses table name to
  // identify the protected resource. Therefore, the authorization step happens
  // after table locking to ensure the table name is consistent between authorization
  // of a particular action on the table and the client-visible execution of that
  // action. Consider the following scenario,
  //  1. Alice has RENAME privileges on table B. Bob has DROP privileges on table B.
  //  2. Alice tries to rename B to A, at the same time that Bob tries to drop B.
  //  3. If we were to authorize before locking, there may be a privilege
  //     escalation where Bob drops table A that he has no permission to drop.
  //
  // If the table does not exist, NOT_AUTHORIZED error status is returned and the
  // appropriate error code is set in the response, to avoid leaking whether the
  // table exists. One exception is when the user is authorized to operate on the
  // table, then TABLE_NOT_FOUND error status is returned.
  template<typename ReqClass, typename RespClass, typename F>
  Status FindLockAndAuthorizeTable(const ReqClass& request,
                                   RespClass* response,
                                   LockMode lock_mode,
                                   F authz_func,
                                   const std::optional<std::string>& user,
                                   scoped_refptr<TableInfo>* table_info,
                                   TableMetadataLock* table_lock,
                                   TableInfoMapType map_type = kAllTableType);

  // Extract the set of tablets that must be processed because not running yet.
  void ExtractTabletsToProcess(std::vector<scoped_refptr<TabletInfo>>* tablets_to_process);

  // Extract the set of tables and tablets that have been deleted or replaced.
  void ExtractDeletedTablesAndTablets(std::vector<scoped_refptr<TableInfo>>* deleted_tables,
                                      std::vector<scoped_refptr<TabletInfo>>* deleted_tablets);

  // Check if it's time to generate a new Token Signing Key for TokenSigner.
  // If so, generate one and persist it into the system table. After that,
  // push it into the TokenSigner's key queue.
  Status TryGenerateNewTskUnlocked();

  // Load non-expired TSK entries from the system table.
  // Once done, initialize TokenSigner with the loaded entries.
  Status LoadTskEntries(std::set<std::string>* expired_entry_ids);

  // Load non-expired TSK entries from the system table, extract the public
  // part from those, and return them with the 'key' output parameter.
  Status LoadTspkEntries(std::vector<security::TokenSigningPublicKeyPB>* keys);

  // Delete TSK entries with the specified entry identifiers
  // (identifiers correspond to the 'entry_id' column). The 'entry_ids'
  // container must not be empty.
  Status DeleteTskEntries(const std::set<std::string>& entry_ids);

  Status ApplyAlterPartitioningSteps(
      const scoped_refptr<TableInfo>& table,
      const Schema& client_schema,
      const std::vector<AlterTableRequestPB::Step>& steps,
      TableMetadataLock* l,
      std::vector<scoped_refptr<TabletInfo>>* tablets_to_add,
      std::vector<scoped_refptr<TabletInfo>>* tablets_to_drop,
      bool* partition_schema_updated);

  // Task that takes care of the tablet assignments/creations.
  // Loops through the "not created" tablets and sends a CreateTablet() request.
  Status ProcessPendingAssignments(const std::vector<scoped_refptr<TabletInfo> >& tablets);

  // Selects the tservers where the newly-created tablet's replicas will be
  // placed, populating its consensus configuration in the process.
  // Returns InvalidArgument if there are not enough live tservers to host
  // the required number of replicas. 'tablet' must not be null.
  Status SelectReplicasForTablet(const PlacementPolicy& policy,
                                 TabletInfo* tablet);

  // Handles 'tablet' currently in the PREPARING state.
  //
  // Transitions it to the CREATING state and prepares CreateTablet RPCs.
  void HandleAssignPreparingTablet(const scoped_refptr<TabletInfo>& tablet,
                                   DeferredAssignmentActions* deferred);

  // Handles 'tablet' currently in the CREATING state.
  //
  // If a CreateTablet RPC timed out, marks 'tablet' as REPLACED and replaces
  // it with a new CREATING tablet, which is written to in 'new_tablet'.
  void HandleAssignCreatingTablet(const scoped_refptr<TabletInfo>& tablet,
                                  DeferredAssignmentActions* deferred,
                                  scoped_refptr<TabletInfo>* new_tablet);

  void HandleTabletSchemaVersionReport(const scoped_refptr<TabletInfo>& tablet,
                                       uint32_t version);

  // Send the "create tablet request" to all peers of a particular tablet.
  //
  // The creation is async, and at the moment there is no error checking on the
  // caller side. We rely on the assignment timeout. If we don't see the tablet
  // after the timeout, we regenerate a new one and proceed with a new
  // assignment/creation.
  //
  // This method is part of the "ProcessPendingAssignments()"
  //
  // This must be called after persisting the tablet state as
  // CREATING to ensure coherent state after Master failover.
  //
  // The tablet lock must be acquired for reading before making this call.
  void SendCreateTabletRequest(const scoped_refptr<TabletInfo>& tablet,
                               const TabletMetadataLock& tablet_lock);

  // Send the "alter table request" to all tablets of the specified table.
  void SendAlterTableRequest(const scoped_refptr<TableInfo>& table);

  // Send the "delete tablet request" to all replicas of all tablets of the
  // specified table.
  void SendDeleteTableRequest(const scoped_refptr<TableInfo>& table,
                              const std::string& deletion_msg);

  // Send the "delete tablet request" to all replicas of the specified tablet.
  //
  // The tablet lock must be acquired for reading before making this call.
  void SendDeleteTabletRequest(const scoped_refptr<TabletInfo>& tablet,
                               const TabletMetadataLock& tablet_lock,
                               const std::string& deletion_msg);

  void ResetTableLocationsCache();

  // Fill in the reply of ListTables request.
  static void FillListTablesResponse(const std::string& table_name,
                                     const scoped_refptr<TableInfo>& table_info,
                                     int replica_num,
                                     bool list_tablet_with_partition,
                                     ListTablesResponsePB* resp);

  // Task that takes care of deleted tables, is called in a backgroud thread.
  // Clean up the metadata of tables if the time since they were deleted has passed
  // 'FLAGS_metadata_for_deleted_table_and_tablet_reserved_secs'.
  Status ProcessDeletedTables(const std::vector<scoped_refptr<TableInfo>>& tables,
                              time_t current_timestamp);

  // Tasks that takes care of delete tablets, similar to 'ProcessDeletedTables'.
  Status ProcessDeletedTablets(const std::vector<scoped_refptr<TabletInfo>>& tablets,
                               time_t current_timestamp);

  std::string GenerateId() { return oid_generator_.Next(); }

  // Conventional "T xxx P yyy: " prefix for logging.
  std::string LogPrefix() const;

  // Aborts all tasks belonging to 'tables' and waits for them to finish.
  void AbortAndWaitForAllTasks(const std::vector<scoped_refptr<TableInfo>>& tables);

  // Wait for the Hive Metastore notification log listener to process the latest
  // events, if the HMS integration is enabled. Handles setting the correct
  // response code in the case of an error.
  template <typename RespClass>
  Status WaitForNotificationLogListenerCatchUp(RespClass* resp,
                                               rpc::RpcContext* rpc);

  enum class ValidateType {
    kCreateTable = 0,
    kAlterTable,
  };
  template<typename RespClass>
  Status ValidateNumberReplicas(const std::string& normalized_table_name,
                                RespClass* resp, ValidateType type,
                                const std::optional<int>& partitions_count,
                                int num_replicas);

  // TODO(unknown): the maps are a little wasteful of RAM, since the TableInfo/TabletInfo
  // objects have a copy of the string key. But STL doesn't make it
  // easy to make a "gettable set".

  // Lock protecting the various maps and sets below.
  mutable rw_spinlock lock_;

  // Table maps: table-id -> TableInfo and normalized-table-name -> TableInfo
  TableInfoMap table_ids_map_;
  TableInfoMap normalized_table_names_map_;
  // Table maps: soft-deleted-table-name -> TableInfo
  TableInfoMap soft_deleted_table_names_map_;

  // Tablet maps: tablet-id -> TabletInfo
  TabletInfoMap tablet_map_;

  // CDC stream maps: stream-id -> CDCStreamInfo
  CDCStreamInfoMap cdc_stream_map_;

  // Serializes CreateCDCStream calls. See CheckCDCStreamQuotas().
  std::mutex cdc_create_stream_lock_;

  // CDC per-tablet checkpoints: stream-id -> (tablet-id -> CDCTabletCheckpointInfo).
  // Guarded by lock_ for the map structure itself; each entry carries its own
  // CowObject lock for its metadata. See UpdateCDCCheckpoint.
  CDCTabletCheckpointMap cdc_tablet_checkpoint_map_;

  // Set of tablet ids that may still hold a CDC retention barrier this master
  // is responsible for: the tablets pinned or held on the previous pass, the
  // releases deferred by the per-pass cap, and the releases not yet confirmed
  // (see cdc_pending_barrier_releases_). Used to detect tablets that are no
  // longer pinned by any live (active, non-expired) stream so their barriers
  // can be released. A new leader seeds it with every tablet that has a
  // checkpoint row (see LoadCDCTabletCheckpoints), because it cannot know which
  // barriers the previous leader set or still owed a release for. Accessed
  // only from the catalog manager background task thread, and from
  // PrepareForLeadershipTask while leader_lock_ is held exclusively.
  std::unordered_set<std::string> cdc_barriered_tablets_;

  // tablet id -> the RELEASE tasks of the last barrier release that
  // RunCDCStreamMaintenance dispatched for it. A tablet stays in
  // cdc_barriered_tablets_ until every task completes; a task that failed (it
  // gives up after about two maintenance passes, see
  // AsyncUpdateCDCRetentionBarrier, or the replica reported it superseded) or
  // was aborted makes the next pass send the release again. Same access rules
  // as cdc_barriered_tablets_.
  std::unordered_map<std::string,
                     std::vector<scoped_refptr<MonitoredTask>>> cdc_pending_barrier_releases_;

  // Tablet ids that received an eager retention-barrier SET outside the
  // maintenance loop's pin path -- the initial barrier push in CreateCDCStream
  // (a tablet that already has consensus state, so the SET registers a real
  // anchor on its replicas). Without recording these, a stream that expires or goes stale
  // before any maintenance pass pins it would never be entered into
  // cdc_barriered_tablets_, so the release-diff below would never release the
  // eagerly-pushed anchor and it would pin WAL/history forever. Each maintenance
  // pass drains this set into cdc_barriered_tablets_ so the normal release diff
  // reclaims it exactly once when the stream stops pinning. Guarded by lock_
  // because CreateCDCStream runs on an RPC thread, not the maintenance thread.
  std::unordered_set<std::string> cdc_eager_barriered_tablets_;

  // The tablets whose range partition was dropped and which are kept for CDC
  // streams to read the rest of their changes (see RetainDroppedTabletForCDC()).
  // Guarded by cdc_retained_dropped_tablets_lock_, a leaf lock, because
  // ProcessTabletReport() reads it with tablet metadata locks held.
  std::unordered_set<std::string> cdc_retained_dropped_tablets_;
  mutable simple_spinlock cdc_retained_dropped_tablets_lock_;

  // Per-stream RELEASE task handles spawned by
  // ReapDeletedCDCStreams. Stream-row removal is deferred until every task for
  // that stream has completed, so the barrier RELEASE has reached every replica
  // before the DELETING marker is erased. A task that failed (it gives up after
  // about two maintenance passes, see AsyncUpdateCDCRetentionBarrier, or the
  // replica reported it superseded) or was aborted makes the next pass
  // dispatch the stream's releases again instead of counting them as
  // delivered.
  //
  // Per leadership term: cleared when this master becomes leader (the
  // leadership change aborted the tasks), so the reap re-runs pass A. Same
  // access rules as cdc_barriered_tablets_.
  std::unordered_map<std::string,
                     std::vector<scoped_refptr<MonitoredTask>>> pending_release_tasks_;

  // See NextCDCBarrierSeq(). Reset to (term << 32) when this master becomes
  // the leader.
  std::atomic<int64_t> cdc_barrier_seq_{0};

  // The last barrier SET sent by a maintenance pass to a replica of a pinned
  // tablet (see SetCDCBarrierOnReplicas()).
  struct CDCBarrierReplicaState {
    // The task, or null once a pass saw it finish: a finished task still holds
    // its request, response and RPC buffers, so only its outcome is kept.
    scoped_refptr<MonitoredTask> task;
    // Whether the finished task delivered the barrier. Valid if 'task' is null.
    bool delivered;
    int64_t min_retained_op_index;
    uint64_t history_safe_time_micros;
    bool tablet_dropped;
    // Instance sequence number of the replica's tablet server when the task
    // was sent, or -1 if the tablet server was not known.
    int64_t ts_instance_seqno;
    MonoTime sent_time;
  };
  // tablet id -> replica (tablet server uuid) -> state. Holds the pinned
  // tablets of the last maintenance pass. Reset when this master becomes the
  // leader. Guarded by cdc_barrier_replica_state_lock_, because
  // SendCDCRetentionBarrierToAllReplicas() runs on RPC threads too.
  std::unordered_map<std::string,
                     std::unordered_map<std::string, CDCBarrierReplicaState>>
      cdc_barrier_replica_state_;
  simple_spinlock cdc_barrier_replica_state_lock_;

 public:
  // Cumulative counters for CDC retention-barrier release fan-out, updated by
  // RunCDCStreamMaintenance. Exposed for observability (an operator can watch
  // 'deferred' rise when a mass expiry engages the
  // --cdc_max_barrier_releases_per_run throttle) and for tests. Monotonic;
  // written only from the single background task thread, read atomically.
  int64_t cdc_barrier_releases_total() const {
    return cdc_barrier_releases_total_.load();
  }
  int64_t cdc_barrier_releases_deferred_total() const {
    return cdc_barrier_releases_deferred_total_.load();
  }
  // Number of (stream, tablet) checkpoints that expired, and that became stale,
  // since this catalog manager was created. See RunCDCStreamMaintenance().
  int64_t cdc_tablet_checkpoint_expirations() const {
    return cdc_tablet_checkpoint_expirations_.load();
  }
  int64_t cdc_tablet_checkpoint_stale_events() const {
    return cdc_tablet_checkpoint_stale_events_.load();
  }
  // Number of tablets that may still hold a CDC retention barrier (pinned, held
  // or with a release not yet confirmed), as of the end of the last maintenance
  // pass. Snapshot of cdc_barriered_tablets_.size().
  int64_t cdc_barriered_tablet_count() const {
    return cdc_barriered_tablet_count_.load();
  }

  // Test-only: override the CDC staleness grace floor (see cdc_leader_ready_micros_)
  // so a test can deterministically place the "leader became ready" instant before
  // or after a doctored checkpoint's last-advance time, without depending on real
  // elapsed time.
  void set_cdc_leader_ready_micros_for_tests(int64_t v) {
    cdc_leader_ready_micros_.store(v, std::memory_order_release);
  }

  // Test-only: override the in-memory advance-attempt timestamp for a specific
  // (stream_id, tablet_id) checkpoint, simulating a consumer that is advancing
  // but whose sys-catalog writes are failing. Used to verify that
  // RunCDCStreamMaintenance holds the barrier while advance attempts are recent,
  // and still releases it once attempts also go stale (the truly-stuck case).
  void set_last_checkpoint_advance_attempt_micros_for_tests(
      const std::string& stream_id, const std::string& tablet_id, int64_t v);

  // Test-only: inject a mock task into pending_release_tasks_ for a stream,
  // simulating an in-flight RELEASE RPC. Used to exercise the reap guard
  // without real tablet servers. Must be called only from the test thread while
  // the background maintenance task is effectively frozen (e.g. via
  // --cdc_bg_scan_interval_ms set to a large value).
  void inject_pending_release_task_for_tests(const std::string& stream_id,
                                             scoped_refptr<MonitoredTask> task) {
    pending_release_tasks_[stream_id].push_back(std::move(task));
  }

  // Test-only: the number of finished barrier SET tasks of 'tablet_id' that
  // the maintenance pass still references (see CDCBarrierReplicaState).
  int NumFinishedCDCBarrierTasksHeldForTests(const std::string& tablet_id);

 private:
  std::atomic<int64_t> cdc_barrier_releases_total_{0};
  std::atomic<int64_t> cdc_barrier_releases_deferred_total_{0};
  std::atomic<int64_t> cdc_barriered_tablet_count_{0};
  std::atomic<int64_t> cdc_tablet_checkpoint_expirations_{0};
  std::atomic<int64_t> cdc_tablet_checkpoint_stale_events_{0};

  // Stream and checkpoint health as of the end of the last maintenance pass,
  // exported by FunctionGauges. See the metric definitions.
  std::atomic<int64_t> cdc_streams_active_{0};
  std::atomic<int64_t> cdc_streams_deleting_{0};
  std::atomic<int64_t> cdc_tablet_checkpoints_expired_{0};
  std::atomic<int64_t> cdc_tablet_checkpoints_stale_{0};
  std::atomic<int64_t> cdc_max_checkpoint_age_micros_{0};
  std::atomic<int64_t> cdc_dropped_tablets_tail_lost_{0};

  // Liveness signals for the CDC maintenance loop, stamped at the end of each
  // completed pass by RunCDCStreamMaintenance(). Written from the background
  // task thread, read atomically by the FunctionGauge callbacks below.
  std::atomic<int64_t> cdc_maintenance_last_run_micros_{0};
  std::atomic<int64_t> cdc_maintenance_last_run_duration_micros_{0};

  // Counter incremented once per completed maintenance pass.
  scoped_refptr<Counter> cdc_maintenance_runs_;
  // Mirror the atomics of the same names above; null without a metric entity.
  scoped_refptr<Counter> cdc_barrier_releases_total_metric_;
  scoped_refptr<Counter> cdc_barrier_releases_deferred_total_metric_;
  scoped_refptr<Counter> cdc_tablet_checkpoint_expirations_metric_;
  scoped_refptr<Counter> cdc_tablet_checkpoint_stale_events_metric_;

  // Names of tables that are currently reserved by CreateTable() or AlterTable().
  //
  // As a rule, operations that add new table names should do so as follows:
  // 1. Acquire lock_.
  // 2. Ensure normalized_table_names_map_ does not contain the new normalized name.
  // 3. Ensure reserved_normalized_table_names_ does not contain the new normalized name.
  // 4. Add the new normalized name to reserved_normalized_table_names_.
  // 5. Release lock_.
  // 6. Perform the operation.
  // 7. If it succeeded, add the normalized name to normalized_table_names_map_ with lock_ held.
  // 8. Remove the new normalized name from reserved_normalized_table_names_ with lock_ held.
  std::unordered_set<std::string> reserved_normalized_table_names_;

  Master *master_;
  ObjectIdGenerator oid_generator_;

  // Random number generator used for selecting replica locations.
  ThreadSafeRandom rng_;

  std::unique_ptr<SysCatalogTable> sys_catalog_;

  // Background thread, used to execute the catalog manager tasks
  // like the assignment and cleaner
  friend class CatalogManagerBgTasks;
  std::unique_ptr<CatalogManagerBgTasks> background_tasks_;

  std::unique_ptr<hms::HmsCatalog> hms_catalog_;
  std::unique_ptr<HmsNotificationLogListenerTask> hms_notification_log_listener_;

  std::unique_ptr<master::AuthzProvider> authz_provider_;

  std::unique_ptr<AutoRebalancerTask> auto_rebalancer_;

  std::unique_ptr<AutoLeaderRebalancerTask> auto_leader_rebalancer_;

  enum State {
    kConstructed,
    kStarting,
    kRunning,
    kClosing
  };

  static const char* StateToString(State state);

  // Temporarily makes the catalog manager appear "not ready" by changing its
  // state. Only for tests!
  class ScopedCatalogManagerNotReadyForTests {
   public:
    explicit ScopedCatalogManagerNotReadyForTests(CatalogManager* catalog)
        : catalog_(catalog) {
      std::lock_guard l(catalog_->state_lock_);
      old_state_ = catalog_->state_;
      catalog_->state_ = kStarting;
    }

    virtual ~ScopedCatalogManagerNotReadyForTests() {
      std::lock_guard l(catalog_->state_lock_);
      catalog_->state_ = old_state_;
    }

   private:
    CatalogManager* catalog_;
    State old_state_;

    DISALLOW_COPY_AND_ASSIGN(ScopedCatalogManagerNotReadyForTests);
  };

  // Lock protecting state_, leader_ready_term_
  mutable simple_spinlock state_lock_;
  State state_;

  static const char* ChangeConfigOpToString(ChangeConfigOp type);

  // Singleton pool that serializes invocations of ElectedAsLeaderCb().
  std::unique_ptr<ThreadPool> leader_election_pool_;

  // This field is updated when a node becomes leader master,
  // waits for all outstanding uncommitted metadata (table and tablet metadata)
  // in the sys catalog to commit, and then reads that metadata into in-memory
  // data structures. This is used to "fence" client and tablet server requests
  // that depend on the in-memory state until this master can respond
  // correctly.
  int64_t leader_ready_term_;

  // Wall-clock micros at which this master last became a ready leader (set right
  // after leader_ready_term_). RunCDCStreamMaintenance() uses it as a grace floor
  // for the --cdc_max_staleness_ms guard: a stream cannot be declared stale until
  // at least that window has elapsed since this leader became ready. Without it, a
  // master that was unreachable longer than the staleness window would, on the
  // first maintenance pass after recovery, immediately release retention barriers
  // for consumers that were healthy all along (PersistCheckpoint had merely been
  // failing against the down master) -- silently GC'ing WAL they still need.
  // Read lock-free from the single-threaded bg maintenance task.
  std::atomic<int64_t> cdc_leader_ready_micros_{0};

  // This field is updated when a node becomes leader master, and the HMS
  // integration is enabled. It caches the latest processed Hive Metastore
  // notification log event ID so that every request does not need to hit the
  // sys catalog. Must only be written to by the HMS notification log listener
  // thread.
  std::atomic<int64_t> hms_notification_log_event_id_;

  // Lock used to fence operations and leader elections. All logical operations
  // (i.e. create table, alter table, etc.) should acquire this lock for
  // reading. Following an election where this master is elected leader, it
  // should acquire this lock for writing before reloading the metadata.
  //
  // Readers should not acquire this lock directly; use ScopedLeaderSharedLock
  // instead.
  //
  // Always acquire this lock before state_lock_.
  RWMutex leader_lock_;

  // Password for the encrypted IPKI and TSK private keys stored in the
  // sys-catalog table.
  std::string ipki_private_key_password_;
  std::string tsk_private_key_password_;

  // Async operations are accessing some private methods
  // (TODO: this stuff should be deferred and done in the background thread)
  friend class AsyncAlterTable;

  // LRU cache to store responses generated by GetTableLocations().
  std::unique_ptr<TableLocationsCache> table_locations_cache_;

  // Lock protecting cluster_id_.
  mutable simple_spinlock cluster_id_lock_;
  std::string cluster_id_;

  bool is_joining_existing_cluster_;

  // NOTE: this must be the last member to be destructed. It detaches the CDC
  // FunctionGauge callbacks before the atomics they read are destroyed.
  // (Members are destructed in reverse declaration order, so "last" here means
  // "destructed first".)
  FunctionGaugeDetacher cdc_metric_detacher_;

  DISALLOW_COPY_AND_ASSIGN(CatalogManager);
};

} // namespace master
} // namespace kudu
