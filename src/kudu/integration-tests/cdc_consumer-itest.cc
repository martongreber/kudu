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

// End-to-end tests of CDCConsumer on a cluster with three tablet servers and
// RF 3: the consumer's copy of the table (a CDCMirror) must equal the table
// after leader changes, tablet server restarts and consumer restarts, for
// every column type, across schema changes, and across range partitions that
// are added, dropped and added again.

#include <algorithm>
#include <atomic>
#include <cstdint>
#include <functional>
#include <initializer_list>
#include <iterator>
#include <limits>
#include <map>
#include <memory>
#include <mutex>
#include <ostream>
#include <set>
#include <string>
#include <thread>
#include <tuple>
#include <type_traits>
#include <utility>
#include <vector>

#include <gflags/gflags_declare.h>
#include <glog/logging.h>
#include <gtest/gtest.h>

#include "kudu/cdc/cdc_client.h"
#include "kudu/cdc/cdc_consumer.h"
#include "kudu/client/client.h"
#include "kudu/client/schema.h"
#include "kudu/client/shared_ptr.h" // IWYU pragma: keep
#include "kudu/client/value.h"
#include "kudu/client/write_op.h"
#include "kudu/common/partial_row.h"
#include "kudu/common/schema.h"
#include "kudu/consensus/consensus.pb.h"
#include "kudu/consensus/metadata.pb.h"
#include "kudu/gutil/map-util.h"
#include "kudu/gutil/ref_counted.h"
#include "kudu/gutil/strings/join.h"
#include "kudu/gutil/strings/substitute.h"
#include "kudu/integration-tests/cdc_mirror.h"
#include "kudu/integration-tests/internal_mini_cluster-itest-base.h"
#include "kudu/master/master.pb.h"
#include "kudu/master/mini_master.h"
#include "kudu/mini-cluster/internal_mini_cluster.h"
#include "kudu/tablet/tablet.h"
#include "kudu/tablet/tablet_metadata.h"
#include "kudu/tablet/tablet_replica.h"
#include "kudu/tserver/mini_tablet_server.h"
#include "kudu/tserver/tablet_server.h"
#include "kudu/tserver/ts_tablet_manager.h"
#include "kudu/util/countdown_latch.h"
#include "kudu/util/decimal_util.h"
#include "kudu/util/int128.h"
#include "kudu/util/monotime.h"
#include "kudu/util/net/sockaddr.h"
#include "kudu/util/random.h"
#include "kudu/util/scoped_cleanup.h"
#include "kudu/util/slice.h"
#include "kudu/util/status.h"
#include "kudu/util/test_macros.h"
#include "kudu/util/test_util.h"

DECLARE_bool(catalog_manager_check_ts_count_for_create_table);
DECLARE_bool(cdc_enabled);
DECLARE_int32(catalog_manager_bg_task_wait_ms);
DECLARE_int32(cdc_bg_scan_interval_ms);
DECLARE_int32(cdc_dropped_tablet_retention_secs);
DECLARE_int32(cdc_max_records_per_response);
DECLARE_int32(cdc_tablet_rescan_interval_ms);
DECLARE_int64(cdc_checkpoint_persist_interval_ms);

using kudu::cdc::CDCClient;
using kudu::cdc::CDCConsumer;
using kudu::cdc::CDCRecordBatch;
using kudu::cdc::CDCStreamOptions;
using kudu::cdc::CDCTableMetadata;
using kudu::cdc::CDCTabletProgress;
using kudu::cdc::CDCTabletState;
using kudu::client::KuduColumnSchema;
using kudu::client::KuduSchema;
using kudu::client::KuduSchemaBuilder;
using kudu::client::KuduSession;
using kudu::client::KuduTable;
using kudu::client::KuduTableAlterer;
using kudu::client::KuduTableCreator;
using kudu::client::KuduValue;
using kudu::client::KuduWriteOperation;
using kudu::consensus::RaftPeerPB;
using kudu::itest::CDCMirror;
using kudu::master::CDCStreamConfigPB;
using kudu::tablet::TabletReplica;
using std::atomic;
using std::string;
using std::thread;
using std::unique_ptr;
using std::vector;
using strings::Substitute;

namespace kudu {

namespace {
constexpr const char* kTableName = "cdc_consumer_itest";
constexpr int kRangeWidth = 1000;
const MonoDelta kTimeout = MonoDelta::FromSeconds(30);
} // anonymous namespace

class CDCConsumerITest : public MiniClusterITestBase {
 protected:
  void SetUp() override {
    KuduTest::SetUp();
    FLAGS_cdc_enabled = true;
    FLAGS_catalog_manager_check_ts_count_for_create_table = false;
    FLAGS_catalog_manager_bg_task_wait_ms = 100;
    FLAGS_cdc_bg_scan_interval_ms = 100;
    FLAGS_cdc_tablet_rescan_interval_ms = 500;
    FLAGS_cdc_checkpoint_persist_interval_ms = 100;
  }

  void TearDown() override {
    StopWriter();
    if (consumer_) {
      consumer_->Stop();
      consumer_.reset();
    }
    cdc_client_.reset();
    MiniClusterITestBase::TearDown();
  }

  // Starts a cluster of three tablet servers, and creates the table with
  // 'schema', RF 3 and a range partition [i * kRangeWidth, (i + 1) *
  // kRangeWidth) for each i < 'num_ranges', with 'num_hash_buckets' hash
  // buckets by the key if it is not 0.
  void StartClusterAndCreateTable(const KuduSchema& schema, int num_ranges,
                                  int num_hash_buckets = 0) {
    NO_FATALS(StartCluster(3));
    unique_ptr<KuduTableCreator> creator(client_->NewTableCreator());
    creator->table_name(kTableName)
        .schema(&schema)
        .set_range_partition_columns({ "key" })
        .num_replicas(3);
    if (num_hash_buckets > 0) {
      creator->add_hash_partitions({ "key" }, num_hash_buckets);
    }
    for (int i = 0; i < num_ranges; i++) {
      unique_ptr<KuduPartialRow> lb(schema.NewRow());
      unique_ptr<KuduPartialRow> ub(schema.NewRow());
      ASSERT_OK(lb->SetInt32("key", i * kRangeWidth));
      ASSERT_OK(ub->SetInt32("key", (i + 1) * kRangeWidth));
      creator->add_range_partition(lb.release(), ub.release());
    }
    ASSERT_OK(creator->Create());
    CDCClient::Options opts;
    opts.master_addresses.push_back(cluster_->mini_master()->bound_rpc_addr().ToString());
    opts.rpc_timeout = kTimeout;
    ASSERT_OK(CDCClient::Create(std::move(opts), &cdc_client_));
  }

  static KuduSchema KeyValSchema() {
    KuduSchema schema;
    KuduSchemaBuilder b;
    b.AddColumn("key")->Type(KuduColumnSchema::INT32)->NotNull()->PrimaryKey();
    b.AddColumn("val")->Type(KuduColumnSchema::INT32);
    CHECK_OK(b.Build(&schema));
    return schema;
  }

  void CreateStream(CDCStreamConfigPB::RecordType record_type,
                    CDCStreamConfigPB::SnapshotMode snapshot_mode) {
    CDCStreamOptions opts;
    opts.record_type = record_type;
    opts.snapshot_mode = snapshot_mode;
    ASSERT_OK(cdc_client_->CreateStream(kTableName, opts, &stream_id_));
    CDCTableMetadata md;
    ASSERT_OK(cdc_client_->GetTableMetadata(kTableName, /*by_id=*/false, &md));
    mirror_.reset(new CDCMirror({ md.schema.column_id(0) },
                                record_type == CDCStreamConfigPB::FULL));
  }

  // Starts a consumer of the stream that applies its records to 'mirror_'
  // and checks that every value was decoded.
  void StartConsumer(CDCConsumer::StartMode start_mode) {
    CDCConsumer::Options opts;
    opts.stream_id = stream_id_;
    opts.start_mode = start_mode;
    opts.checkpoint_interval = MonoDelta::FromMilliseconds(100);
    opts.min_poll_backoff = MonoDelta::FromMilliseconds(20);
    opts.max_poll_backoff = MonoDelta::FromMilliseconds(200);
    opts.fail_on_tail_lost = fail_on_tail_lost_;
    opts.on_tablet_stopped = [this](const CDCTabletProgress& p) {
      // The rows of a tablet whose changes were lost are gone too.
      if (p.state == CDCTabletState::kDropped && (!p.dropped_tail_lost || allow_tail_lost_)) {
        mirror_->RemoveTabletRows(p.tablet_id);
        if (p.dropped_tail_lost) {
          num_tail_lost_drops_++;
        }
        if (drop_hook_) {
          drop_hook_(p);
        }
        return;
      }
      AddError(Substitute("tablet $0 stopped in $1: $2", p.tablet_id,
                          cdc::CDCTabletStateToString(p.state), p.terminal_error.ToString()));
    };
    ASSERT_OK(CDCConsumer::Create(cdc_client_.get(), std::move(opts), &consumer_));
    ASSERT_OK(consumer_->Start([this](const CDCRecordBatch& batch) {
      if (batch_hook_) {
        batch_hook_(batch);
      }
      for (const auto& r : batch.records) {
        for (const auto* cols : { &r.after, &r.before }) {
          for (const auto& c : *cols) {
            if (check_decoded_ && !c.decode_ok && !c.is_null) {
              AddError(Substitute("column $0 of a record of tablet $1 was not decoded",
                                  c.name, batch.tablet_id));
            }
          }
        }
      }
      mirror_->Apply(batch);
      return Status::OK();
    }));
  }

  void RestartConsumer(CDCConsumer::StartMode start_mode) {
    WARN_NOT_OK(consumer_->Flush(), "flush failed");
    consumer_->Stop();
    consumer_.reset();
    NO_FATALS(StartConsumer(start_mode));
  }

  void AddError(string error) {
    LOG(WARNING) << error;
    std::lock_guard<std::mutex> l(lock_);
    errors_.emplace_back(std::move(error));
  }

  // The consumer's copy of the table equals the table, and nothing went wrong.
  void CheckCopy() {
    client::sp::shared_ptr<KuduTable> table;
    ASSERT_OK(client_->OpenTable(kTableName, &table));
    ASSERT_EVENTUALLY([&] {
      CDCTableMetadata md;
      ASSERT_OK(cdc_client_->GetTableMetadata(kTableName, /*by_id=*/false, &md));
      string diff;
      ASSERT_OK(mirror_->CompareWithTable(table.get(), md.schema, &diff));
      ASSERT_TRUE(diff.empty()) << diff << ProgressToString();
    });
    EXPECT_TRUE(mirror_->violations().empty()) << JoinStrings(mirror_->violations(), "\n");
    std::lock_guard<std::mutex> l(lock_);
    EXPECT_TRUE(errors_.empty()) << JoinStrings(errors_, "\n");
  }

  // The consumer's progress on each tablet, for failure messages.
  string ProgressToString() const {
    if (!consumer_) return "";
    vector<CDCTabletProgress> progress;
    consumer_->GetProgress(&progress);
    string out = "consumer progress:\n";
    for (const auto& p : progress) {
      out += Substitute("  tablet $0: $1, delivered $2, checkpointed $3, $4 errors, last: $5\n",
                        p.tablet_id, cdc::CDCTabletStateToString(p.state),
                        p.last_delivered_op_index, p.last_checkpointed_op_index, p.num_errors,
                        p.last_error.ToString());
    }
    return out;
  }

  // Writes random rows of the key-val table with keys in [0, 'key_space')
  // until StopWriter().
  void StartWriter(int key_space) {
    writer_ = thread([this, key_space] {
      Random rng(SeedRandom());
      while (!stop_writer_) {
        client::sp::shared_ptr<KuduTable> table;
        if (!client_->OpenTable(kTableName, &table).ok()) continue;
        client::sp::shared_ptr<KuduSession> session = client_->NewSession();
        session->SetTimeoutMillis(kTimeout.ToMilliseconds());
        CHECK_OK(session->SetFlushMode(KuduSession::MANUAL_FLUSH));
        for (int i = 0; i < 1 + rng.Uniform(20); i++) {
          KuduWriteOperation* op;
          bool set_val = true;
          switch (rng.Uniform(6)) {
            case 0: op = table->NewInsert(); break;
            case 1: op = table->NewInsertIgnore(); break;
            case 2: op = table->NewUpsert(); break;
            case 3: op = table->NewUpdateIgnore(); break;
            case 4: op = table->NewUpdate(); break;
            default: op = table->NewDeleteIgnore(); set_val = false; break;
          }
          CHECK_OK(op->mutable_row()->SetInt32("key", rng.Uniform(key_space)));
          if (set_val) {
            if (rng.OneIn(5)) {
              CHECK_OK(op->mutable_row()->SetNull("val"));
            } else {
              CHECK_OK(op->mutable_row()->SetInt32("val", rng.Next()));
            }
          }
          CHECK_OK(session->Apply(op));
        }
        // Rows fail (an INSERT of an existing key), and writes time out while
        // a tablet server is down.
        WARN_NOT_OK(session->Flush(), "write failed");
        num_batches_++;
      }
    });
  }

  void StopWriter() {
    stop_writer_ = true;
    if (writer_.joinable()) {
      writer_.join();
    }
    stop_writer_ = false;
  }

  void WaitForWrites(int n) {
    const int64_t target = num_batches_ + n;
    ASSERT_EVENTUALLY([&] { ASSERT_GE(num_batches_, target); });
  }

  // Moves the leadership of every tablet of the table away from its leader.
  void ChangeLeaders() {
    for (int i = 0; i < cluster_->num_tablet_servers(); i++) {
      vector<scoped_refptr<TabletReplica>> replicas;
      cluster_->mini_tablet_server(i)->server()->tablet_manager()->GetTabletReplicas(
          &replicas);
      for (const auto& r : replicas) {
        auto consensus = r->shared_consensus();
        if (r->tablet_metadata()->table_name() == kTableName && consensus &&
            consensus->role() == RaftPeerPB::LEADER) {
          consensus::LeaderStepDownResponsePB resp;
          WARN_NOT_OK(consensus->StepDown(&resp), "step-down failed");
        }
      }
    }
  }

  unique_ptr<CDCClient> cdc_client_;
  unique_ptr<CDCConsumer> consumer_;
  unique_ptr<CDCMirror> mirror_;
  // If set, called with each batch before the mirror applies it, and after the
  // mirror applied the drop of a tablet (on the poller's thread).
  std::function<void(const CDCRecordBatch&)> batch_hook_;
  std::function<void(const CDCTabletProgress&)> drop_hook_;
  string stream_id_;
  // Whether every value of a record must be decoded.
  bool check_decoded_ = true;
  // Whether a dropped tablet whose changes were lost is applied rather than
  // an error, and the number of those the consumer delivered.
  bool allow_tail_lost_ = false;
  atomic<int> num_tail_lost_drops_{0};
  // See CDCConsumer::Options::fail_on_tail_lost.
  bool fail_on_tail_lost_ = false;

  thread writer_;
  atomic<bool> stop_writer_{false};
  atomic<int64_t> num_batches_{0};

  std::mutex lock_;
  vector<string> errors_;
};

// The consumer's copy equals the table after leader changes, a tablet server
// restart and consumer restarts, for each record type and start mode, with
// failing and IGNORE operations in the mix.
class CDCConsumerFailuresITest
    : public CDCConsumerITest,
      public ::testing::WithParamInterface<
          std::tuple<CDCStreamConfigPB::RecordType, CDCConsumer::StartMode>> {
};

INSTANTIATE_TEST_SUITE_P(
    Params, CDCConsumerFailuresITest,
    ::testing::Combine(::testing::Values(CDCStreamConfigPB::CHANGE, CDCStreamConfigPB::FULL),
                       ::testing::Values(CDCConsumer::kSnapshot, CDCConsumer::kEarliest)));

TEST_P(CDCConsumerFailuresITest, CopyEqualsTable) {
  const auto [record_type, start_mode] = GetParam();
  NO_FATALS(StartClusterAndCreateTable(KeyValSchema(), /*num_ranges=*/3));
  // Rows for the snapshot, or for the start of the WAL.
  StartWriter(3 * kRangeWidth);
  NO_FATALS(WaitForWrites(20));
  NO_FATALS(CreateStream(record_type, start_mode == CDCConsumer::kSnapshot
                                          ? CDCStreamConfigPB::INITIAL_AND_CONTINUE
                                          : CDCStreamConfigPB::NEVER));
  // With kEarliest, the consumer reads the WAL from the table's first op,
  // which is still there.
  NO_FATALS(StartConsumer(start_mode));
  NO_FATALS(WaitForWrites(20));
  NO_FATALS(ChangeLeaders());
  NO_FATALS(WaitForWrites(20));
  NO_FATALS(RestartConsumer(start_mode));
  NO_FATALS(WaitForWrites(20));

  LOG(INFO) << "restarting tablet server 1";
  cluster_->mini_tablet_server(1)->Shutdown();
  NO_FATALS(WaitForWrites(10));
  ASSERT_OK(cluster_->mini_tablet_server(1)->Restart());
  NO_FATALS(WaitForWrites(20));
  NO_FATALS(ChangeLeaders());
  NO_FATALS(RestartConsumer(start_mode));
  NO_FATALS(WaitForWrites(20));
  StopWriter();
  NO_FATALS(CheckCopy());
}

// Every column type, with edge values and NULLs, in the snapshot and in the
// stream: the consumer's copy has the bytes the table has.
class CDCConsumerAllTypesITest
    : public CDCConsumerITest,
      public ::testing::WithParamInterface<CDCStreamConfigPB::RecordType> {
};

INSTANTIATE_TEST_SUITE_P(RecordTypes, CDCConsumerAllTypesITest,
                         ::testing::Values(CDCStreamConfigPB::CHANGE, CDCStreamConfigPB::FULL));

TEST_P(CDCConsumerAllTypesITest, AllColumnTypes) {
  KuduSchema schema;
  KuduSchemaBuilder b;
  b.AddColumn("key")->Type(KuduColumnSchema::INT32)->NotNull()->PrimaryKey();
  b.AddColumn("b")->Type(KuduColumnSchema::BOOL);
  b.AddColumn("i8")->Type(KuduColumnSchema::INT8);
  b.AddColumn("i16")->Type(KuduColumnSchema::INT16);
  b.AddColumn("i32")->Type(KuduColumnSchema::INT32);
  b.AddColumn("i64")->Type(KuduColumnSchema::INT64);
  b.AddColumn("ts")->Type(KuduColumnSchema::UNIXTIME_MICROS);
  b.AddColumn("dt")->Type(KuduColumnSchema::DATE);
  b.AddColumn("f")->Type(KuduColumnSchema::FLOAT);
  b.AddColumn("d")->Type(KuduColumnSchema::DOUBLE);
  b.AddColumn("dec32")->Type(KuduColumnSchema::DECIMAL)->Precision(9)->Scale(3);
  b.AddColumn("dec64")->Type(KuduColumnSchema::DECIMAL)->Precision(18)->Scale(0);
  b.AddColumn("dec128")->Type(KuduColumnSchema::DECIMAL)->Precision(38)->Scale(38);
  b.AddColumn("s")->Type(KuduColumnSchema::STRING);
  b.AddColumn("vc")->Type(KuduColumnSchema::VARCHAR)->Length(5);
  b.AddColumn("bin")->Type(KuduColumnSchema::BINARY);
  // A column with a default that the writes leave unset.
  b.AddColumn("def")->Type(KuduColumnSchema::INT64)->NotNull()
      ->Default(KuduValue::FromInt(-42));
  ASSERT_OK(b.Build(&schema));
  NO_FATALS(StartClusterAndCreateTable(schema, /*num_ranges=*/1));

  // Sets the columns of 'row' to the 'n'th set of edge values. Set 0 is NULL.
  const auto set_values = [](int n, KuduPartialRow* row) {
    if (n == 0) {
      for (const char* c : { "b", "i8", "i16", "i32", "i64", "ts", "dt", "f", "d", "dec32",
                             "dec64", "dec128", "s", "vc", "bin" }) {
        CHECK_OK(row->SetNull(c));
      }
      return;
    }
    const bool lo = n % 2 == 1;
    // The largest unscaled value of a DECIMAL(38, s): 10^38 - 1.
    const int128_t max38 = kMaxUnscaledDecimal128;
    CHECK_OK(row->SetBool("b", lo));
    CHECK_OK(row->SetInt8("i8", lo ? std::numeric_limits<int8_t>::min()
                                   : std::numeric_limits<int8_t>::max()));
    CHECK_OK(row->SetInt16("i16", lo ? std::numeric_limits<int16_t>::min()
                                     : std::numeric_limits<int16_t>::max()));
    CHECK_OK(row->SetInt32("i32", lo ? std::numeric_limits<int32_t>::min()
                                     : std::numeric_limits<int32_t>::max()));
    CHECK_OK(row->SetInt64("i64", lo ? std::numeric_limits<int64_t>::min()
                                     : std::numeric_limits<int64_t>::max()));
    CHECK_OK(row->SetUnixTimeMicros("ts", lo ? std::numeric_limits<int64_t>::min() : n));
    // The bounds of Kudu's DATE range.
    CHECK_OK(row->SetDate("dt", lo ? -719162 : 2932896));
    CHECK_OK(row->SetFloat("f", lo ? -std::numeric_limits<float>::infinity()
                                   : std::numeric_limits<float>::denorm_min()));
    CHECK_OK(row->SetDouble("d", lo ? std::numeric_limits<double>::lowest() : -0.0));
    CHECK_OK(row->SetUnscaledDecimal("dec32", lo ? -999999999 : 999999999));
    CHECK_OK(row->SetUnscaledDecimal("dec64", lo ? -999999999999999999LL
                                                 : 999999999999999999LL));
    CHECK_OK(row->SetUnscaledDecimal("dec128", lo ? -max38 : max38));
    // A large cell, below --max_cell_size_bytes.
    CHECK_OK(row->SetStringCopy("s", lo ? string() : string(60000, 'x')));
    CHECK_OK(row->SetVarchar("vc", lo ? string() : string("abcde")));
    CHECK_OK(row->SetBinaryCopy("bin", lo ? string("\0\1\0", 3) : string(256, '\xff')));
  };
  const auto write = [&](bool insert, int first, int count, int values) {
    client::sp::shared_ptr<KuduTable> table;
    ASSERT_OK(client_->OpenTable(kTableName, &table));
    client::sp::shared_ptr<KuduSession> session = client_->NewSession();
    ASSERT_OK(session->SetFlushMode(KuduSession::MANUAL_FLUSH));
    for (int k = first; k < first + count; k++) {
      KuduWriteOperation* op =
          insert ? static_cast<KuduWriteOperation*>(table->NewInsert()) : table->NewUpdate();
      ASSERT_OK(op->mutable_row()->SetInt32("key", k));
      set_values((k + values) % 3, op->mutable_row());
      ASSERT_OK(session->Apply(op));
    }
    ASSERT_OK(session->Flush());
  };

  NO_FATALS(write(/*insert=*/true, 0, 6, 0));
  NO_FATALS(CreateStream(GetParam(), CDCStreamConfigPB::INITIAL_AND_CONTINUE));
  NO_FATALS(StartConsumer(CDCConsumer::kSnapshot));
  NO_FATALS(write(/*insert=*/true, 6, 6, 0));
  NO_FATALS(write(/*insert=*/false, 0, 12, 1));
  NO_FATALS(CheckCopy());
  NO_FATALS(write(/*insert=*/false, 0, 12, 2));
  {
    client::sp::shared_ptr<KuduTable> table;
    ASSERT_OK(client_->OpenTable(kTableName, &table));
    client::sp::shared_ptr<KuduSession> session = client_->NewSession();
    ASSERT_OK(session->SetFlushMode(KuduSession::MANUAL_FLUSH));
    for (int k = 0; k < 12; k += 3) {
      KuduWriteOperation* op = table->NewDelete();
      ASSERT_OK(op->mutable_row()->SetInt32("key", k));
      ASSERT_OK(session->Apply(op));
    }
    ASSERT_OK(session->Flush());
  }
  NO_FATALS(CheckCopy());
  if (GetParam() == CDCStreamConfigPB::FULL) {
    EXPECT_GT(mirror_->num_before_images_checked(), 0);
  }
}

// Array columns, NULL, empty, with NULL elements and with values, in the
// snapshot and in the stream: the consumer's copy has the arrays the table has.
TEST_P(CDCConsumerAllTypesITest, ArrayColumns) {
  const auto add_array = [](KuduSchemaBuilder* b, const string& name,
                            KuduColumnSchema::DataType elem_type) {
    return b->AddColumn(name)->NestedType(KuduColumnSchema::KuduNestedTypeDescriptor(
        KuduColumnSchema::KuduArrayTypeDescriptor(elem_type)));
  };
  KuduSchema schema;
  KuduSchemaBuilder b;
  b.AddColumn("key")->Type(KuduColumnSchema::INT32)->NotNull()->PrimaryKey();
  add_array(&b, "a_b", KuduColumnSchema::BOOL);
  add_array(&b, "a_i32", KuduColumnSchema::INT32);
  add_array(&b, "a_i64", KuduColumnSchema::INT64);
  add_array(&b, "a_d", KuduColumnSchema::DOUBLE);
  add_array(&b, "a_dec", KuduColumnSchema::DECIMAL)->Precision(18)->Scale(2);
  add_array(&b, "a_s", KuduColumnSchema::STRING);
  add_array(&b, "a_bin", KuduColumnSchema::BINARY);
  ASSERT_OK(b.Build(&schema));
  NO_FATALS(StartClusterAndCreateTable(schema, /*num_ranges=*/1));

  // Sets the columns of 'row' to the 'n'th set of arrays: NULL, empty, with
  // NULL elements, or with values.
  const auto set_values = [](int n, KuduPartialRow* row) {
    static const char* const kColumns[] = { "a_b", "a_i32", "a_i64", "a_d", "a_dec", "a_s",
                                            "a_bin" };
    switch (n) {
      case 0:
        for (const char* c : kColumns) {
          CHECK_OK(row->SetNull(c));
        }
        return;
      case 1:
        CHECK_OK(row->SetArrayBool("a_b", {}, {}));
        CHECK_OK(row->SetArrayInt32("a_i32", {}, {}));
        CHECK_OK(row->SetArrayInt64("a_i64", {}, {}));
        CHECK_OK(row->SetArrayDouble("a_d", {}, {}));
        CHECK_OK(row->SetArrayUnscaledDecimal("a_dec", vector<int64_t>(), {}));
        CHECK_OK(row->SetArrayString("a_s", {}, {}));
        CHECK_OK(row->SetArrayBinary("a_bin", {}, {}));
        return;
      case 2: {
        const vector<bool> validity = { false, true, false };
        CHECK_OK(row->SetArrayBool("a_b", { false, true, false }, validity));
        CHECK_OK(row->SetArrayInt32("a_i32", { 0, -7, 0 }, validity));
        CHECK_OK(row->SetArrayInt64("a_i64", { 0, std::numeric_limits<int64_t>::min(), 0 },
                                    validity));
        CHECK_OK(row->SetArrayDouble("a_d", { 0, -0.0, 0 }, validity));
        CHECK_OK(row->SetArrayUnscaledDecimal("a_dec", vector<int64_t>{ 0, -12345, 0 },
                                              validity));
        CHECK_OK(row->SetArrayString("a_s", { Slice(), Slice("x"), Slice() }, validity));
        CHECK_OK(row->SetArrayBinary("a_bin", { Slice(), Slice("\0\1", 2), Slice() },
                                     validity));
        return;
      }
      default: {
        static const string kBig(4096, 'y');
        CHECK_OK(row->SetArrayBool("a_b", { true, false }, {}));
        CHECK_OK(row->SetArrayInt32("a_i32", { std::numeric_limits<int32_t>::max(), 1, 2 },
                                    {}));
        CHECK_OK(row->SetArrayInt64("a_i64", { std::numeric_limits<int64_t>::max() }, {}));
        CHECK_OK(row->SetArrayDouble("a_d", { std::numeric_limits<double>::lowest(), 1.5 },
                                     {}));
        CHECK_OK(row->SetArrayUnscaledDecimal(
            "a_dec", vector<int64_t>{ 999999999999999999LL, -999999999999999999LL },
            { true, true }));
        CHECK_OK(row->SetArrayString("a_s", { Slice(""), Slice(kBig), Slice("z") }, {}));
        CHECK_OK(row->SetArrayBinary("a_bin", { Slice("\xff", 1) }, {}));
        return;
      }
    }
  };
  const auto write = [&](bool insert, int first, int count, int values) {
    client::sp::shared_ptr<KuduTable> table;
    ASSERT_OK(client_->OpenTable(kTableName, &table));
    client::sp::shared_ptr<KuduSession> session = client_->NewSession();
    ASSERT_OK(session->SetFlushMode(KuduSession::MANUAL_FLUSH));
    for (int k = first; k < first + count; k++) {
      KuduWriteOperation* op =
          insert ? static_cast<KuduWriteOperation*>(table->NewInsert()) : table->NewUpdate();
      ASSERT_OK(op->mutable_row()->SetInt32("key", k));
      set_values((k + values) % 4, op->mutable_row());
      ASSERT_OK(session->Apply(op));
    }
    ASSERT_OK(session->Flush());
  };

  NO_FATALS(write(/*insert=*/true, 0, 8, 0));
  NO_FATALS(CreateStream(GetParam(), CDCStreamConfigPB::INITIAL_AND_CONTINUE));
  NO_FATALS(StartConsumer(CDCConsumer::kSnapshot));
  NO_FATALS(write(/*insert=*/true, 8, 8, 0));
  NO_FATALS(write(/*insert=*/false, 0, 16, 1));
  NO_FATALS(CheckCopy());
  // The before-images of these updates come from rowsets that were flushed.
  for (int i = 0; i < cluster_->num_tablet_servers(); i++) {
    vector<scoped_refptr<TabletReplica>> replicas;
    cluster_->mini_tablet_server(i)->server()->tablet_manager()->GetTabletReplicas(&replicas);
    for (const auto& r : replicas) {
      ASSERT_OK(r->tablet()->Flush());
    }
  }
  NO_FATALS(write(/*insert=*/false, 0, 16, 2));
  {
    client::sp::shared_ptr<KuduTable> table;
    ASSERT_OK(client_->OpenTable(kTableName, &table));
    client::sp::shared_ptr<KuduSession> session = client_->NewSession();
    ASSERT_OK(session->SetFlushMode(KuduSession::MANUAL_FLUSH));
    for (int k = 0; k < 16; k += 3) {
      KuduWriteOperation* op = table->NewDelete();
      ASSERT_OK(op->mutable_row()->SetInt32("key", k));
      ASSERT_OK(session->Apply(op));
    }
    ASSERT_OK(session->Flush());
  }
  NO_FATALS(CheckCopy());
  if (GetParam() == CDCStreamConfigPB::FULL) {
    EXPECT_GT(mirror_->num_before_images_checked(), 0);
  }
}

// The kinds of schema change of CDCConsumerSchemaITest.
enum class AlterKind {
  kAddNullable,
  kAddWithDefault,
  kDrop,
  kRename,
  kDropAndAddAgain,
  kChangeDefault,
};

const char* AlterKindToString(AlterKind k) {
  switch (k) {
    case AlterKind::kAddNullable: return "AddNullable";
    case AlterKind::kAddWithDefault: return "AddWithDefault";
    case AlterKind::kDrop: return "Drop";
    case AlterKind::kRename: return "Rename";
    case AlterKind::kDropAndAddAgain: return "DropAndAddAgain";
    case AlterKind::kChangeDefault: return "ChangeDefault";
  }
  return "?";
}

// A schema change of a column 'c' while the table is written and consumed:
// the consumer's copy equals the table, with the values of the rows written
// before, during and after the change.
class CDCConsumerSchemaITest
    : public CDCConsumerITest,
      public ::testing::WithParamInterface<
          std::tuple<AlterKind, CDCStreamConfigPB::RecordType, int>> {
 protected:
  // Writes rows until StopWriter(): inserts of new keys, and updates and
  // deletes of the written keys, setting 'c' (by its current name) if the
  // table has it.
  void StartSchemaWriter() {
    writer_ = thread([this] {
      Random rng(SeedRandom());
      int next_key = 0;
      while (!stop_writer_) {
        client::sp::shared_ptr<KuduTable> table;
        if (!client_->OpenTable(kTableName, &table).ok()) continue;
        string c;
        for (int i = 0; i < table->schema().num_columns(); i++) {
          const string name = table->schema().Column(i).name();
          if (name[0] == 'c') c = name;
        }
        client::sp::shared_ptr<KuduSession> session = client_->NewSession();
        session->SetTimeoutMillis(kTimeout.ToMilliseconds());
        CHECK_OK(session->SetFlushMode(KuduSession::MANUAL_FLUSH));
        for (int i = 0; i < 10; i++) {
          KuduWriteOperation* op;
          int key;
          const int kind = next_key == 0 ? 0 : rng.Uniform(4);
          if (kind < 2) {
            op = table->NewInsert();
            key = next_key++ % (num_ranges_ * kRangeWidth);
          } else if (kind == 2) {
            op = table->NewUpdate();
            key = rng.Uniform(next_key) % (num_ranges_ * kRangeWidth);
          } else {
            op = table->NewDeleteIgnore();
            key = rng.Uniform(next_key) % (num_ranges_ * kRangeWidth);
          }
          CHECK_OK(op->mutable_row()->SetInt32("key", key));
          if (kind < 3) {
            CHECK_OK(op->mutable_row()->SetInt32("val", rng.Next()));
            // Leave 'c' unset in some inserts, so they get its default.
            if (!c.empty() && !rng.OneIn(3)) {
              CHECK_OK(op->mutable_row()->SetInt32(c, rng.Next()));
            }
          }
          CHECK_OK(session->Apply(op));
        }
        // Writes with the old schema fail during the change.
        WARN_NOT_OK(session->Flush(), "write failed");
        num_batches_++;
      }
    });
  }

  int num_ranges_ = 1;
};

INSTANTIATE_TEST_SUITE_P(
    Params, CDCConsumerSchemaITest,
    ::testing::Combine(::testing::Values(AlterKind::kAddNullable, AlterKind::kAddWithDefault,
                                         AlterKind::kDrop, AlterKind::kRename,
                                         AlterKind::kDropAndAddAgain,
                                         AlterKind::kChangeDefault),
                       ::testing::Values(CDCStreamConfigPB::CHANGE, CDCStreamConfigPB::FULL),
                       ::testing::Values(1, 3)),
    [](const ::testing::TestParamInfo<CDCConsumerSchemaITest::ParamType>& info) {
      return Substitute("$0_$1_$2Tablets", AlterKindToString(std::get<0>(info.param)),
                        CDCStreamConfigPB::RecordType_Name(std::get<1>(info.param)),
                        std::get<2>(info.param));
    });

TEST_P(CDCConsumerSchemaITest, CopyEqualsTableAcrossAlter) {
  const auto [kind, record_type, num_ranges] = GetParam();
  num_ranges_ = num_ranges;
  // The image of a FULL record can have a column that was added after the
  // consumer learned the table's schema, whose value is then delivered raw
  // (see CDCDecodedColumn::decode_ok).
  check_decoded_ = record_type != CDCStreamConfigPB::FULL;
  KuduSchema schema;
  KuduSchemaBuilder b;
  b.AddColumn("key")->Type(KuduColumnSchema::INT32)->NotNull()->PrimaryKey();
  b.AddColumn("val")->Type(KuduColumnSchema::INT32);
  const bool has_c = kind != AlterKind::kAddNullable && kind != AlterKind::kAddWithDefault;
  if (has_c) {
    b.AddColumn("c")->Type(KuduColumnSchema::INT32)->Default(KuduValue::FromInt(7));
  }
  ASSERT_OK(b.Build(&schema));
  NO_FATALS(StartClusterAndCreateTable(schema, num_ranges));
  NO_FATALS(CreateStream(record_type, CDCStreamConfigPB::NEVER));
  NO_FATALS(StartConsumer(CDCConsumer::kEarliest));
  StartSchemaWriter();
  NO_FATALS(WaitForWrites(10));

  unique_ptr<KuduTableAlterer> alterer(client_->NewTableAlterer(kTableName));
  switch (kind) {
    case AlterKind::kAddNullable:
      alterer->AddColumn("c")->Type(KuduColumnSchema::INT32);
      break;
    case AlterKind::kAddWithDefault:
      alterer->AddColumn("c")->Type(KuduColumnSchema::INT32)->NotNull()
          ->Default(KuduValue::FromInt(99));
      break;
    case AlterKind::kDrop:
    case AlterKind::kDropAndAddAgain:
      alterer->DropColumn("c");
      break;
    case AlterKind::kRename:
      alterer->AlterColumn("c")->RenameTo("c2");
      break;
    case AlterKind::kChangeDefault:
      alterer->AlterColumn("c")->Default(KuduValue::FromInt(8));
      break;
  }
  ASSERT_OK(alterer->Alter());
  NO_FATALS(WaitForWrites(10));
  if (kind == AlterKind::kDropAndAddAgain) {
    // A new column with the same name.
    unique_ptr<KuduTableAlterer> again(client_->NewTableAlterer(kTableName));
    again->AddColumn("c")->Type(KuduColumnSchema::INT32)->Default(KuduValue::FromInt(5));
    ASSERT_OK(again->Alter());
    NO_FATALS(WaitForWrites(10));
  }
  StopWriter();
  NO_FATALS(CheckCopy());
}

string SecondRangeTablet(CDCClient* client);

// Range partitions that are added, dropped with their rows, and added again,
// for each start mode, with a consumer that runs throughout or that is
// stopped while the partitions change.
class CDCConsumerPartitionITest
    : public CDCConsumerITest,
      public ::testing::WithParamInterface<std::tuple<CDCConsumer::StartMode, bool>> {
 protected:
  void AlterRange(bool add, int lower) {
    client::sp::shared_ptr<KuduTable> table;
    ASSERT_OK(client_->OpenTable(kTableName, &table));
    unique_ptr<KuduTableAlterer> alterer(client_->NewTableAlterer(kTableName));
    unique_ptr<KuduPartialRow> lb(table->schema().NewRow());
    unique_ptr<KuduPartialRow> ub(table->schema().NewRow());
    ASSERT_OK(lb->SetInt32("key", lower));
    ASSERT_OK(ub->SetInt32("key", lower + kRangeWidth));
    if (add) {
      alterer->AddRangePartition(lb.release(), ub.release());
    } else {
      alterer->DropRangePartition(lb.release(), ub.release());
    }
    ASSERT_OK(alterer->Alter());
  }

  // A range partition [lower, upper) to add or drop with AlterRanges().
  struct RangeStep {
    bool add;
    int lower;
    int upper;
  };

  // Adds and drops the range partitions 'steps' in one AlterTable.
  void AlterRanges(const vector<RangeStep>& steps) {
    client::sp::shared_ptr<KuduTable> table;
    ASSERT_OK(client_->OpenTable(kTableName, &table));
    unique_ptr<KuduTableAlterer> alterer(client_->NewTableAlterer(kTableName));
    for (const auto& step : steps) {
      unique_ptr<KuduPartialRow> lb(table->schema().NewRow());
      unique_ptr<KuduPartialRow> ub(table->schema().NewRow());
      ASSERT_OK(lb->SetInt32("key", step.lower));
      ASSERT_OK(ub->SetInt32("key", step.upper));
      if (step.add) {
        alterer->AddRangePartition(lb.release(), ub.release());
      } else {
        alterer->DropRangePartition(lb.release(), ub.release());
      }
    }
    ASSERT_OK(alterer->Alter());
  }

  // Whether no tablet server has a replica of 'tablet_id'.
  bool HasNoReplicas(const string& tablet_id) {
    for (int i = 0; i < cluster_->num_tablet_servers(); i++) {
      scoped_refptr<TabletReplica> replica;
      if (cluster_->mini_tablet_server(i)->server()->tablet_manager()->LookupTablet(
              tablet_id, &replica)) {
        return false;
      }
    }
    return true;
  }

  // Drops the range partition [kRangeWidth, 2 * kRangeWidth), whose tablet
  // 't1' the consumer has not read all changes of, and waits until the master
  // deleted t1 (see --cdc_dropped_tablet_retention_secs) and marked the
  // stream's row for it tail-lost. Then adds the range again, sets 't2' to the
  // new tablet, and writes some of the same keys.
  void LoseTailOfDroppedRange(const string& t1, string* t2) {
    // The consumer gets none of these.
    NO_FATALS(Upsert(kRangeWidth, 10));
    NO_FATALS(AlterRange(/*add=*/false, kRangeWidth));
    ASSERT_EVENTUALLY([&] {
      cdc::CDCStreamInfo info;
      ASSERT_OK(cdc_client_->GetStreamInfo(stream_id_, &info));
      const auto* d = FindOrNull(info.dropped_tablets, t1);
      ASSERT_NE(nullptr, d);
      ASSERT_EQ(master::CDCStreamDroppedTabletPB::TAIL_LOST, d->state());
      ASSERT_TRUE(HasNoReplicas(t1));
    });
    NO_FATALS(AlterRange(/*add=*/true, kRangeWidth));
    *t2 = SecondRangeTablet(cdc_client_.get());
    NO_FATALS(Upsert(kRangeWidth + 5, 10));
  }

  // Waits until the poller of 'tablet_id' waits for exactly 'predecessors',
  // as the master lists them.
  void WaitUntilWaitingFor(const string& tablet_id, const std::set<string>& predecessors) {
    ASSERT_EVENTUALLY([&] {
      cdc::CDCStreamInfo info;
      ASSERT_OK(cdc_client_->GetStreamInfo(stream_id_, &info));
      const auto* listed = FindOrNull(info.tablet_predecessors, tablet_id);
      ASSERT_NE(nullptr, listed) << tablet_id;
      ASSERT_EQ(predecessors, std::set<string>(listed->begin(), listed->end())) << tablet_id;
      vector<CDCTabletProgress> progress;
      consumer_->GetProgress(&progress);
      const auto it = std::find_if(progress.begin(), progress.end(),
                                   [&](const CDCTabletProgress& p) {
                                     return p.tablet_id == tablet_id;
                                   });
      ASSERT_TRUE(it != progress.end()) << tablet_id << ProgressToString();
      ASSERT_EQ(CDCTabletState::kWaiting, it->state) << tablet_id << ProgressToString();
      ASSERT_EQ(predecessors, std::set<string>(it->waiting_for.begin(), it->waiting_for.end()))
          << tablet_id;
    });
  }

  void Upsert(int first, int count) {
    client::sp::shared_ptr<KuduTable> table;
    ASSERT_OK(client_->OpenTable(kTableName, &table));
    client::sp::shared_ptr<KuduSession> session = client_->NewSession();
    ASSERT_OK(session->SetFlushMode(KuduSession::MANUAL_FLUSH));
    for (int k = first; k < first + count; k++) {
      KuduWriteOperation* op = table->NewUpsert();
      ASSERT_OK(op->mutable_row()->SetInt32("key", k));
      ASSERT_OK(op->mutable_row()->SetInt32("val", k + num_batches_));
      ASSERT_OK(session->Apply(op));
    }
    ASSERT_OK(session->Flush());
    num_batches_++;
  }
};

INSTANTIATE_TEST_SUITE_P(
    Params, CDCConsumerPartitionITest,
    ::testing::Combine(::testing::Values(CDCConsumer::kNow, CDCConsumer::kEarliest,
                                         CDCConsumer::kSnapshot),
                       ::testing::Bool()));

TEST_P(CDCConsumerPartitionITest, CopyEqualsTableAcrossRangeChanges) {
  const auto [start_mode, restart] = GetParam();
  NO_FATALS(StartClusterAndCreateTable(KeyValSchema(), /*num_ranges=*/1));
  NO_FATALS(CreateStream(CDCStreamConfigPB::CHANGE,
                         start_mode == CDCConsumer::kSnapshot
                             ? CDCStreamConfigPB::INITIAL_AND_CONTINUE
                             : CDCStreamConfigPB::NEVER));
  NO_FATALS(StartConsumer(start_mode));
  NO_FATALS(Upsert(0, 10));
  NO_FATALS(CheckCopy());
  if (restart) {
    // A kNow consumer that finds no durable checkpoint starts at the tail, so
    // wait until the master has the checkpoints (Flush() does not).
    ASSERT_EVENTUALLY([&] {
      ASSERT_OK(consumer_->Flush());
      vector<CDCTabletProgress> progress;
      consumer_->GetProgress(&progress);
      cdc::CDCStreamInfo info;
      ASSERT_OK(cdc_client_->GetStreamInfo(stream_id_, &info));
      for (const auto& p : progress) {
        ASSERT_GE(FindWithDefault(info.tablet_checkpoints, p.tablet_id, -1),
                  p.last_checkpointed_op_index) << p.tablet_id;
      }
    });
    consumer_->Stop();
    consumer_.reset();
  }
  NO_FATALS(AlterRange(/*add=*/true, kRangeWidth));
  NO_FATALS(Upsert(kRangeWidth, 10));
  NO_FATALS(AlterRange(/*add=*/false, kRangeWidth));
  NO_FATALS(AlterRange(/*add=*/true, kRangeWidth));
  NO_FATALS(Upsert(kRangeWidth + 5, 10));
  NO_FATALS(Upsert(0, 5));
  if (restart) {
    NO_FATALS(StartConsumer(start_mode));
  }
  NO_FATALS(CheckCopy());
}

// Records the order in which a consumer delivered the batches and drops of
// the tablets, for the tests of the delivery order across a drop and re-add of
// a range partition.
class DeliveryLog {
 public:
  void Batch(const string& tablet_id) {
    std::lock_guard<std::mutex> l(lock_);
    if (first_batch_.emplace(tablet_id, events_).second) {
      events_++;
    }
  }
  void Drop(const string& tablet_id) {
    std::lock_guard<std::mutex> l(lock_);
    drops_[tablet_id] = events_++;
  }
  // Whether 'tablet_id' delivered a batch.
  bool HasBatch(const string& tablet_id) const {
    std::lock_guard<std::mutex> l(lock_);
    return ContainsKey(first_batch_, tablet_id);
  }
  // Checks that the first batch of 'tablet_id' came after the last delivered
  // drop of 'predecessor_id'.
  void CheckAfterDrop(const string& tablet_id, const string& predecessor_id) const {
    std::lock_guard<std::mutex> l(lock_);
    const int* batch = FindOrNull(first_batch_, tablet_id);
    const int* drop = FindOrNull(drops_, predecessor_id);
    ASSERT_NE(nullptr, batch) << tablet_id;
    ASSERT_NE(nullptr, drop) << predecessor_id;
    EXPECT_GT(*batch, *drop) << Substitute("tablet $0 delivered before the drop of $1",
                                           tablet_id, predecessor_id);
  }

 private:
  mutable std::mutex lock_;
  int events_ = 0;
  std::map<string, int> first_batch_;
  std::map<string, int> drops_;
};

// The tablet of the range partition [kRangeWidth, 2 * kRangeWidth) of the
// table created with two ranges: the second in partition key order. Waits
// while the master answers that a tablet is not running yet, as it does right
// after a partition was added.
string SecondRangeTablet(CDCClient* client) {
  cdc::CDCTableMetadata md;
  CHECK_OK(client->GetTableMetadata(kTableName, /*by_id=*/false, &md));
  vector<cdc::CDCTabletInfo> tablets;
  const MonoTime deadline = MonoTime::Now() + kTimeout;
  Status s;
  while (true) {
    s = client->GetTabletLocations(md.table_id, &tablets);
    if (!s.IsServiceUnavailable() || MonoTime::Now() > deadline) {
      break;
    }
    SleepFor(MonoDelta::FromMilliseconds(50));
  }
  CHECK_OK(s);
  CHECK_EQ(2, tablets.size());
  return tablets[1].tablet_id;
}

// The ids of the tablets of the table. Waits while the master answers that a
// tablet is not running yet, as it does right after a partition was added.
std::set<string> TabletIdSet(CDCClient* client) {
  cdc::CDCTableMetadata md;
  CHECK_OK(client->GetTableMetadata(kTableName, /*by_id=*/false, &md));
  vector<cdc::CDCTabletInfo> tablets;
  const MonoTime deadline = MonoTime::Now() + kTimeout;
  Status s;
  while (true) {
    s = client->GetTabletLocations(md.table_id, &tablets);
    if (!s.IsServiceUnavailable() || MonoTime::Now() > deadline) {
      break;
    }
    SleepFor(MonoDelta::FromMilliseconds(50));
  }
  CHECK_OK(s);
  std::set<string> ids;
  for (const auto& t : tablets) {
    ids.insert(t.tablet_id);
  }
  return ids;
}

// The elements of 'a' that are not in 'b'.
std::set<string> Minus(const std::set<string>& a, const std::set<string>& b) {
  std::set<string> out;
  std::set_difference(a.begin(), a.end(), b.begin(), b.end(), std::inserter(out, out.end()));
  return out;
}

// A range partition dropped and added again twice, while the consumer has
// not read the changes of the first of its tablets yet, writing the same keys
// each time: each new tablet waits for the tablets of the dropped partitions
// over its keys, and delivers nothing before their changes and drops. The
// copy, which applies the records in the order they come and checks that
// order, equals the table. Without the wait, the second tablet's changes came
// before the first tablet's, and the first tablet's drop then removed them.
TEST_F(CDCConsumerPartitionITest, ReAddedRangeWaitsForDroppedTablets) {
  NO_FATALS(StartClusterAndCreateTable(KeyValSchema(), /*num_ranges=*/2));
  NO_FATALS(CreateStream(CDCStreamConfigPB::CHANGE, CDCStreamConfigPB::NEVER));
  const string t1 = SecondRangeTablet(cdc_client_.get());
  DeliveryLog log;
  // Holds the first batch of t1 until 'release'.
  CountDownLatch held(1);
  CountDownLatch release(1);
  // The hooks use the locals: stop the consumer first, also on failure.
  SCOPED_CLEANUP({
    release.CountDown();
    if (consumer_) {
      consumer_->Stop();
    }
    batch_hook_ = nullptr;
    drop_hook_ = nullptr;
  });
  batch_hook_ = [&](const CDCRecordBatch& b) {
    if (b.tablet_id == t1 && held.count() > 0) {
      held.CountDown();
      release.Wait();
    }
    if (!b.records.empty()) {
      log.Batch(b.tablet_id);
    }
  };
  drop_hook_ = [&](const CDCTabletProgress& p) { log.Drop(p.tablet_id); };
  NO_FATALS(StartConsumer(CDCConsumer::kEarliest));
  NO_FATALS(Upsert(kRangeWidth, 10));
  ASSERT_TRUE(held.WaitFor(kTimeout));

  string t2;
  string t3;
  {
    SCOPED_CLEANUP({ release.CountDown(); });
    NO_FATALS(AlterRange(/*add=*/false, kRangeWidth));
    NO_FATALS(AlterRange(/*add=*/true, kRangeWidth));
    t2 = SecondRangeTablet(cdc_client_.get());
    NO_FATALS(Upsert(kRangeWidth, 10));
    NO_FATALS(AlterRange(/*add=*/false, kRangeWidth));
    NO_FATALS(AlterRange(/*add=*/true, kRangeWidth));
    t3 = SecondRangeTablet(cdc_client_.get());
    NO_FATALS(Upsert(kRangeWidth + 5, 10));
    NO_FATALS(Upsert(0, 5));

    // t2 waits for t1, and t3 for both: they were dropped before it was
    // created.
    std::map<string, std::set<string>> waits;
    waits[t2] = { t1 };
    waits[t3] = { t1, t2 };
    ASSERT_EVENTUALLY([&] {
      vector<CDCTabletProgress> progress;
      consumer_->GetProgress(&progress);
      for (const auto& w : waits) {
        const auto it = std::find_if(progress.begin(), progress.end(),
                                     [&](const CDCTabletProgress& p) {
                                       return p.tablet_id == w.first;
                                     });
        ASSERT_TRUE(it != progress.end()) << w.first << ProgressToString();
        const CDCTabletProgress* p = &*it;
        ASSERT_EQ(CDCTabletState::kWaiting, p->state) << w.first << ProgressToString();
        ASSERT_EQ(w.second, std::set<string>(p->waiting_for.begin(), p->waiting_for.end()))
            << w.first;
      }
    });
    // Flush() skips the waiting tablets.
    ASSERT_OK(consumer_->Flush());
    EXPECT_FALSE(log.HasBatch(t2));
    EXPECT_FALSE(log.HasBatch(t3));
  }
  NO_FATALS(CheckCopy());
  NO_FATALS(log.CheckAfterDrop(t2, t1));
  NO_FATALS(log.CheckAfterDrop(t3, t1));
  NO_FATALS(log.CheckAfterDrop(t3, t2));
  // Once the drops are recorded, the master lists no predecessors.
  ASSERT_EVENTUALLY([&] {
    cdc::CDCStreamInfo info;
    ASSERT_OK(cdc_client_->GetStreamInfo(stream_id_, &info));
    ASSERT_TRUE(info.tablet_predecessors.empty());
  });
}

// A consumer stopped after it delivered the drop of a tablet, before it
// acknowledged it, delivers the tablet's drop again after a restart: the
// tablet that added the range again waits for it again, since the master
// keeps its predecessors durably until the drop is recorded.
TEST_F(CDCConsumerPartitionITest, ReAddedRangeWaitsAcrossConsumerRestart) {
  NO_FATALS(StartClusterAndCreateTable(KeyValSchema(), /*num_ranges=*/2));
  NO_FATALS(CreateStream(CDCStreamConfigPB::CHANGE, CDCStreamConfigPB::NEVER));
  const string t1 = SecondRangeTablet(cdc_client_.get());
  DeliveryLog log;
  CountDownLatch dropped(1);
  // Holds the first batch of t1 until 'release'.
  CountDownLatch held(1);
  CountDownLatch release(1);
  // The hooks use the locals: stop the consumer first, also on failure.
  SCOPED_CLEANUP({
    release.CountDown();
    if (consumer_) {
      consumer_->Stop();
    }
    batch_hook_ = nullptr;
    drop_hook_ = nullptr;
  });
  batch_hook_ = [&](const CDCRecordBatch& b) {
    if (b.tablet_id == t1 && held.count() > 0) {
      held.CountDown();
      release.Wait();
    }
    if (!b.records.empty()) {
      log.Batch(b.tablet_id);
    }
  };
  drop_hook_ = [&](const CDCTabletProgress& p) {
    log.Drop(p.tablet_id);
    if (p.tablet_id == t1 && dropped.count() > 0) {
      // Stops the consumer before the poller acknowledges the drop.
      consumer_->Stop();
      dropped.CountDown();
    }
  };
  NO_FATALS(StartConsumer(CDCConsumer::kEarliest));
  NO_FATALS(Upsert(kRangeWidth, 10));
  ASSERT_TRUE(held.WaitFor(kTimeout));
  string t2;
  {
    SCOPED_CLEANUP({ release.CountDown(); });
    NO_FATALS(AlterRange(/*add=*/false, kRangeWidth));
    NO_FATALS(AlterRange(/*add=*/true, kRangeWidth));
    t2 = SecondRangeTablet(cdc_client_.get());
    NO_FATALS(Upsert(kRangeWidth, 10));
  }
  ASSERT_TRUE(dropped.WaitFor(kTimeout));
  consumer_->Stop();
  EXPECT_FALSE(log.HasBatch(t2));
  {
    // The drop was not acknowledged: t1 is kept, and t2 waits for it.
    cdc::CDCStreamInfo info;
    ASSERT_OK(cdc_client_->GetStreamInfo(stream_id_, &info));
    const auto* d = FindOrNull(info.dropped_tablets, t1);
    ASSERT_NE(nullptr, d);
    EXPECT_EQ(master::CDCStreamDroppedTabletPB::RETAINED, d->state());
    const auto* predecessors = FindOrNull(info.tablet_predecessors, t2);
    ASSERT_NE(nullptr, predecessors);
    EXPECT_EQ(vector<string>{ t1 }, *predecessors);
  }
  consumer_.reset();
  NO_FATALS(StartConsumer(CDCConsumer::kEarliest));
  NO_FATALS(Upsert(0, 5));
  NO_FATALS(CheckCopy());
  // The drop of t1 was delivered again before t2's changes.
  NO_FATALS(log.CheckAfterDrop(t2, t1));
}

// A consumer that did not read all changes of a dropped tablet before the
// master deleted it applies the drop all the same, flagged as tail-lost and
// with the tablet's partition, and acknowledges it to the master: its copy
// equals the table, only the history of the tablet's last changes is lost.
// The tablet that added the range again after the loss was recorded waits
// until the drop was applied: otherwise the old tablet's held changes, and
// its drop, came after the new tablet's changes of the same keys.
TEST_F(CDCConsumerPartitionITest, TailLostDropAppliedBeforeReAddedRange) {
  FLAGS_cdc_dropped_tablet_retention_secs = 1;
  allow_tail_lost_ = true;
  NO_FATALS(StartClusterAndCreateTable(KeyValSchema(), /*num_ranges=*/2));
  NO_FATALS(CreateStream(CDCStreamConfigPB::CHANGE, CDCStreamConfigPB::NEVER));
  const string t1 = SecondRangeTablet(cdc_client_.get());
  DeliveryLog log;
  std::mutex drops_lock;
  vector<CDCTabletProgress> drops;
  // Holds the first batch of t1 until 'release'.
  CountDownLatch held(1);
  CountDownLatch release(1);
  // The hooks use the locals: stop the consumer first, also on failure.
  SCOPED_CLEANUP({
    release.CountDown();
    if (consumer_) {
      consumer_->Stop();
    }
    batch_hook_ = nullptr;
    drop_hook_ = nullptr;
  });
  batch_hook_ = [&](const CDCRecordBatch& b) {
    if (b.tablet_id == t1 && held.count() > 0) {
      held.CountDown();
      release.Wait();
    }
    if (!b.records.empty()) {
      log.Batch(b.tablet_id);
    }
  };
  drop_hook_ = [&](const CDCTabletProgress& p) {
    log.Drop(p.tablet_id);
    std::lock_guard<std::mutex> l(drops_lock);
    drops.emplace_back(p);
  };
  NO_FATALS(StartConsumer(CDCConsumer::kEarliest));
  NO_FATALS(Upsert(kRangeWidth, 10));
  ASSERT_TRUE(held.WaitFor(kTimeout));
  string t2;
  {
    SCOPED_CLEANUP({ release.CountDown(); });
    NO_FATALS(LoseTailOfDroppedRange(t1, &t2));
    NO_FATALS(WaitUntilWaitingFor(t2, { t1 }));
    EXPECT_FALSE(log.HasBatch(t2));
  }
  NO_FATALS(CheckCopy());
  NO_FATALS(log.CheckAfterDrop(t2, t1));
  EXPECT_EQ(1, num_tail_lost_drops_);
  {
    std::lock_guard<std::mutex> l(drops_lock);
    ASSERT_EQ(1, drops.size());
    EXPECT_EQ(t1, drops[0].tablet_id);
    EXPECT_TRUE(drops[0].dropped_tail_lost);
    EXPECT_STR_CONTAINS(drops[0].dropped_partition_description,
                        Substitute("$0 <= VALUES < $1", kRangeWidth, 2 * kRangeWidth));
  }
  // The loss was acknowledged: the master lists neither the tablet nor it as
  // a predecessor.
  ASSERT_EVENTUALLY([&] {
    cdc::CDCStreamInfo info;
    ASSERT_OK(cdc_client_->GetStreamInfo(stream_id_, &info));
    ASSERT_FALSE(ContainsKey(info.dropped_tablets, t1));
    ASSERT_TRUE(info.tablet_predecessors.empty());
  });
}

// With CDCConsumer::Options::fail_on_tail_lost, the poller of a dropped
// tablet whose changes were lost stops in kFailed, the loss is not
// acknowledged, and the tablet that added the range again keeps waiting, also
// after a consumer restart. A consumer without the option that stops after it
// delivered the drop, before it acknowledged it, delivers the drop again
// after a restart, before any change of the new tablet.
TEST_F(CDCConsumerPartitionITest, TailLostDropFailsOrIsAppliedAcrossRestarts) {
  FLAGS_cdc_dropped_tablet_retention_secs = 1;
  allow_tail_lost_ = true;
  fail_on_tail_lost_ = true;
  NO_FATALS(StartClusterAndCreateTable(KeyValSchema(), /*num_ranges=*/2));
  NO_FATALS(CreateStream(CDCStreamConfigPB::CHANGE, CDCStreamConfigPB::NEVER));
  const string t1 = SecondRangeTablet(cdc_client_.get());
  DeliveryLog log;
  // Holds the first batch of t1 until 'release'.
  CountDownLatch held(1);
  CountDownLatch release(1);
  // Stops the consumer when it delivered the drop of t1, before it
  // acknowledged it.
  atomic<bool> stop_at_drop(false);
  CountDownLatch dropped(1);
  // The hooks use the locals: stop the consumer first, also on failure.
  SCOPED_CLEANUP({
    release.CountDown();
    if (consumer_) {
      consumer_->Stop();
    }
    batch_hook_ = nullptr;
    drop_hook_ = nullptr;
  });
  batch_hook_ = [&](const CDCRecordBatch& b) {
    if (b.tablet_id == t1 && held.count() > 0) {
      held.CountDown();
      release.Wait();
    }
    if (!b.records.empty()) {
      log.Batch(b.tablet_id);
    }
  };
  drop_hook_ = [&](const CDCTabletProgress& p) {
    log.Drop(p.tablet_id);
    if (p.tablet_id == t1 && stop_at_drop) {
      stop_at_drop = false;
      consumer_->Stop();
      dropped.CountDown();
    }
  };
  NO_FATALS(StartConsumer(CDCConsumer::kEarliest));
  NO_FATALS(Upsert(kRangeWidth, 10));
  ASSERT_TRUE(held.WaitFor(kTimeout));
  string t2;
  {
    SCOPED_CLEANUP({ release.CountDown(); });
    NO_FATALS(LoseTailOfDroppedRange(t1, &t2));
  }
  const auto check_failed = [&] {
    ASSERT_EVENTUALLY([&] {
      vector<CDCTabletProgress> progress;
      consumer_->GetProgress(&progress);
      bool found = false;
      for (const auto& p : progress) {
        if (p.tablet_id == t1) {
          found = true;
          ASSERT_EQ(CDCTabletState::kFailed, p.state) << ProgressToString();
          EXPECT_TRUE(p.dropped_tail_lost);
          EXPECT_STR_CONTAINS(p.terminal_error.ToString(), "changes the consumer did not get");
        }
      }
      ASSERT_TRUE(found) << ProgressToString();
    });
    NO_FATALS(WaitUntilWaitingFor(t2, { t1 }));
    {
      std::lock_guard<std::mutex> l(lock_);
      ASSERT_EQ(1, errors_.size()) << JoinStrings(errors_, "\n");
      EXPECT_STR_CONTAINS(errors_[0], "FAILED");
      errors_.clear();
    }
    cdc::CDCStreamInfo info;
    ASSERT_OK(cdc_client_->GetStreamInfo(stream_id_, &info));
    const auto* d = FindOrNull(info.dropped_tablets, t1);
    ASSERT_NE(nullptr, d);
    EXPECT_EQ(master::CDCStreamDroppedTabletPB::TAIL_LOST, d->state());
  };
  NO_FATALS(check_failed());
  NO_FATALS(RestartConsumer(CDCConsumer::kEarliest));
  NO_FATALS(check_failed());

  // Without the option, the consumer applies the drop, but stops before it
  // acknowledges it.
  fail_on_tail_lost_ = false;
  stop_at_drop = true;
  NO_FATALS(RestartConsumer(CDCConsumer::kEarliest));
  ASSERT_TRUE(dropped.WaitFor(kTimeout));
  consumer_->Stop();
  EXPECT_FALSE(log.HasBatch(t2));
  {
    cdc::CDCStreamInfo info;
    ASSERT_OK(cdc_client_->GetStreamInfo(stream_id_, &info));
    const auto* d = FindOrNull(info.dropped_tablets, t1);
    ASSERT_NE(nullptr, d);
    EXPECT_EQ(master::CDCStreamDroppedTabletPB::TAIL_LOST, d->state());
    const auto* predecessors = FindOrNull(info.tablet_predecessors, t2);
    ASSERT_NE(nullptr, predecessors);
    EXPECT_EQ(vector<string>{ t1 }, *predecessors);
  }
  consumer_.reset();
  NO_FATALS(StartConsumer(CDCConsumer::kEarliest));
  NO_FATALS(Upsert(0, 5));
  NO_FATALS(CheckCopy());
  // The drop of t1 was delivered again before t2's changes.
  NO_FATALS(log.CheckAfterDrop(t2, t1));
  EXPECT_EQ(2, num_tail_lost_drops_);
  ASSERT_EVENTUALLY([&] {
    cdc::CDCStreamInfo info;
    ASSERT_OK(cdc_client_->GetStreamInfo(stream_id_, &info));
    ASSERT_FALSE(ContainsKey(info.dropped_tablets, t1));
    ASSERT_TRUE(info.tablet_predecessors.empty());
  });
}

// A tablet added over the keys of several dropped tablets (a merge of range
// partitions, in one AlterTable) waits for all of them, and each tablet added
// over the keys of a dropped one (a split, in separate AlterTables) waits for
// it and for the tablets before it that it overlaps, even partly: with hash
// partitioning, every hash bucket of each. No change of a key comes before an
// older change or the drop of a tablet before it.
TEST_F(CDCConsumerPartitionITest, MergedAndSplitRangesWaitForEveryOverlappingTablet) {
  NO_FATALS(StartClusterAndCreateTable(KeyValSchema(), /*num_ranges=*/3,
                                       /*num_hash_buckets=*/2));
  NO_FATALS(CreateStream(CDCStreamConfigPB::CHANGE, CDCStreamConfigPB::NEVER));
  const std::set<string> initial = TabletIdSet(cdc_client_.get());
  ASSERT_EQ(6, initial.size());
  DeliveryLog log;
  // Holds the first batch of every tablet of the table as created until
  // 'release', so that the consumer drains none of them. 'range_of' is the
  // index of the range of each, by its first key.
  CountDownLatch release(1);
  std::mutex held_lock;
  std::map<string, int> range_of;
  // The hooks use the locals: stop the consumer first, also on failure.
  SCOPED_CLEANUP({
    release.CountDown();
    if (consumer_) {
      consumer_->Stop();
    }
    batch_hook_ = nullptr;
    drop_hook_ = nullptr;
  });
  batch_hook_ = [&](const CDCRecordBatch& b) {
    if (b.records.empty()) {
      return;
    }
    if (release.count() > 0) {
      int key = -1;
      for (const auto& c : b.records[0].after) {
        if (c.name == "key") {
          key = std::stoi(c.value);
        }
      }
      {
        std::lock_guard<std::mutex> l(held_lock);
        range_of[b.tablet_id] = key / kRangeWidth;
      }
      release.Wait();
    }
    log.Batch(b.tablet_id);
  };
  drop_hook_ = [&](const CDCTabletProgress& p) { log.Drop(p.tablet_id); };
  NO_FATALS(StartConsumer(CDCConsumer::kEarliest));
  for (int r = 0; r < 3; r++) {
    NO_FATALS(Upsert(r * kRangeWidth, 20));
  }
  std::set<string> a;
  std::set<string> b;
  ASSERT_EVENTUALLY([&] {
    std::lock_guard<std::mutex> l(held_lock);
    ASSERT_EQ(6, range_of.size());
  });
  {
    std::lock_guard<std::mutex> l(held_lock);
    for (const auto& [tablet_id, range] : range_of) {
      if (range == 1) {
        a.insert(tablet_id);
      } else if (range == 2) {
        b.insert(tablet_id);
      }
    }
  }
  ASSERT_EQ(2, a.size());
  ASSERT_EQ(2, b.size());

  // The tablets each new tablet waits for.
  std::map<string, std::set<string>> waits;
  {
    SCOPED_CLEANUP({ release.CountDown(); });
    // Merge [1000, 2000) and [2000, 3000) into [1000, 3000).
    std::set<string> before = TabletIdSet(cdc_client_.get());
    NO_FATALS(AlterRanges({ { false, kRangeWidth, 2 * kRangeWidth },
                            { false, 2 * kRangeWidth, 3 * kRangeWidth },
                            { true, kRangeWidth, 3 * kRangeWidth } }));
    std::set<string> after = TabletIdSet(cdc_client_.get());
    const std::set<string> merged = Minus(after, before);
    ASSERT_EQ(2, merged.size());
    NO_FATALS(Upsert(kRangeWidth, 20));
    NO_FATALS(Upsert(2 * kRangeWidth, 20));

    // Split it into [1000, 1500) and [1500, 3000).
    const int mid = kRangeWidth + kRangeWidth / 2;
    NO_FATALS(AlterRanges({ { false, kRangeWidth, 3 * kRangeWidth } }));
    before = TabletIdSet(cdc_client_.get());
    NO_FATALS(AlterRanges({ { true, kRangeWidth, mid } }));
    after = TabletIdSet(cdc_client_.get());
    const std::set<string> left = Minus(after, before);
    before = after;
    NO_FATALS(AlterRanges({ { true, mid, 3 * kRangeWidth } }));
    after = TabletIdSet(cdc_client_.get());
    const std::set<string> right = Minus(after, before);
    ASSERT_EQ(2, left.size());
    ASSERT_EQ(2, right.size());
    NO_FATALS(Upsert(kRangeWidth, 20));
    NO_FATALS(Upsert(mid - 10, 20));
    NO_FATALS(Upsert(2 * kRangeWidth, 20));

    std::set<string> ab = a;
    ab.insert(b.begin(), b.end());
    for (const auto& t : merged) {
      waits[t] = ab;
    }
    std::set<string> am = a;
    am.insert(merged.begin(), merged.end());
    for (const auto& t : left) {
      waits[t] = am;
    }
    std::set<string> abm = ab;
    abm.insert(merged.begin(), merged.end());
    for (const auto& t : right) {
      waits[t] = abm;
    }
    for (const auto& [t, predecessors] : waits) {
      NO_FATALS(WaitUntilWaitingFor(t, predecessors));
      EXPECT_FALSE(log.HasBatch(t)) << t;
    }
  }
  NO_FATALS(CheckCopy());
  for (const auto& [t, predecessors] : waits) {
    for (const auto& p : predecessors) {
      NO_FATALS(log.CheckAfterDrop(t, p));
    }
  }
  ASSERT_EVENTUALLY([&] {
    cdc::CDCStreamInfo info;
    ASSERT_OK(cdc_client_->GetStreamInfo(stream_id_, &info));
    ASSERT_TRUE(info.tablet_predecessors.empty());
  });
}

// A response without records that says that more records follow (the read
// window had only failed writes) is followed by the next read right away,
// without the idle backoff.
TEST_F(CDCConsumerITest, HaveMoreRecordsSkipsBackoff) {
  NO_FATALS(StartClusterAndCreateTable(KeyValSchema(), /*num_ranges=*/1));
  NO_FATALS(CreateStream(CDCStreamConfigPB::CHANGE, CDCStreamConfigPB::NEVER));
  client::sp::shared_ptr<KuduTable> table;
  ASSERT_OK(client_->OpenTable(kTableName, &table));
  client::sp::shared_ptr<KuduSession> session = client_->NewSession();
  ASSERT_OK(session->SetFlushMode(KuduSession::AUTO_FLUSH_SYNC));
  {
    KuduWriteOperation* op = table->NewInsert();
    ASSERT_OK(op->mutable_row()->SetInt32("key", 0));
    ASSERT_OK(session->Apply(op));
  }
  // Ops whose rows all fail: none produces a record.
  constexpr int kFailedOps = 30;
  for (int i = 0; i < kFailedOps; i++) {
    KuduWriteOperation* op = table->NewInsert();
    ASSERT_OK(op->mutable_row()->SetInt32("key", 0));
    ASSERT_FALSE(session->Apply(op).ok());
  }
  {
    client::sp::shared_ptr<KuduSession> session = client_->NewSession();
    ASSERT_OK(session->SetFlushMode(KuduSession::AUTO_FLUSH_SYNC));
    KuduWriteOperation* op = table->NewInsert();
    ASSERT_OK(op->mutable_row()->SetInt32("key", 1));
    ASSERT_OK(session->Apply(op));
  }
  // One op per response, and an idle backoff that would make the failed ops
  // take minutes.
  CDCConsumer::Options opts;
  opts.stream_id = stream_id_;
  opts.start_mode = CDCConsumer::kEarliest;
  opts.min_poll_backoff = MonoDelta::FromSeconds(5);
  opts.max_poll_backoff = MonoDelta::FromSeconds(5);
  opts.max_bytes_per_response = 1;
  ASSERT_OK(CDCConsumer::Create(cdc_client_.get(), std::move(opts), &consumer_));
  ASSERT_OK(consumer_->Start([this](const CDCRecordBatch& batch) {
    mirror_->Apply(batch);
    return Status::OK();
  }));
  const MonoTime start = MonoTime::Now();
  ASSERT_EVENTUALLY([&] { ASSERT_EQ(2, mirror_->rows().size()); });
  EXPECT_LT(MonoTime::Now() - start, MonoDelta::FromSeconds(20));
}

} // namespace kudu
