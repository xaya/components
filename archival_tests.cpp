// Copyright (C) 2026 The Xaya developers
// Distributed under the MIT software license, see the accompanying
// file COPYING or http://www.opensource.org/licenses/mit-license.php.

#include "archival.hpp"

#include <xayautil/hash.hpp>

#include <mypp/statement.hpp>
#include <mypp/tempdb.hpp>

#include <glog/logging.h>

#include <gtest/gtest.h>

#include <cstdlib>
#include <functional>
#include <sstream>
#include <string>
#include <utility>

namespace xaya
{
namespace
{

/** Environment variable holding the connection URL for the MySQL tests.  */
constexpr const char* TEMPDB_ENV = "MYPP_TEST_TEMPDB";

/**
 * Gets the URL to use for the temp db.
 */
std::string
GetTempDbUrl ()
{
  const char* url = std::getenv (TEMPDB_ENV);
  CHECK (url != nullptr)
      << "Please set the environment variable '" << TEMPDB_ENV << "'"
      << " to a MySQL URL for use in tests";
  return url;
}

/**
 * Temporary MySQL database for archival tests.
 */
class TestArchivalDb : public mypp::TempDb
{

public:

  TestArchivalDb ()
    : TempDb (GetTempDbUrl ())
  {
    Initialise ();
  }

  /**
   * Returns the fake block hash for the assumed block series.
   */
  static xaya::uint256
  GetBlockHash (const uint64_t h)
  {
    std::ostringstream heightStr;
    heightStr << "block " << h;
    return xaya::SHA256::Hash (heightStr.str ());
  }

  /**
   * Returns the fake block time for the assumed block series.
   */
  static constexpr uint64_t
  GetBlockTime (const uint64_t h)
  {
    return 1'000'000 + h;
  }

  /**
   * Returns fake block JSON data for a series of blocks that we assume for
   * the tests.
   */
  static Json::Value
  GetBlock (const uint64_t h, int64_t ts = -1)
  {
    if (ts < 0)
      ts = GetBlockTime (h);

    Json::Value res(Json::objectValue);

    res["height"] = static_cast<Json::Int64> (h);
    res["timestamp"] = static_cast<Json::Int64> (ts);
    res["hash"] = GetBlockHash (h).ToHex ();

    if (h > 0)
      res["parent"] = GetBlockHash (h - 1).ToHex ();

    return res;
  }

};

/**
 * Test implementation of Archival with a configurable table set and no
 * application-specific schema.
 */
class TestArchival : public Archival
{

private:

  std::set<std::string> tables;

protected:

  std::set<std::string>
  GetTables () const override
  {
    return tables;
  }

  void
  SetupSchema (mypp::Connection& db) override
  {}

public:

  explicit
  TestArchival (mypp::Connection& db, std::set<std::string> t = {})
    : Archival (db), tables(std::move (t))
  {
    Initialise ();
    AddTestTable ();
  }

};

/**
 * Runs one block through the coprocessor batch, with an optional callback
 * to insert data while the block is active.
 */
void
RunBlock (CoprocessorBatch& batch, const uint64_t h, const Archival::Op op,
          const std::function<void (Archival::Block&)>& callback = {})
{
  const Json::Value blockData = TestArchivalDb::GetBlock (h);
  CoprocessorBatch::Block block(batch, blockData, op);
  block.Start ();

  auto* arxBlock = block.Get<Archival::Block> ("arx");
  CHECK (arxBlock != nullptr);

  if (callback)
    callback (*arxBlock);

  block.Finish ();
}

class ArchivalTests : public testing::Test
{

protected:

  TestArchivalDb db;

  /**
   * Expects that we have exactly count blocks from height start in the
   * database, and that the last last_id value matches the given expected ID.
   */
  void
  ExpectBlocks (const uint64_t start, const uint64_t count,
                const Archival::IdT lastId)
  {
    mypp::Statement stmt(*db.Get ());
    stmt.Prepare (0, R"(
      SELECT *
        FROM `blocks`
        ORDER BY `height` ASC
    )");
    stmt.Query ();

    Archival::IdT lastIdSeen = 0;
    for (uint64_t h = start; h < start + count; ++h)
      {
        ASSERT_TRUE (stmt.Fetch ());
        EXPECT_EQ (stmt.Get<int64_t> ("height"), h);
        EXPECT_EQ (stmt.Get<int64_t> ("date"), TestArchivalDb::GetBlockTime (h));
        EXPECT_EQ (stmt.GetBlob ("hash"),
                   TestArchivalDb::GetBlockHash (h).GetBinaryString ());
        lastIdSeen = stmt.Get<int64_t> ("last_id");
      }

    EXPECT_FALSE (stmt.Fetch ()) << "More blocks than expected in the DB";
    EXPECT_EQ (lastIdSeen, lastId);
  }

};

/* ************************************************************************** */

TEST_F (ArchivalTests, SchemaIdempotent)
{
  {
    TestArchival arx(db.Get ());
  }
  {
    TestArchival arx(db.Get ());
  }
}

TEST_F (ArchivalTests, Transactions)
{
  TestArchival arx(db.Get ());

  CoprocessorBatch batch;
  batch.Add ("arx", arx);

  /* Aborting without an active transaction is a safe no-op.  */
  batch.AbortTransaction ();

  batch.BeginTransaction ();
  batch.CommitTransaction ();

  batch.BeginTransaction ();
  batch.AbortTransaction ();
  batch.AbortTransaction ();
}

TEST_F (ArchivalTests, ProcessingBlocks)
{
  TestArchival arx(db.Get ());

  CoprocessorBatch batch;
  batch.Add ("arx", arx);

  batch.BeginTransaction ();
  RunBlock (batch, 10, Archival::Op::INITIALISATION,
            [] (Archival::Block& b) {
              EXPECT_EQ (b.Insert ("test")
                            .Set ("number", 1)
                            .Set ("text", "foo")
                            .GetId (),
                         1);
              EXPECT_EQ (b.Insert ("test")
                            .Set ("number", 2)
                            .Set ("text", "bar")
                            .GetId (),
                         2);
            });
  batch.CommitTransaction ();

  ExpectBlocks (10, 1, 2);

  batch.BeginTransaction ();
  RunBlock (batch, 11, Archival::Op::FORWARD,
            [] (Archival::Block& b) {
              EXPECT_EQ (b.Insert ("test")
                            .Set ("number", 3)
                            .Set ("text", "baz")
                            .GetId (),
                         3);
            });
  batch.CommitTransaction ();

  ExpectBlocks (10, 2, 3);

  batch.BeginTransaction ();
  RunBlock (batch, 12, Archival::Op::FORWARD,
            [] (Archival::Block& b) {
              b.Insert ("test").Set ("number", 4).Set ("text", "qux");
            });
  batch.AbortTransaction ();

  ExpectBlocks (10, 2, 3);

  /* Nothing of the aborted block is written with the next commit.  */
  batch.BeginTransaction ();
  batch.CommitTransaction ();

  ExpectBlocks (10, 2, 3);
}

TEST_F (ArchivalTests, UndoBlocks)
{
  TestArchival arx(db.Get ());

  CoprocessorBatch batch;
  batch.Add ("arx", arx);

  batch.BeginTransaction ();
  RunBlock (batch, 10, Archival::Op::INITIALISATION);
  RunBlock (batch, 11, Archival::Op::FORWARD);
  batch.CommitTransaction ();

  ExpectBlocks (10, 2, 0);

  batch.BeginTransaction ();
  RunBlock (batch, 11, Archival::Op::BACKWARD);
  batch.CommitTransaction ();

  ExpectBlocks (10, 1, 0);

  batch.BeginTransaction ();
  RunBlock (batch, 10, Archival::Op::BACKWARD);
  batch.CommitTransaction ();

  ExpectBlocks (10, 0, 0);

  /* Undo a block in the same transaction in which it was attached.  */
  batch.BeginTransaction ();
  RunBlock (batch, 10, Archival::Op::INITIALISATION);
  RunBlock (batch, 11, Archival::Op::FORWARD, [] (Archival::Block& b)
    {
      b.Insert ("test").Set ("number", 1).Set ("text", "foo");
    });
  RunBlock (batch, 11, Archival::Op::BACKWARD);
  batch.CommitTransaction ();

  ExpectBlocks (10, 1, 0);
}

TEST_F (ArchivalTests, BlocksInOneTransaction)
{
  TestArchival arx(db.Get ());

  CoprocessorBatch batch;
  batch.Add ("arx", arx);

  const auto insert = [] (Archival::Block& b)
    {
      b.Insert ("test").Set ("number", 1).Set ("text", "foo");
    };

  /* Counts the statements executed on our connection so far.  */
  const auto countStatements = [this] (const std::string& kind)
    {
      mypp::Statement stmt(*db.Get ());
      stmt.Prepare (0, "SHOW SESSION STATUS LIKE 'Com_" + kind + "'");
      stmt.Query ();
      CHECK (stmt.Fetch ());
      return std::stoi (stmt.Get<std::string> ("Value"));
    };

  batch.BeginTransaction ();
  RunBlock (batch, 10, Archival::Op::INITIALISATION, insert);
  batch.CommitTransaction ();

  /* Only the first block has to read its parent, and the rows of each table
     are written with one statement.  */
  const int selects = countStatements ("select");
  const int inserts = countStatements ("insert");
  batch.BeginTransaction ();
  RunBlock (batch, 11, Archival::Op::FORWARD, insert);
  RunBlock (batch, 12, Archival::Op::FORWARD, insert);
  RunBlock (batch, 13, Archival::Op::FORWARD, insert);
  batch.CommitTransaction ();
  EXPECT_EQ (countStatements ("select"), selects + 1);
  EXPECT_EQ (countStatements ("insert"), inserts + 2);

  /* The statements are then reused with a single row again.  */
  batch.BeginTransaction ();
  RunBlock (batch, 14, Archival::Op::FORWARD, insert);
  batch.CommitTransaction ();

  ExpectBlocks (10, 5, 5);

  mypp::Statement stmt(*db.Get ());
  stmt.Prepare (0, R"(
    SELECT *
      FROM `test`
      ORDER BY `id`
  )");
  stmt.Query ();
  for (int i = 0; i < 5; ++i)
    {
      ASSERT_TRUE (stmt.Fetch ());
      EXPECT_EQ (stmt.Get<int64_t> ("id"), 1 + i);
      EXPECT_EQ (stmt.Get<int64_t> ("height"), 10 + i);
      EXPECT_EQ (stmt.Get<int64_t> ("number"), 1);
      EXPECT_EQ (stmt.Get<std::string> ("text"), "foo");
    }
  EXPECT_FALSE (stmt.Fetch ());
}

TEST_F (ArchivalTests, AutoRemovalOfFutureBlocks)
{
  TestArchival arx(db.Get ());

  CoprocessorBatch batch;
  batch.Add ("arx", arx);

  batch.BeginTransaction ();
  RunBlock (batch, 10, Archival::Op::INITIALISATION);
  RunBlock (batch, 11, Archival::Op::FORWARD,
            [] (Archival::Block& b) {
              b.Insert ("test").Set ("number", 1).Set ("text", "foo");
            });
  RunBlock (batch, 12, Archival::Op::FORWARD);
  batch.CommitTransaction ();

  ExpectBlocks (10, 3, 1);

  /* Replace block 11, which removes the old block 11 and all blocks after it,
     including one attached in the same transaction.  */
  batch.BeginTransaction ();
  RunBlock (batch, 13, Archival::Op::FORWARD);
  RunBlock (batch, 11, Archival::Op::FORWARD);
  batch.CommitTransaction ();

  ExpectBlocks (10, 2, 0);

  /* Initialise at a later height, removing all previous blocks (again
     including one attached in the same transaction).  */
  batch.BeginTransaction ();
  RunBlock (batch, 12, Archival::Op::FORWARD);
  RunBlock (batch, 20, Archival::Op::INITIALISATION);
  batch.CommitTransaction ();

  ExpectBlocks (20, 1, 0);
}

TEST_F (ArchivalTests, Clear)
{
  TestArchival arx(db.Get ());

  CoprocessorBatch batch;
  batch.Add ("arx", arx);

  batch.BeginTransaction ();
  RunBlock (batch, 10, Archival::Op::INITIALISATION,
            [] (Archival::Block& b) {
              b.Insert ("test").Set ("number", 42).Set ("text", "foo");
            });
  batch.CommitTransaction ();

  ExpectBlocks (10, 1, 1);

  batch.Clear ();
  ExpectBlocks (10, 0, 0);

  mypp::Statement stmt(*db.Get ());
  stmt.Prepare (0, R"(
    SELECT *
      FROM `test`
      ORDER BY `id`
  )");
  stmt.Query ();
  EXPECT_FALSE (stmt.Fetch ());
}

TEST_F (ArchivalTests, InsertionFields)
{
  TestArchival arx(db.Get ());

  CoprocessorBatch batch;
  batch.Add ("arx", arx);

  batch.BeginTransaction ();
  RunBlock (batch, 10, Archival::Op::INITIALISATION,
            [] (Archival::Block& b) {
              b.Insert ("test")
                  .Set ("number", 42)
                  .Set ("text", "literal");

              const std::string text = "std";
              b.Insert ("test")
                  .Set ("number", static_cast<int64_t> (-5))
                  .Set ("text", text);

              const char* cstr = "cstr";
              b.Insert ("test")
                  .Set ("number", static_cast<std::uint64_t> (123))
                  .Set ("text", cstr);

              b.Insert ("test")
                  .Set ("number", true)
                  .Set ("text", "bool");

              b.Insert ("test")
                  .Set ("number", static_cast<unsigned> (7))
                  .Set ("text", "unsigned");
            });
  batch.CommitTransaction ();

  mypp::Statement stmt(*db.Get ());
  stmt.Prepare (0, R"(
    SELECT *
      FROM `test`
      ORDER BY `id`
  )");
  stmt.Query ();

  ASSERT_TRUE (stmt.Fetch ());
  EXPECT_EQ (stmt.Get<int64_t> ("number"), 42);
  EXPECT_EQ (stmt.Get<std::string> ("text"), "literal");

  ASSERT_TRUE (stmt.Fetch ());
  EXPECT_EQ (stmt.Get<int64_t> ("number"), -5);
  EXPECT_EQ (stmt.Get<std::string> ("text"), "std");

  ASSERT_TRUE (stmt.Fetch ());
  EXPECT_EQ (stmt.Get<int64_t> ("number"), 123);
  EXPECT_EQ (stmt.Get<std::string> ("text"), "cstr");

  ASSERT_TRUE (stmt.Fetch ());
  EXPECT_EQ (stmt.Get<int64_t> ("number"), 1);
  EXPECT_EQ (stmt.Get<std::string> ("text"), "bool");

  ASSERT_TRUE (stmt.Fetch ());
  EXPECT_EQ (stmt.Get<int64_t> ("number"), 7);
  EXPECT_EQ (stmt.Get<std::string> ("text"), "unsigned");

  EXPECT_FALSE (stmt.Fetch ());
}

TEST_F (ArchivalTests, InsertionReset)
{
  TestArchival arx(db.Get ());

  CoprocessorBatch batch;
  batch.Add ("arx", arx);

  batch.BeginTransaction ();
  RunBlock (batch, 10, Archival::Op::INITIALISATION,
            [] (Archival::Block& b) {
              auto ins = b.Insert ("test");
              ins.Set ("number", 42);
              ins.Set ("text", "foo");
              EXPECT_EQ (ins.GetId (), 1);
              ins.Reset ();

              b.Insert ("test").Set ("number", 43).Set ("text", "bar");
            });
  batch.CommitTransaction ();

  ExpectBlocks (10, 1, 2);

  mypp::Statement stmt(*db.Get ());
  stmt.Prepare (0, R"(
    SELECT *
      FROM `test`
      ORDER BY `id`
  )");
  stmt.Query ();

  ASSERT_TRUE (stmt.Fetch ());
  EXPECT_EQ (stmt.Get<int64_t> ("id"), 1);
  EXPECT_EQ (stmt.Get<int64_t> ("number"), 42);
  EXPECT_EQ (stmt.Get<std::string> ("text"), "foo");

  ASSERT_TRUE (stmt.Fetch ());
  EXPECT_EQ (stmt.Get<int64_t> ("id"), 2);
  EXPECT_EQ (stmt.Get<int64_t> ("number"), 43);
  EXPECT_EQ (stmt.Get<std::string> ("text"), "bar");

  EXPECT_FALSE (stmt.Fetch ());
}

TEST_F (ArchivalTests, InsertionAndUndo)
{
  {
    TestArchival arx(db.Get ());

    CoprocessorBatch batch;
    batch.Add ("arx", arx);

    batch.BeginTransaction ();
    RunBlock (batch, 10, Archival::Op::INITIALISATION,
              [] (Archival::Block& b) {
                b.Insert ("test").Set ("number", 10).Set ("text", "foo");
              });
    RunBlock (batch, 11, Archival::Op::FORWARD,
              [] (Archival::Block& b) {
                b.Insert ("test").Set ("number", 11).Set ("text", "bar");
              });
    batch.CommitTransaction ();
  }

  ExpectBlocks (10, 2, 2);

  {
    TestArchival arx(db.Get ());

    CoprocessorBatch batch;
    batch.Add ("arx", arx);

    batch.BeginTransaction ();
    RunBlock (batch, 11, Archival::Op::BACKWARD);
    batch.CommitTransaction ();
  }

  ExpectBlocks (10, 1, 1);

  mypp::Statement stmt(*db.Get ());
  stmt.Prepare (0, R"(
    SELECT *
      FROM `test`
      ORDER BY `id`
  )");
  stmt.Query ();

  ASSERT_TRUE (stmt.Fetch ());
  EXPECT_EQ (stmt.Get<int64_t> ("number"), 10);
  EXPECT_EQ (stmt.Get<std::string> ("text"), "foo");
  EXPECT_FALSE (stmt.Fetch ());
}

TEST_F (ArchivalTests, DummyInsertion)
{
  auto ins = Archival::Insertion::Dummy ("test");
  ins.Set ("number", 42).Set ("text", "foo");
  EXPECT_EQ (ins.GetId (), 0);
}

TEST_F (ArchivalTests, InvalidTable)
{
  TestArchival arx(db.Get ());

  CoprocessorBatch batch;
  batch.Add ("arx", arx);

  batch.BeginTransaction ();
  EXPECT_DEATH (
      RunBlock (batch, 10, Archival::Op::INITIALISATION,
                [] (Archival::Block& b) {
                  b.Insert ("invalid table");
                }),
      "is not a valid insertion table");
  batch.AbortTransaction ();
}

TEST_F (ArchivalTests, InsertionError)
{
  TestArchival arx(db.Get ());

  CoprocessorBatch batch;
  batch.Add ("arx", arx);

  batch.BeginTransaction ();

  const Json::Value blockData = TestArchivalDb::GetBlock (10);
  CoprocessorBatch::Block block(batch, blockData,
                                Archival::Op::INITIALISATION);
  block.Start ();
  auto* arxBlock = block.Get<Archival::Block> ("arx");
  CHECK (arxBlock != nullptr);

  /* Occupy the ID 1 in the test table directly, so that the archival
     insertion below fails due to a duplicate primary key.  */
  mypp::Statement stmt(*db.Get ());
  stmt.Prepare (0, R"(
    INSERT INTO `test` (`id`, `height`, `number`, `text`)
      VALUES (1, 10, 1, 'foo')
  )");
  stmt.Execute ();

  EXPECT_DEATH (
      {
        arxBlock->Insert ("test").Set ("number", 42).Set ("text", "bar");
        block.Finish ();
        batch.CommitTransaction ();
      },
      "Failed to insert into archival table `test`");

  batch.AbortTransaction ();
}

TEST_F (ArchivalTests, ChecksBlockFits)
{
  TestArchival arx(db.Get ());

  CoprocessorBatch batch;
  batch.Add ("arx", arx);

  batch.BeginTransaction ();
  EXPECT_DEATH (RunBlock (batch, 10, Archival::Op::FORWARD),
                "No previous block");
  batch.AbortTransaction ();

  batch.BeginTransaction ();
  RunBlock (batch, 10, Archival::Op::INITIALISATION);
  batch.CommitTransaction ();

  batch.BeginTransaction ();
  EXPECT_DEATH (RunBlock (batch, 12, Archival::Op::FORWARD),
                "Blocks missing in archive");
  batch.AbortTransaction ();

  batch.BeginTransaction ();
  {
    auto blockData = TestArchivalDb::GetBlock (11);
    blockData["parent"] = TestArchivalDb::GetBlockHash (123).ToHex ();
    CoprocessorBatch::Block block(batch, blockData, Archival::Op::FORWARD);
    EXPECT_DEATH (block.Start (),
                  "Previous block in archive does not match GSP");
  }
  batch.AbortTransaction ();
}

} // anonymous namespace
} // namespace xaya
