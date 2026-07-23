#pragma once

#include <Processors/ISource.h>
#include <QueryPipeline/QueryPipeline.h>
#include <Interpreters/StorageID.h>
#include <Common/Logger.h>
#include <Interpreters/Context_fwd.h>
#include <Parsers/IAST_fwd.h>
#include <Storages/IStorage_fwd.h>

namespace DB
{

class AsynchronousInsertQueue;
struct BlockIO;
class ASTInsertQuery;
struct Settings;

/// Deferred async INSERT ... SELECT. Runs when the caller executes the outer pipeline, keeping
/// the operation under the normal query lifecycle so failures surface as EXCEPTION events rather
/// than errors reported before the query starts.
///
/// Pulls the SELECT pipeline (already converted to the insert schema by
/// `InterpreterInsertQuery::convertSelectToInsertSchema`). The async queue path is taken only
/// when the whole result is a single block within `async_insert_max_data_size`; that block is
/// pushed to the queue (wait is unconditionally forced so errors are not silenced). Any other
/// shape (more than one block, an oversized block, or an empty result) falls back to a synchronous
/// insert that reuses the already pulled blocks plus the remaining SELECT output, so the SELECT is
/// never run again.
class AsyncInsertSelectSource final : public ISource
{
public:
    AsyncInsertSelectSource(
        QueryPipeline select_pipeline_,
        AsynchronousInsertQueue * queue_,
        ContextMutablePtr insert_context_,
        ContextMutablePtr context_,
        ASTPtr query_ast_,
        UInt64 max_data_size_,
        UInt64 wait_timeout_ms_,
        bool insert_allow_materialized_,
        StorageID table_id_);

    String getName() const override { return "AsyncInsertSelectSource"; }

protected:
    Chunk generate() override;

private:
    QueryPipeline select_pipeline;
    AsynchronousInsertQueue * queue;
    ContextMutablePtr insert_context;
    ContextMutablePtr context;
    ASTPtr query_ast;
    UInt64 max_data_size;
    UInt64 wait_timeout_ms;
    bool insert_allow_materialized;
    StorageID table_id;
    bool done = false;
    LoggerPtr log;
};

void buildAsyncInsertSelectPipeline(
    BlockIO & res,
    ASTInsertQuery & insert_query,
    const ASTPtr & query_ast,
    const StoragePtr & destination,
    AsynchronousInsertQueue * queue,
    ContextMutablePtr context,
    const Settings & settings,
    LoggerPtr log);

}
