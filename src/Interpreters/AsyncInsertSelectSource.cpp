#include <Interpreters/AsyncInsertSelectSource.h>

#include <Processors/Executors/PullingPipelineExecutor.h>
#include <Processors/Executors/PushingPipelineExecutor.h>
#include <Interpreters/AsynchronousInsertQueue.h>
#include <Interpreters/InterpreterInsertQuery.h>
#include <Processors/Sources/WaitForAsyncInsertSource.h>
#include <Parsers/ASTInsertQuery.h>
#include <Interpreters/Context.h>
#include <QueryPipeline/BlockIO.h>
#include <Common/logger_useful.h>
#include <Interpreters/InterpreterSelectQueryAnalyzer.h>
#include <Interpreters/InterpreterSelectWithUnionQuery.h>
#include <Interpreters/SelectQueryOptions.h>
#include <QueryPipeline/QueryPipelineBuilder.h>
#include <QueryPipeline/Pipe.h>
#include <Core/DeduplicateInsert.h>
#include <Core/Settings.h>
#include <Processors/Formats/Impl/NullFormat.h>
#include <Storages/IStorage.h>
#include <Access/Common/AccessFlags.h>

namespace ProfileEvents
{
    extern const Event InsertQuery;
}

namespace DB
{

namespace Setting
{
    extern const SettingsBool allow_experimental_analyzer;
    extern const SettingsSeconds wait_for_async_insert_timeout;
    extern const SettingsUInt64 async_insert_max_data_size;
    extern const SettingsBool insert_allow_materialized_columns;
    extern const SettingsString insert_deduplication_token;
}

AsyncInsertSelectSource::AsyncInsertSelectSource(
    QueryPipeline select_pipeline_,
    AsynchronousInsertQueue * queue_,
    ContextMutablePtr insert_context_,
    ContextMutablePtr context_,
    ASTPtr query_ast_,
    UInt64 max_data_size_,
    UInt64 wait_timeout_ms_,
    bool insert_allow_materialized_,
    StorageID table_id_)
    : ISource(std::make_shared<const Block>())
    , select_pipeline(std::move(select_pipeline_))
    , queue(queue_)
    , insert_context(std::move(insert_context_))
    , context(std::move(context_))
    , query_ast(std::move(query_ast_))
    , max_data_size(max_data_size_)
    , wait_timeout_ms(wait_timeout_ms_)
    , insert_allow_materialized(insert_allow_materialized_)
    , table_id(std::move(table_id_))
    , log(getLogger("executeQuery"))
{
}

Chunk AsyncInsertSelectSource::generate()
{
    if (done)
        return {};
    done = true;

    PullingPipelineExecutor pulling_executor(select_pipeline);

    std::optional<BlockIO> sync_io;
    std::unique_ptr<PushingPipelineExecutor> sync_exec;

    auto init_sync_fallback = [&](const String & reason)
    {
        if (sync_exec)
            return;
        LOG_DEBUG(log, "Setting async_insert=1, but INSERT ... SELECT will be executed synchronously (reason: {})", reason);
        auto sync_ast = query_ast->clone();
        auto & sync_insert_q = sync_ast->as<ASTInsertQuery &>();
        /// `async_insert_flush=true` makes `InterpreterInsertQuery::execute` skip the SELECT
        /// branch and build a pushing pipeline, so the SELECT is not run again.
        sync_insert_q.async_insert_flush = true;
        sync_insert_q.data = nullptr;
        sync_insert_q.end = nullptr;
        sync_insert_q.tail.reset();
        InterpreterInsertQuery sync_interpreter(
            sync_ast, insert_context,
            insert_allow_materialized,
            /* no_squash */ false, /* no_destination */ false, /* async_insert */ false);
        sync_io.emplace(sync_interpreter.execute());
        sync_io->pipeline.setProcessListElement(context->getProcessListElement());
        sync_exec = std::make_unique<PushingPipelineExecutor>(sync_io->pipeline);
        sync_exec->start();
    };

    /// Hold at most one block. The async queue path is taken only when the whole SELECT result
    /// is a single block within `async_insert_max_data_size`. Any other shape (more than one
    /// block, an oversized block, or an empty result) goes through the synchronous insert.
    Block single_block;
    bool have_single = false;

    Block pulled;
    while (pulling_executor.pull(pulled))
    {
        if (pulled.rows() == 0)
            continue;

        if (sync_exec)
        {
            sync_exec->push(std::move(pulled));
            continue;
        }

        if (!have_single)
        {
            if (pulled.bytes() > max_data_size)
            {
                init_sync_fallback(fmt::format("block size {} bytes exceeds async_insert_max_data_size {} bytes",
                    pulled.bytes(), max_data_size));
                sync_exec->push(std::move(pulled));
            }
            else
            {
                single_block = std::move(pulled);
                have_single = true;
            }
            continue;
        }

        /// A second non-empty block means the result is not a single block.
        init_sync_fallback("SELECT produced more than one block");
        sync_exec->push(std::exchange(single_block, Block{}));
        have_single = false;
        sync_exec->push(std::move(pulled));
    }

    /// `pull()` returns false on both EOF and cancellation; check limits explicitly.
    if (auto process_list_elem = context->getProcessListElement())
    {
        process_list_elem->checkTimeLimit();
        process_list_elem->throwIfKilled();
    }

    if (sync_exec)
    {
        sync_exec->finish();
        ProfileEvents::increment(ProfileEvents::InsertQuery);
    }
    else if (!have_single)
    {
        /// Empty result: nothing to insert. Do not build a sink pipeline, which for table-function
        /// destinations could run the SELECT again for structure hints.
        ProfileEvents::increment(ProfileEvents::InsertQuery);
    }
    else
    {
        auto async_query = query_ast->clone();
        /// The pushed block is Preprocessed (Native-encoded). `preprocessInsertQuery` rejects an
        /// empty format, and a plain `INSERT ... SELECT` carries none, so set `Native` explicitly.
        async_query->as<ASTInsertQuery &>().format = "Native";
        auto result = queue->pushQueryWithBlock(async_query, std::move(single_block), insert_context);
        ProfileEvents::increment(ProfileEvents::InsertQuery);
        /// `report_read_progress=false`: reads were already counted by the SELECT pipeline.
        waitForAsyncInsertAndReportProgress(
            result.future, wait_timeout_ms,
            context->getProcessListElement(), context->getProgressCallback(),
            /* report_read_progress */ false);
    }

    /// `setInsertContextValues` in executeQuery already recorded the table with its column
    /// description; do not clobber it with a column-less entry.
    if (!table_id.empty() && !context->hasInsertionTableColumnsDescription())
        context->setInsertionTable(table_id);

    return {};
}

void buildAsyncInsertSelectPipeline(
    BlockIO & res,
    ASTInsertQuery & insert_query,
    const ASTPtr & query_ast,
    const StoragePtr & destination,
    AsynchronousInsertQueue * queue,
    ContextMutablePtr context,
    const Settings & settings,
    LoggerPtr log)
{
    if (!insert_query.table_function)
    {
        auto validate_metadata = destination->getInMemoryMetadataPtr(context, false);
        auto validate_block = InterpreterInsertQuery::getSampleBlock(
            insert_query, destination, validate_metadata, context,
            /* no_destination */ false,
            settings[Setting::insert_allow_materialized_columns]);
        context->checkAccess(AccessType::INSERT, insert_query.table_id, validate_block.getNames());
    }

    // Disable parallel replicas for the SELECT, matching the synchronous insert path
    // (InterpreterInsertQuery::addInsertToSelectPipeline / buildInsertPipeline).
    // When parallel_distributed_insert_select=0 the async fallback must still run
    // the SELECT locally so it does not fan out to replicas on the initiator.
    if (context->canUseParallelReplicasOnInitiator())
    {
        auto mutable_context = Context::createCopy(context);
        mutable_context->setSetting("enable_parallel_replicas", Field{0});
        context = mutable_context;
    }

    auto select_query_options = SelectQueryOptions(QueryProcessingStage::Complete, 1);
    QueryPipelineBuilder select_pipeline;
    if (settings[Setting::allow_experimental_analyzer])
    {
        InterpreterSelectQueryAnalyzer interpreter_select(insert_query.select, context, select_query_options);
        select_pipeline = interpreter_select.buildQueryPipeline();
    }
    else
    {
        InterpreterSelectWithUnionQuery interpreter_select(insert_query.select, context, select_query_options);
        select_pipeline = interpreter_select.buildQueryPipeline();
    }

    ContextMutablePtr insert_context = context;
    {
        const bool select_query_sorted =
            InterpreterInsertQuery::queryHasOrderByAll(insert_query.select)
            && select_pipeline.getNumStreams() <= 1;
        const bool dedup = isDeduplicationEnabledForInsertSelect(
            select_query_sorted, settings,
            settings[Setting::insert_deduplication_token].value, log);
        if (dedup != isDeduplicationEnabledForInsert(false, settings))
        {
            insert_context = Context::createCopy(context);
            overrideDeduplicationSetting(dedup, insert_context);
        }
    }

    if (destination)
        InterpreterInsertQuery::convertSelectToInsertSchema(
            select_pipeline, insert_query, destination, context,
            /* no_destination */ false,
            settings[Setting::insert_allow_materialized_columns]);

    /// Register the SELECT pipeline with the process list so that KILL QUERY and
    /// `max_execution_time` can interrupt the pull phase.
    select_pipeline.setProcessListElement(context->getProcessListElement());

    auto source = std::make_shared<AsyncInsertSelectSource>(
        QueryPipelineBuilder::getPipeline(std::move(select_pipeline)),
        queue,
        insert_context,
        context,
        query_ast,
        settings[Setting::async_insert_max_data_size],
        settings[Setting::wait_for_async_insert_timeout].totalMilliseconds(),
        settings[Setting::insert_allow_materialized_columns],
        insert_query.table_id);
    res.pipeline = QueryPipeline(Pipe(std::move(source)));
    res.pipeline.complete(std::make_shared<NullOutputFormat>(std::make_shared<const Block>(Block())));
}

}
