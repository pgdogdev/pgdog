use pgdog_config::RewriteMode;
use tracing::debug;

use crate::{
    frontend::{
        ClientRequest, Command, Router, RouterContext,
        client::query_engine::{QueryEngine, QueryEngineContext, fake::FakeResponse},
        router::parser::rewrite::statement::ShardingKeyUpdate,
    },
    net::{CommandComplete, DataRow, ErrorResponse, Protocol, ReadyForQuery, RowDescription},
};

use super::{Error, ForwardCheck, UpdateError};

#[derive(Debug, Clone, Default)]
pub(super) struct Row {
    pub(super) data_row: DataRow,
    pub(super) row_description: RowDescription,
}

#[derive(Debug)]
pub(crate) struct UpdateMulti<'a> {
    pub(super) rewrite: &'a ShardingKeyUpdate,
    pub(super) engine: &'a mut QueryEngine,
}

impl<'a> UpdateMulti<'a> {
    /// Create new sharding key update handler.
    pub(crate) fn new(engine: &'a mut QueryEngine, rewrite: &'a ShardingKeyUpdate) -> Self {
        Self { rewrite, engine }
    }

    /// Execute sharding key update, if needed.
    pub(crate) async fn execute(
        &mut self,
        context: &mut QueryEngineContext<'_>,
        client_request: &ClientRequest,
    ) -> Result<(), Error> {
        match self.execute_internal(context, client_request).await {
            Ok(()) => Ok(()),
            Err(err) => {
                // These are recoverable with a ROLLBACK.
                if matches!(err, Error::Update(_) | Error::Execution(_)) {
                    // Drain backends and set transaction error state.
                    while self.engine.backend.has_more_messages() {
                        self.engine.read_server_message().await?;
                    }
                    if let Some(transaction) = context.transaction.as_mut() {
                        transaction.set_error();
                    }

                    self.engine
                        .error_response(context, client_request, ErrorResponse::from_err(&err))
                        .await?;
                    Ok(())
                } else {
                    // These are bad, disconnecting the client.
                    Err(err)
                }
            }
        }
    }

    /// Execute sharding key update, if needed.
    pub(super) async fn execute_internal(
        &mut self,
        context: &mut QueryEngineContext<'_>,
        client_request: &ClientRequest,
    ) -> Result<(), Error> {
        // Omnisharded tables are identical on all shards,
        // so there is no need to move rows between shards.
        if client_request.route().is_omnisharded() {
            debug!("[update] query is omnisharded");
            self.execute_original(context, client_request).await?;

            return Ok(());
        }

        let mut check = self.rewrite.check.build_request(client_request)?;
        route(self.engine, &mut check, context)?;

        // The new row is on the same shard as the old row
        // and we know this from the statement itself, e.g.
        //
        // UPDATE my_table SET shard_key = $1 WHERE shard_key = $2
        //
        // This is very likely if the number of shards is low or
        // you're using an ORM that puts all record columns
        // into the SET clause.
        //
        if self.is_same_shard(context, client_request)? {
            // Serve original request as-is.
            debug!("[update] row is on the same shard");
            self.execute_original(context, client_request).await?;

            return Ok(());
        }

        if self.move_row(context, client_request).await?.is_none() {
            // This happens, but the UPDATE's WHERE clause
            // doesn't match any rows, so this whole thing is a no-op.
            self.engine
                .fake_command_response(
                    context,
                    &client_request.messages,
                    &FakeResponse::command("UPDATE 0"),
                )
                .await?;
        }

        Ok(())
    }

    /// Delete the row from the original shard and move it to the new one.
    ///
    /// Returns `None` if no row was returned by the DELETE query.
    pub(super) async fn move_row(
        &mut self,
        context: &mut QueryEngineContext<'_>,
        client_request: &ClientRequest,
    ) -> Result<Option<()>, Error> {
        if !context.in_transaction() || !self.engine.backend.is_multishard()
        // Do this check at the last possible moment.
        // Just in case we change how transactions are
        // routed in the future.
        {
            self.engine.cleanup_backend(context).await?;
            return Err(UpdateError::TransactionRequired.into());
        }

        if self.has_destructive_on_delete_reference(context)? {
            return Err(UpdateError::ForeignKeyOnDelete.into());
        }

        let Some(row) = self.delete_and_fetch_row(context, client_request).await? else {
            return Ok(None);
        };

        let mut request = self.rewrite.build_insert_request(
            client_request,
            &row.row_description,
            &row.data_row,
        )?;
        route(self.engine, &mut request, context)?;

        debug!("[update] executing multi-shard insert/delete");

        // Check if we are allowed to do this operation by the config.
        if self.engine.backend.cluster()?.rewrite().shard_key == RewriteMode::Error {
            self.engine
                .error_response(
                    context,
                    client_request,
                    ErrorResponse::from_err(&UpdateError::Disabled),
                )
                .await?;
            return Ok(Some(()));
        }

        self.execute_request_internal(
            context,
            client_request,
            &mut request,
            self.rewrite.is_returning(),
        )
        .await?;

        self.engine
            .process_server_message(context, CommandComplete::new("UPDATE 1").message()) // We only allow to update one row at a time.
            .await?;
        self.engine
            .process_server_message(
                context,
                ReadyForQuery::in_transaction(context.in_transaction()).message(),
            )
            .await?;

        Ok(Some(()))
    }

    fn has_destructive_on_delete_reference(
        &self,
        context: &QueryEngineContext<'_>,
    ) -> Result<bool, Error> {
        let cluster = self.engine.backend.cluster()?;
        let schema = cluster.schema();
        let table = self.rewrite.target_table();

        let Some(relation) = schema.table(table, cluster.user_name(), context.params.search_path())
        else {
            return Ok(false);
        };
        let Some(sharded_table) = self.rewrite.sharded_table(cluster.sharded_tables()) else {
            return Ok(false);
        };

        Ok(schema.has_destructive_on_delete_reference(
            relation.schema(),
            &relation.name,
            &sharded_table.column,
        ))
    }

    /// Execute request and return messages to the client if forward_reply is true.
    async fn execute_request_internal(
        &mut self,
        context: &mut QueryEngineContext<'_>,
        client_request: &ClientRequest,
        internal_request: &mut ClientRequest,
        forward_reply: bool,
    ) -> Result<(), Error> {
        self.engine
            .backend
            .handle_client_request(internal_request, &mut Router::default(), false)
            .await?;

        let mut checker = ForwardCheck::new(client_request);

        while self.engine.backend.has_more_messages() {
            let message = self.engine.read_server_message().await?;
            let code = message.code();

            if code == 'E' {
                return Err(ErrorResponse::try_from(message)?.into());
            }

            if forward_reply && checker.forward(code) {
                self.engine.process_server_message(context, message).await?;
            }
        }

        Ok(())
    }

    async fn execute_original(
        &mut self,
        context: &mut QueryEngineContext<'_>,
        client_request: &ClientRequest,
    ) -> Result<(), Error> {
        // Serve original request as-is.
        self.engine
            .backend
            .handle_client_request(
                client_request,
                &mut self.engine.router,
                self.engine.streaming,
            )
            .await?;

        while self.engine.backend.has_more_messages() {
            let message = self.engine.read_server_message().await?;
            self.engine.process_server_message(context, message).await?;
        }

        Ok(())
    }

    pub(super) async fn delete_and_fetch_row(
        &mut self,
        context: &mut QueryEngineContext<'_>,
        client_request: &ClientRequest,
    ) -> Result<Option<Row>, Error> {
        let mut request = self.rewrite.delete.build_request(client_request)?;
        route(self.engine, &mut request, context)?;

        self.engine
            .backend
            .handle_client_request(&request, &mut Router::default(), false)
            .await?;

        let mut row = Row::default();
        let mut rows = 0;

        while self.engine.backend.has_more_messages() {
            let message = self.engine.read_server_message().await?;
            match message.code() {
                'D' => {
                    row.data_row = DataRow::try_from(message)?;
                    rows += 1;
                }
                'T' => row.row_description = RowDescription::try_from(message)?,
                'E' => return Err(ErrorResponse::try_from(message)?.into()),
                _ => (),
            }
        }

        match rows {
            0 => return Ok(None),
            1 => (),
            n => return Err(UpdateError::TooManyRows(n).into()),
        }

        Ok(Some(row))
    }

    /// Returns true if the new sharding key resides on the same shard
    /// as the old sharding key.
    ///
    /// This is an optimization to avoid doing a multi-shard UPDATE when
    /// we don't have to.
    pub(super) fn is_same_shard(
        &self,
        context: &QueryEngineContext<'_>,
        client_request: &ClientRequest,
    ) -> Result<bool, Error> {
        let mut check = self.rewrite.check.build_request(client_request)?;
        route(self.engine, &mut check, context)?;

        let new_shard = check.route().shard();
        let old_shard = client_request.route().shard();

        // The sharding key isn't actually being changed
        // or it maps to the same shard as before.
        Ok(new_shard == old_shard)
    }
}

/// TODO(jkaczman): this should be in a different file now that it's a cross-file helper
pub(crate) fn route(
    engine: &QueryEngine,
    request: &mut ClientRequest,
    context: &QueryEngineContext<'_>,
) -> Result<(), Error> {
    let cluster = engine.backend.cluster()?;

    let context = RouterContext::new(
        request,
        cluster,
        &*context.params,
        context.transaction(),
        context.sticky,
    )?;
    let mut router = Router::new();
    let command = router.query(context)?;
    if let Command::Query(route) = command {
        request.route = Some(route.clone());
    } else {
        return Err(UpdateError::NoRoute.into());
    }

    Ok(())
}
