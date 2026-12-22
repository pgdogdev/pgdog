//! Query hooks.
#![allow(unused_variables, dead_code)] // used in EE
use super::*;
pub(crate) mod schema;

#[derive(Debug)]
pub(crate) struct QueryEngineHooks;

impl Default for QueryEngineHooks {
    fn default() -> Self {
        Self::new()
    }
}

impl QueryEngineHooks {
    pub(super) fn new() -> Self {
        Self {}
    }

    #[expect(
        clippy::needless_pass_by_ref_mut,
        reason = "exempt because the enterprise version changes self and context"
    #[allow(
        clippy::unnecessary_wraps,
        reason = "exempt because the enterprise version can fail"
    )]
    pub(super) fn before_execution(
        &mut self,
        context: &mut QueryEngineContext<'_>,
    ) -> Result<(), Error> {
        Ok(())
    }

    #[expect(
        clippy::needless_pass_by_ref_mut,
        reason = "exempt because the enterprise version changes self"
    #[allow(
        clippy::unnecessary_wraps,
        reason = "exempt because the enterprise version can fail"
    )]
    pub(super) fn after_connected(
        &mut self,
        context: &QueryEngineContext<'_>,
        backend: &Connection,
    ) -> Result<(), Error> {
        Ok(())
    }

    #[expect(
        clippy::needless_pass_by_ref_mut,
        reason = "exempt because the enterprise version changes self"
    )]
    pub(super) fn after_execution(
        &mut self,
        context: &QueryEngineContext<'_>,
    ) -> Result<(), Error> {
        Ok(())
    }
    pub(super) fn after_execution(&mut self, context: &mut QueryEngineContext<'_>) {}

    #[expect(
        clippy::needless_pass_by_ref_mut,
        reason = "exempt because the enterprise version changes self"
    )]
    pub(super) fn on_server_message(
        &mut self,
        context: &QueryEngineContext<'_>,
        message: &Message,
    ) {
    }

    pub(super) fn on_engine_error(
        &self,
        context: &QueryEngineContext<'_>,
        error: &ErrorResponse,
    ) {
    }
}
