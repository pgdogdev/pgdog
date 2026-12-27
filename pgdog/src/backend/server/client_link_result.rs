use super::*;

#[derive(Debug, Clone, Default)]
pub(crate) struct ClientLinkResult {
    pub(crate) executed_stmts: usize,
}

impl ClientLinkResult {
    pub(super) fn parse(messages: &[Message]) -> Self {
        let mut executed_stmts = 0;

        for message in messages {
            if message.code() == 'C' {
                executed_stmts += 1
            }
        }

        Self { executed_stmts }
    }
}
