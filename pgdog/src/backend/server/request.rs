use super::*;

use crate::net::{
    Bind, Execute, Parse, Query,
    bind::{Format, Parameter},
};

/// A complete request executed on a server connection.
#[derive(Debug, Clone)]
pub(crate) struct ServerRequest {
    pub(super) messages: Vec<ProtocolMessage>,
    pub(super) expected_rfq: usize,
}

impl ServerRequest {
    /// Anonymous extended-protocol query with text-format parameters.
    pub(crate) fn parameterized(query: &str, params: &[Parameter]) -> Self {
        Self {
            messages: vec![
                Parse::new_anonymous(query).into(),
                Bind::new_params_codes("", params, &[Format::Text]).into(),
                Execute::new().into(),
                ProtocolMessage::from(Sync::new()),
            ],
            expected_rfq: 1,
        }
    }
}

impl From<&str> for ServerRequest {
    fn from(query: &str) -> Self {
        Query::new(query).into()
    }
}

impl From<String> for ServerRequest {
    fn from(query: String) -> Self {
        Query::new(query).into()
    }
}

impl From<&String> for ServerRequest {
    fn from(query: &String) -> Self {
        Query::new(query).into()
    }
}

impl From<Query> for ServerRequest {
    fn from(query: Query) -> Self {
        Self {
            messages: vec![ProtocolMessage::Query(query)],
            expected_rfq: 1,
        }
    }
}

impl From<Vec<Query>> for ServerRequest {
    fn from(queries: Vec<Query>) -> Self {
        Self {
            expected_rfq: queries.len(),
            messages: queries.into_iter().map(ProtocolMessage::Query).collect(),
        }
    }
}

impl From<&[Query]> for ServerRequest {
    fn from(queries: &[Query]) -> Self {
        queries.to_vec().into()
    }
}

impl<const N: usize> From<&[Query; N]> for ServerRequest {
    fn from(queries: &[Query; N]) -> Self {
        queries.as_slice().into()
    }
}

impl From<&Vec<Query>> for ServerRequest {
    fn from(queries: &Vec<Query>) -> Self {
        queries.clone().into()
    }
}
