use super::*;
use smallvec::SmallVec;

/// A request executed on a server connection: simple-protocol queries,
/// or an extended-protocol message batch ending in a Sync.
#[derive(Debug, Clone)]
pub(crate) struct ServerRequest {
    /// Protocol messages to send.
    pub(super) messages: Vec<ProtocolMessage>,
    /// Number of ReadyForQuery messages that complete the request.
    pub(super) expected: usize,
}

impl ServerRequest {
    fn from_queries(queries: impl ExactSizeIterator<Item = Query>) -> Self {
        Self {
            expected: queries.len(),
            messages: queries.map(ProtocolMessage::Query).collect(),
        }
    }

    /// Anonymous extended-protocol query with parameters encoded using the text format.
    pub(crate) fn parameterized(query: &str, params: &[BindParameter]) -> Self {
        Self {
            messages: vec![
                Parse::new_anonymous(query).into(),
                Bind::new_params_codes("", params, &[Format::Text]).into(),
                Execute::new().into(),
                ProtocolMessage::from(Sync::new()),
            ],
            expected: 1,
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
            expected: 1,
        }
    }
}

impl From<Vec<Query>> for ServerRequest {
    fn from(queries: Vec<Query>) -> Self {
        Self::from_queries(queries.into_iter())
    }
}

impl From<SmallVec<[Query; 2]>> for ServerRequest {
    fn from(queries: SmallVec<[Query; 2]>) -> Self {
        Self::from_queries(queries.into_iter())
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
