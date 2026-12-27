#[derive(Debug, Clone, Default)]
pub(crate) struct ConnectResult {
    pub(crate) is_read: Option<bool>,
}

impl ConnectResult {
    pub(crate) fn new(is_read: bool) -> Self {
        Self {
            is_read: Some(is_read),
        }
    }

    pub(crate) fn connected_to_primary(&self) -> bool {
        self.is_read == Some(false)
    }
}
