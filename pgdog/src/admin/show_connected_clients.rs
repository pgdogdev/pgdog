use super::prelude::*;
use crate::frontend::comms::comms;

pub(crate) struct ShowConnectedClients;

#[async_trait]
impl Command for ShowConnectedClients {
    fn name(&self) -> String {
        "SHOW CONNECTED_CLIENTS".into()
    }

    fn parse(_: &str) -> Result<Self, Error> {
        Ok(Self)
    }

    async fn execute(&self) -> Result<Vec<Message>, Error> {
        let description = RowDescription::new(&[Field::bigint("connected_clients")]);
        let mut row = DataRow::new();
        row.add(comms().clients_len());
        Ok(vec![description.message(), row.message()])
    }
}
