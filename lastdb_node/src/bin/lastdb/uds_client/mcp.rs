//! Owner socket requests made for a local MCP client.

use super::{build_check, percent_encode, query_string, Client};
use lastdb_api::route::GetSchemaRoute;
use lastdb_api::{DatabaseScopeQuery, Error, Route, SchemaDetailReply};

impl Client {
    /// Distinguish MCP calls from interactive CLI commands in `lastdb ops`.
    #[must_use]
    pub(crate) fn for_mcp(mut self) -> Self {
        self.client_name = "lastdb-mcp";
        self
    }

    /// A schema name, including any namespace separator, is one path component.
    pub(crate) fn get_schema(
        &self,
        name: &str,
        scope: &DatabaseScopeQuery,
    ) -> Result<SchemaDetailReply, Error> {
        build_check::check::<GetSchemaRoute>(self)?;
        let path = GetSchemaRoute::PATH.replace("{name}", &percent_encode(name));
        self.send_to::<GetSchemaRoute>(scope, &path, &query_string(scope)?, None)
    }
}
