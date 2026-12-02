use std::{
    collections::BTreeMap,
    fmt::Display,
    ops::Deref,
    sync::{Arc, LazyLock},
};

use pg_internals::guc::normalize_datestyle;

use crate::{
    net::{Error, Parameter},
    stats::memory::MemoryUsage,
};

use super::{
    KnownParameter, ParameterName, ParameterNameRef, ParameterValue, SESSION_AUTHORIZATION,
    hash_parameters, is_session_authorization, is_session_identity, is_untracked,
};

#[derive(Default, Debug, Clone, PartialEq)]
pub(crate) struct Parameters {
    parameters: BTreeMap<ParameterName, ParameterValue>,
    hash: u64,
    known: [Option<ParameterValue>; KnownParameter::ALL.len()],
}
/// Parameters we return to admin clients to make this seem
/// like a legitimate PostgreSQL connection.
pub(crate) static ADMIN_PARAMETERS: LazyLock<Arc<Parameters>> = LazyLock::new(|| {
    Arc::new(Parameters::from(
        &[
            ("server_name", "PgDog"),
            ("server_encoding", "UTF8"),
            ("client_encoding", "UTF8"),
            (
                "server_version",
                concat!(env!("CARGO_PKG_VERSION"), " (PgDog)"),
            ),
            ("standard_conforming_strings", "on"),
        ][..],
    ))
});

impl Deref for Parameters {
    type Target = BTreeMap<ParameterName, ParameterValue>;

    fn deref(&self) -> &Self::Target {
        &self.parameters
    }
}

impl Parameters {
    /// Add the server's DateStyle if the client didn't supply one, and normalize
    /// the client's DateStyle against the server's, like PostgreSQL does at startup.
    /// We'll use DateStyle to normalize and RESET without talking to the server again.
    pub(crate) fn set_server_defaults(&mut self, server_params: &Parameters) {
        let Some(server) = server_params
            .get("DateStyle")
            .and_then(ParameterValue::as_str)
        else {
            return;
        };
        let value = match self.get("DateStyle").and_then(ParameterValue::as_str) {
            Some(client) => normalize_datestyle(client, server, server).ok(),
            None => Some(server.to_owned()),
        };
        if let Some(value) = value {
            self.insert("DateStyle", value);
        }
    }

    pub(crate) fn get_known(&self, known: KnownParameter) -> Option<&ParameterValue> {
        self.known[known.index()].as_ref()
    }

    /// Look up a parameter by name without allocating.
    pub(crate) fn get(&self, name: impl AsRef<str>) -> Option<&ParameterValue> {
        self.parameters.get(ParameterNameRef::new(name.as_ref()))
    }

    /// Check whether a parameter exists without allocating.
    pub(crate) fn contains_key(&self, name: impl AsRef<str>) -> bool {
        self.parameters
            .contains_key(ParameterNameRef::new(name.as_ref()))
    }

    /// Get a string parameter, or report that it is missing.
    pub(crate) fn get_required(&self, name: &str) -> Result<&str, Error> {
        self.get(name)
            .and_then(ParameterValue::as_str)
            .ok_or_else(|| Error::MissingParameter(name.into()))
    }

    /// Get a string parameter, falling back to the supplied default.
    pub(crate) fn get_default<'a>(&'a self, name: &str, default: &'a str) -> &'a str {
        self.get(name)
            .and_then(ParameterValue::as_str)
            .unwrap_or(default)
    }

    /// Get the startup user and database. The user defaults to `postgres`,
    /// and the database defaults to the user.
    pub(crate) fn user_database(&self) -> (&str, &str) {
        let user = self.get_default("user", "postgres");
        let database = self.get_default("database", user);

        (user, database)
    }

    /// The client's value for a parameter that pgdog syncs to the server.
    pub(crate) fn tracked_value(&self, name: &str) -> Option<&ParameterValue> {
        if is_untracked(name) {
            None
        } else {
            self.get(name)
        }
    }

    /// Create new parameters store from values.
    pub(crate) fn new(values: impl IntoIterator<Item = (String, ParameterValue)>) -> Self {
        let parameters: BTreeMap<_, _> = values
            .into_iter()
            .map(|(name, value)| (ParameterName::new(name), value))
            .collect();
        let mut parameters = Self {
            parameters,
            ..Default::default()
        };
        parameters.update_derived();

        parameters
    }

    /// Insert a parameter into the store, returning previous value if
    /// the parameter exists.
    pub(crate) fn insert(
        &mut self,
        name: impl AsRef<str>,
        value: impl Into<ParameterValue>,
    ) -> Option<ParameterValue> {
        let name = ParameterName::new(name.as_ref());
        let existing = self.parameters.insert(name, value.into());
        self.update_derived();
        existing
    }

    /// Remove a parameter from the store, recomputing the hash if necessary.
    pub(crate) fn remove(&mut self, name: impl AsRef<str>) -> Option<ParameterValue> {
        if let Some(exists) = self.parameters.remove(ParameterNameRef::new(name.as_ref())) {
            self.update_derived();
            Some(exists)
        } else {
            None
        }
    }

    /// Remove multiple parameters from the store.
    pub(crate) fn remove_many<'a>(&'a mut self, names: impl IntoIterator<Item = &'a str>) {
        for name in names.into_iter() {
            self.parameters.remove(ParameterNameRef::new(name));
        }
        self.update_derived();
    }

    /// Compare hashes to quickly check if the two parameter stores
    /// are identical.
    ///
    /// This data structure makes modifications expensive, in order
    /// to make comparisons like this one very very cheap.
    pub(crate) fn identical(&self, other: &Self) -> bool {
        self.hash == other.hash
    }

    /// Reset parameters.
    pub(crate) fn clear(&mut self) {
        self.parameters.clear();
        self.hash = 0;
        self.known = Default::default();
    }

    /// Drop every parameter except `role` and `session_authorization`.
    pub(super) fn retain_session_identity(&mut self) {
        self.parameters
            .retain(|name, _| is_session_identity(name.as_str()));
        self.update_derived();
    }

    /// This role will be set on the server connection
    /// with SET ROLE.
    pub(crate) fn set_role(&mut self, value: &str) {
        self.insert("role", value);
    }

    /// Copy parameters from other into self, recomputing the hash.
    pub(super) fn extend(&mut self, other: Self) {
        if !other.parameters.is_empty() {
            self.parameters.extend(other.parameters);
            self.update_derived();
        }
    }

    fn update_derived(&mut self) {
        self.hash = hash_parameters(self.parameters.iter());

        for known in KnownParameter::ALL {
            self.known[known.index()] = self
                .parameters
                .get(ParameterNameRef::new(known.name()))
                .cloned();
        }
    }

    /// All parameters, `session_authorization` first: setting it
    /// clears the role, so it has to be applied before `role`.
    pub(super) fn apply_order(&self) -> impl Iterator<Item = (&ParameterName, &ParameterValue)> {
        self.parameters
            .get_key_value(ParameterNameRef::new(SESSION_AUTHORIZATION))
            .into_iter()
            .chain(
                self.parameters
                    .iter()
                    .filter(|(name, _)| !is_session_authorization(name.as_str())),
            )
    }

    /// Get parameters we should be updating on the server/client
    /// during synchronization, in the order they should be applied.
    pub(super) fn tracked(&self) -> impl Iterator<Item = (&ParameterName, &ParameterValue)> {
        self.apply_order()
            .filter(|(name, _)| !is_untracked(name.as_str()))
    }

    /// Delete all parameters and copy parameters from other,
    /// recomputing the hash.
    pub(super) fn restore_from(&mut self, other: &Self) {
        self.parameters.clone_from(&other.parameters);
        self.update_derived();
    }
}

impl<'a> From<&'a [(&'a str, &'a str)]> for Parameters {
    fn from(params: &[(&'a str, &'a str)]) -> Self {
        let mut parameters = Self::default();
        for (name, value) in params {
            parameters.insert(name, *value);
        }

        parameters
    }
}

impl Display for Parameters {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let output = self
            .iter()
            .map(|(name, value)| format!("{name}={value}"))
            .collect::<Vec<_>>()
            .join(", ");
        write!(f, "{output}")
    }
}

impl MemoryUsage for Parameters {
    fn memory_usage(&self) -> usize {
        self.parameters.memory_usage() + self.hash.memory_usage()
    }
}

impl From<Vec<Parameter>> for Parameters {
    fn from(params: Vec<Parameter>) -> Self {
        Self::new(params.into_iter().map(|param| (param.name, param.value)))
    }
}

impl From<&Parameters> for Vec<Parameter> {
    fn from(params: &Parameters) -> Self {
        params
            .iter()
            .map(|(name, value)| Parameter {
                name: name.as_str().to_owned(),
                value: value.clone(),
            })
            .collect()
    }
}
