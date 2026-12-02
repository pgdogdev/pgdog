use std::borrow::Borrow;
use std::hash::{Hash, Hasher};

use pgdog_stats::User;

use super::user_key::UserKey;

/// Borrowed key for looking up a user and database in a map keyed by [`User`].
pub(super) struct UserRef<'a> {
    user: &'a str,
    database: &'a str,
}

impl<'a> UserRef<'a> {
    pub(super) fn new(user: &'a impl UserKey) -> Self {
        Self {
            user: user.user(),
            database: user.database(),
        }
    }
}

impl UserKey for UserRef<'_> {
    fn user(&self) -> &str {
        self.user
    }

    fn database(&self) -> &str {
        self.database
    }
}

impl<'a> AsRef<dyn UserKey + 'a> for UserRef<'a> {
    fn as_ref(&self) -> &(dyn UserKey + 'a) {
        self
    }
}

impl From<UserRef<'_>> for User {
    fn from(user: UserRef<'_>) -> Self {
        Self {
            user: user.user.to_owned(),
            database: user.database.to_owned(),
        }
    }
}

impl<'a> Borrow<dyn UserKey + 'a> for User {
    fn borrow(&self) -> &(dyn UserKey + 'a) {
        self
    }
}

impl Hash for dyn UserKey + '_ {
    fn hash<H: Hasher>(&self, state: &mut H) {
        // Match the field order in User's derived Hash implementation.
        self.user().hash(state);
        self.database().hash(state);
    }
}

impl PartialEq for dyn UserKey + '_ {
    fn eq(&self, other: &Self) -> bool {
        self.user() == other.user() && self.database() == other.database()
    }
}

impl Eq for dyn UserKey + '_ {}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;

    use super::*;

    #[test]
    fn borrowed_lookup_matches_owned_key() {
        let users: HashMap<User, _> = HashMap::from([
            (UserRef::new(&("alice", "alice")).into(), 1),
            (UserRef::new(&("alice", "other_db")).into(), 2),
        ]);

        assert_eq!(users.get(UserRef::new(&("alice", None)).as_ref()), Some(&1));
        assert_eq!(
            users.get(UserRef::new(&("alice", Some("other_db"))).as_ref()),
            Some(&2),
        );
        assert_eq!(users.get(UserRef::new(&("bob", "alice")).as_ref()), None);
    }
}
