use std::path::{Path, PathBuf};

use zeroize::Zeroizing;

/// Where a backend's or lease lender's credential comes from, read afresh at
/// every use. The connector's own environment is never a source (ruling
/// claude-connector-token-credential).
pub trait TokenSource: Send + Sync {
    /// The token, or `None` when there is none or it is empty.
    fn read(&self) -> Option<Zeroizing<String>>;
    /// What `config check` names when `read` has no token.
    fn missing(&self) -> &'static str {
        "token_credential"
    }
}

/// A token in a file named by a systemd credential: the file
/// `$CREDENTIALS_DIRECTORY/<name>`, read on every call so a rotated credential
/// is picked up by the next use.
pub struct CredentialTokenSource {
    directory: Option<PathBuf>,
    name: String,
    /// The configuration field `missing` names when the credential is absent.
    field: &'static str,
}

impl CredentialTokenSource {
    /// The credential `name` under the directory systemd names in
    /// `CREDENTIALS_DIRECTORY`; with no such variable the source has no token.
    /// The variable names a directory, never a token.
    pub fn from_environment(name: impl Into<String>) -> Self {
        Self {
            directory: std::env::var_os("CREDENTIALS_DIRECTORY").map(PathBuf::from),
            name: name.into(),
            field: "token_credential",
        }
    }

    /// The same source, naming `field` when its credential is absent.
    pub fn for_field(mut self, field: &'static str) -> Self {
        self.field = field;
        self
    }

    pub fn in_directory(directory: impl Into<PathBuf>, name: impl Into<String>) -> Self {
        Self {
            directory: Some(directory.into()),
            name: name.into(),
            field: "token_credential",
        }
    }

    pub(crate) fn in_optional_directory(directory: Option<&Path>, name: impl Into<String>) -> Self {
        Self {
            directory: directory.map(Path::to_path_buf),
            name: name.into(),
            field: "token_credential",
        }
    }
}

impl TokenSource for CredentialTokenSource {
    fn read(&self) -> Option<Zeroizing<String>> {
        let directory = self.directory.as_ref()?;
        let mut token = Zeroizing::new(std::fs::read_to_string(directory.join(&self.name)).ok()?);
        let trimmed = token.trim_end_matches(['\r', '\n']).len();
        token.truncate(trimmed);
        (!token.is_empty()).then_some(token)
    }

    /// No directory at all is the unit's environment lacking its credentials,
    /// which is not the same fault as a credential the directory lacks.
    fn missing(&self) -> &'static str {
        if self.directory.is_none() {
            "credentials_directory"
        } else {
            self.field
        }
    }
}

/// Checks whether `source` yields a non-empty credential without leaking it.
pub(crate) fn credential_ready(source: &dyn TokenSource) -> Result<(), &'static str> {
    match source.read() {
        Some(_) => Ok(()),
        None => Err(source.missing()),
    }
}
