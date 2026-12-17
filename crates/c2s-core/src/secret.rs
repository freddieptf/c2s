//! Where connection details come from, and a value type that stays out of logs.
//!
//! A secret is named by the environment variable or the file that holds it,
//! and is read again each time a connection is opened, so that a rotated
//! password is picked up without a restart.

use std::fmt;

/// A value that must not reach a log. It prints as `***`, and its text is
/// only available through [`Secret::expose`].
#[derive(Clone, PartialEq)]
pub struct Secret(String);

impl Secret {
    pub fn new(value: impl Into<String>) -> Self {
        Self(value.into())
    }

    pub fn expose(&self) -> &str {
        &self.0
    }
}

impl fmt::Debug for Secret {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("Secret(***)")
    }
}

/// Where a secret is kept. Printing it shows the name, never the value.
#[derive(Clone, Debug, PartialEq)]
pub enum SecretRef {
    /// An environment variable.
    Env(String),
    /// A file, such as a Docker or Kubernetes secret. A final line break is
    /// not part of the value.
    File(String),
}

impl SecretRef {
    pub fn read(&self) -> Result<Secret, String> {
        let value = match self {
            SecretRef::Env(name) => {
                std::env::var(name).map_err(|_| format!("{name} is not set"))?
            }
            SecretRef::File(path) => {
                if too_open(path) {
                    log::warn!("{path} can be read by others, which a secret should not be");
                }
                let text = std::fs::read_to_string(path).map_err(|e| describe(path, &e))?;
                text.trim_end_matches(['\r', '\n']).to_string()
            }
        };
        match value.is_empty() {
            true => Err(format!("{} is empty", self.name())),
            false => Ok(Secret(value)),
        }
    }

    fn name(&self) -> &str {
        match self {
            SecretRef::Env(name) | SecretRef::File(name) => name,
        }
    }
}

/// An error for a file, without anything from inside it.
fn describe(path: &str, error: &std::io::Error) -> String {
    format!("cannot read {path}: {}", error.kind())
}

/// Whether a file can be read by its group or by everyone.
pub fn too_open(path: &str) -> bool {
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        std::fs::metadata(path).is_ok_and(|m| m.permissions().mode() & 0o044 != 0)
    }
    #[cfg(not(unix))]
    {
        let _ = path;
        false
    }
}

/// The address of a server and the credentials for it. The address may hold
/// the user and password itself; `user` and `password` keep them apart, so
/// that the address can be logged and the password can be rotated alone.
#[derive(Clone, Debug, PartialEq)]
pub struct Endpoint {
    pub url: SecretRef,
    pub user: Option<SecretRef>,
    pub password: Option<SecretRef>,
}

/// An [`Endpoint`] read now.
#[derive(Debug)]
pub struct Resolved {
    pub url: Secret,
    pub user: Option<Secret>,
    pub password: Option<Secret>,
}

impl Endpoint {
    pub fn read(&self) -> Result<Resolved, String> {
        let read = |secret: &Option<SecretRef>| secret.as_ref().map(SecretRef::read).transpose();
        Ok(Resolved {
            url: self.url.read()?,
            user: read(&self.user)?,
            password: read(&self.password)?,
        })
    }
}

/// A client certificate and its private key, as PEM.
pub type Identity = (Vec<u8>, Vec<u8>);

/// Certificates for a TLS connection, as PEM files.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct TlsFiles {
    /// Certificates to trust besides the system's.
    pub ca_file: Option<String>,
    /// The client's own certificate and its private key, for servers that
    /// ask for one. Both or neither.
    pub client_cert_file: Option<String>,
    pub client_key_file: Option<String>,
}

impl TlsFiles {
    pub fn check(&self) -> Result<(), String> {
        match (&self.client_cert_file, &self.client_key_file) {
            (Some(_), None) | (None, Some(_)) => {
                Err("`client_cert_file` and `client_key_file` go together".into())
            }
            _ => Ok(()),
        }
    }

    pub fn ca(&self) -> Result<Option<Vec<u8>>, String> {
        self.ca_file.as_deref().map(read_pem).transpose()
    }

    /// The certificate and the private key.
    pub fn identity(&self) -> Result<Option<Identity>, String> {
        let (Some(cert), Some(key)) = (&self.client_cert_file, &self.client_key_file) else {
            return Ok(None);
        };
        if too_open(key) {
            log::warn!("{key} can be read by others, which a private key should not be");
        }
        Ok(Some((read_pem(cert)?, read_pem(key)?)))
    }
}

fn read_pem(path: &str) -> Result<Vec<u8>, String> {
    std::fs::read(path).map_err(|e| describe(path, &e))
}

/// How to reach a server: its address, who to be, and which certificates to use.
#[derive(Clone, Debug, PartialEq)]
pub struct Connection {
    pub endpoint: Endpoint,
    pub tls: TlsFiles,
}

#[cfg(test)]
mod tests {
    use super::*;

    fn scratch(name: &str, text: &str, mode: u32) -> String {
        use std::os::unix::fs::PermissionsExt;
        let path = std::env::temp_dir().join(format!("c2s-secret-{}-{name}", std::process::id()));
        std::fs::write(&path, text).unwrap();
        std::fs::set_permissions(&path, std::fs::Permissions::from_mode(mode)).unwrap();
        path.to_string_lossy().into_owned()
    }

    #[test]
    fn a_secret_never_prints() {
        let secret = Secret::new("hunter2");
        assert_eq!(format!("{secret:?}"), "Secret(***)");
        assert_eq!(format!("{:?}", Some(&secret)), "Some(Secret(***))");
        assert_eq!(secret.expose(), "hunter2");
    }

    #[test]
    fn a_file_is_read_without_its_line_break() {
        let path = scratch("line", "hunter2\n", 0o600);
        assert_eq!(
            SecretRef::File(path.clone()).read().unwrap().expose(),
            "hunter2"
        );
        std::fs::write(&path, "two\r\nlines\n").unwrap();
        let read = SecretRef::File(path.clone()).read().unwrap();
        assert_eq!(read.expose(), "two\r\nlines");
        std::fs::remove_file(path).unwrap();
    }

    #[test]
    fn a_changed_file_is_read_again() {
        let path = scratch("rotate", "old", 0o600);
        let secret = SecretRef::File(path.clone());
        assert_eq!(secret.read().unwrap().expose(), "old");
        std::fs::write(&path, "new").unwrap();
        assert_eq!(secret.read().unwrap().expose(), "new");
        std::fs::remove_file(path).unwrap();
    }

    #[test]
    fn what_is_missing_is_named_and_nothing_else() {
        let missing = SecretRef::Env("C2S_SURELY_NOT_SET".into()).read();
        assert_eq!(missing.unwrap_err(), "C2S_SURELY_NOT_SET is not set");
        let path = scratch("empty", "\n", 0o600);
        assert!(SecretRef::File(path.clone())
            .read()
            .unwrap_err()
            .ends_with("is empty"));
        std::fs::remove_file(&path).unwrap();
        let gone = SecretRef::File(path.clone()).read().unwrap_err();
        assert_eq!(gone, format!("cannot read {path}: entity not found"));
    }

    #[test]
    fn files_others_can_read_are_noticed() {
        let open = scratch("open", "x", 0o644);
        let private = scratch("private", "x", 0o600);
        assert!(too_open(&open));
        assert!(!too_open(&private));
        assert!(!too_open("/no/such/file"));
        std::fs::remove_file(open).unwrap();
        std::fs::remove_file(private).unwrap();
    }

    #[test]
    fn an_endpoint_reads_each_part_when_asked() {
        let path = scratch("password", "pw\n", 0o600);
        let endpoint = Endpoint {
            url: SecretRef::File(scratch("url", "http://host/db", 0o600)),
            user: None,
            password: Some(SecretRef::File(path.clone())),
        };
        let read = endpoint.read().unwrap();
        assert_eq!(read.url.expose(), "http://host/db");
        assert_eq!(read.password.unwrap().expose(), "pw");
        assert!(read.user.is_none());
        assert!(!format!("{endpoint:?}").contains("pw\n"));
    }

    #[test]
    fn a_client_certificate_needs_its_key() {
        let both = TlsFiles {
            client_cert_file: Some("c.pem".into()),
            client_key_file: Some("k.pem".into()),
            ..Default::default()
        };
        assert!(both.check().is_ok());
        let one = TlsFiles {
            client_cert_file: Some("c.pem".into()),
            ..Default::default()
        };
        assert!(one.check().is_err());
        assert!(TlsFiles::default().check().is_ok());
    }
}
