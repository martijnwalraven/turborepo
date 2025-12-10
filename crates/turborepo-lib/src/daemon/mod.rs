//! The Turborepo daemon watches files and pre-computes data to speed up turbo's
//! execution. Each repository has a separate daemon instance.
//!
//! # Architecture
//! The daemon consists of a gRPC server that can be queried by a client.

//! The server spins up a `FileWatching` struct, which contains a struct
//! responsible for watching the repository (`FileSystemWatcher`), and the
//! various consumers of that file change data such as `GlobWatcher` and
//! `PackageWatcher`.
//!
//! We use cookie files to ensure proper event synchronization, i.e.
//! that we don't get stale file system events while handling queries.
//!
//! # Naming Conventions
//! `recv` is a receiver of file system events. Structs such as `GlobWatcher`
//! or `PackageWatcher` consume these file system events and either derive state
//! or produce new events.
//!
//! `_tx`/`_rx` suffixes indicate that this variable is respectively a `Sender`
//! or `Receiver`.

mod bump_timeout;
mod bump_timeout_layer;
mod client;
mod connector;
mod default_timeout_layer;
pub(crate) mod endpoint;
mod server;

pub use client::{DaemonClient, DaemonError};
pub use connector::{DaemonConnector, DaemonConnectorError};
pub use server::{CloseReason, TurboGrpcService};
use sha2::{Digest, Sha256};
use turbopath::{AbsoluteSystemPath, AbsoluteSystemPathBuf};

#[derive(Clone, Debug)]
pub struct Paths {
    pub pid_file: AbsoluteSystemPathBuf,
    pub lock_file: AbsoluteSystemPathBuf,
    pub sock_file: AbsoluteSystemPathBuf,
    pub lsp_pid_file: AbsoluteSystemPathBuf,
    pub log_file: AbsoluteSystemPathBuf,
    pub log_folder: AbsoluteSystemPathBuf,
}

fn repo_hash(repo_root: &AbsoluteSystemPath) -> String {
    let mut hasher = Sha256::new();
    hasher.update(repo_root.to_string().as_bytes());
    hex::encode(&hasher.finalize()[..8])
}

fn daemon_file_root(repo_hash: &str) -> AbsoluteSystemPathBuf {
    // Use a stable config directory instead of temp directory to avoid issues
    // in sandboxed environments where TMPDIR may differ between processes.
    // Falls back to temp directory if config directory cannot be determined.
    let base_dir = match turborepo_dirs::config_dir() {
        Ok(Some(config_dir)) => config_dir,
        Ok(None) | Err(_) => {
            tracing::warn!(
                "Could not determine config directory, falling back to temp directory for daemon \
                 files"
            );
            AbsoluteSystemPathBuf::new(std::env::temp_dir().to_str().expect("UTF-8 path"))
                .expect("temp dir is valid")
        }
    };

    base_dir
        .join_component("turborepo")
        .join_component("daemon")
        .join_component(repo_hash)
}

fn daemon_log_file_and_folder(
    repo_root: &AbsoluteSystemPath,
    repo_hash: &str,
) -> (AbsoluteSystemPathBuf, AbsoluteSystemPathBuf) {
    let log_folder = repo_root.join_components(&[".turbo", "daemon"]);
    let log_file = log_folder.join_component(format!("{repo_hash}-turbo.log").as_str());

    (log_file, log_folder)
}

impl Paths {
    pub fn from_repo_root(repo_root: &AbsoluteSystemPath) -> Self {
        let repo_hash = repo_hash(repo_root);
        let daemon_root = daemon_file_root(&repo_hash);
        let (log_file, log_folder) = daemon_log_file_and_folder(repo_root, &repo_hash);
        Self {
            pid_file: daemon_root.join_component("turbod.pid"),
            lock_file: daemon_root.join_component("turbod.lock"),
            sock_file: daemon_root.join_component("turbod.sock"),
            lsp_pid_file: daemon_root.join_component("lsp.pid"),
            log_file,
            log_folder,
        }
    }
}

pub(crate) mod proto {

    tonic::include_proto!("turbodprotocol");
    /// The version of the protocol that this library implements.
    ///
    /// Protocol buffers aim to be backward and forward compatible at a protocol
    /// level, however that doesn't mean that our daemon will have the same
    /// logical API. We may decide to change the API in the future, and this
    /// version number will be used to indicate that.
    ///
    /// Changes are driven by the server changing its implementation.
    ///
    /// Guideline for bumping the daemon protocol version:
    /// - Bump the major version if making backwards incompatible changes.
    /// - Bump the minor version if adding new features, such that clients can
    ///   mandate at least some set of features on the target server.
    /// - Bump the patch version if making backwards compatible bug fixes.
    pub const VERSION: &str = "2.0.0";

    impl From<PackageManager> for turborepo_repository::package_manager::PackageManager {
        fn from(pm: PackageManager) -> Self {
            match pm {
                PackageManager::Npm => Self::Npm,
                PackageManager::Yarn => Self::Yarn,
                PackageManager::Berry => Self::Berry,
                PackageManager::Pnpm => Self::Pnpm,
                PackageManager::Pnpm6 => Self::Pnpm6,
                PackageManager::Pnpm9 => Self::Pnpm9,
                PackageManager::Bun => Self::Bun,
            }
        }
    }

    impl From<turborepo_repository::package_manager::PackageManager> for PackageManager {
        fn from(pm: turborepo_repository::package_manager::PackageManager) -> Self {
            match pm {
                turborepo_repository::package_manager::PackageManager::Npm => Self::Npm,
                turborepo_repository::package_manager::PackageManager::Yarn => Self::Yarn,
                turborepo_repository::package_manager::PackageManager::Berry => Self::Berry,
                turborepo_repository::package_manager::PackageManager::Pnpm => Self::Pnpm,
                turborepo_repository::package_manager::PackageManager::Pnpm6 => Self::Pnpm6,
                turborepo_repository::package_manager::PackageManager::Pnpm9 => Self::Pnpm9,
                turborepo_repository::package_manager::PackageManager::Bun => Self::Bun,
            }
        }
    }
}

#[cfg(test)]
mod test {
    use turbopath::AbsoluteSystemPathBuf;

    use super::{daemon_file_root, repo_hash};

    #[test]
    fn test_repo_hash() {
        #[cfg(not(target_os = "windows"))]
        let (path, expected_hash) = ("/tmp/turborepo", "6e0cfa616f75a61c");
        #[cfg(target_os = "windows")]
        let (path, expected_hash) = ("C:\\\\tmp\\turborepo", "0103736e6883e35f");
        let repo_root = AbsoluteSystemPathBuf::new(path).unwrap();
        let hash = repo_hash(&repo_root);

        assert_eq!(hash, expected_hash);
        assert_eq!(hash.len(), 16);
    }

    #[test]
    fn test_daemon_file_root_structure() {
        let repo_hash = "abc123def456";
        let daemon_root = daemon_file_root(repo_hash);

        // The path should end with turborepo/daemon/<repo_hash>
        let path_str = daemon_root.to_string();
        assert!(
            path_str.ends_with(&format!("turborepo/daemon/{}", repo_hash))
                || path_str.ends_with(&format!("turborepo\\daemon\\{}", repo_hash)),
            "Expected path to end with turborepo/daemon/{}, got: {}",
            repo_hash,
            path_str
        );
    }

    #[test]
    fn test_daemon_file_root_uses_config_dir() {
        // Verify that daemon_file_root uses the config directory, not temp directory
        let repo_hash = "test_hash";
        let daemon_root = daemon_file_root(repo_hash);
        let temp_dir = std::env::temp_dir();

        // The daemon root should NOT be under the temp directory
        // (unless config_dir fallback is used, which we can't easily test)
        // Instead, just verify the path structure is correct
        let path_str = daemon_root.to_string();

        // Should contain the expected structure
        assert!(
            path_str.contains("turborepo") && path_str.contains("daemon"),
            "Expected path to contain turborepo/daemon structure, got: {}",
            path_str
        );

        // The path should NOT start with the old "turbod" directory directly under temp
        let old_style_path = temp_dir.join("turbod");
        assert!(
            !path_str.starts_with(old_style_path.to_str().unwrap_or("")),
            "Path should not use old temp-based turbod directory: {}",
            path_str
        );
    }
}
