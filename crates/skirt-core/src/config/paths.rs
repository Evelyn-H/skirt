//! config and cache directory resolution.

use std::ffi::OsString;
use std::path::{Path, PathBuf};

use etcetera::BaseStrategy;

/// directory name in the platform base dirs.
const APP_DIR: &str = "skirt";
/// config dir env var override .
const CONFIG_ENV: &str = "SKIRT_CONFIG";
/// cache dir env var override.
const CACHE_ENV: &str = "SKIRT_CACHE";

// config filenames
const SERVICES_FILE: &str = "services.toml";
const TUNNELS_FILE: &str = "tunnels.toml";
const IDENTITY_FILE: &str = "identity.toml";

#[derive(Debug, thiserror::Error)]
pub enum DirsError {
    #[error("could not locate the home directory")]
    NoHome,
}

/// resolved config and cache directories.
#[derive(Debug, Clone)]
pub struct Dirs {
    config: PathBuf,
    cache: PathBuf,
}

impl Dirs {
    /// resolves dirs from the config flag, env vars, and platform defaults (in that order).
    pub fn from_env(config_flag: Option<PathBuf>) -> Result<Self, DirsError> {
        let env = |k: &str| std::env::var_os(k);
        let config = resolve(Repo::Config, config_flag, env)?;
        let cache = resolve(Repo::Cache, None, env)?;
        Ok(Self { config, cache })
    }

    pub fn config(&self) -> &Path {
        &self.config
    }

    pub fn cache(&self) -> &Path {
        &self.cache
    }

    pub fn services_file(&self) -> PathBuf {
        self.config.join(SERVICES_FILE)
    }

    pub fn tunnels_file(&self) -> PathBuf {
        self.config.join(TUNNELS_FILE)
    }

    pub fn identity_file(&self) -> PathBuf {
        self.config.join(IDENTITY_FILE)
    }
}

/// resolves the cache dir from env and the platform default.
pub fn cache_dir_from_env() -> Result<PathBuf, DirsError> {
    resolve(Repo::Cache, None, |k| std::env::var_os(k))
}

#[derive(Debug, Clone, Copy)]
enum Repo {
    Config,
    Cache,
}

impl Repo {
    fn env(self) -> &'static str {
        match self {
            Self::Config => CONFIG_ENV,
            Self::Cache => CACHE_ENV,
        }
    }

    fn dir(self, base: &dyn BaseStrategy) -> PathBuf {
        match self {
            Self::Config => base.config_dir(),
            Self::Cache => base.cache_dir(),
        }
    }
}

fn resolve(
    repo: Repo,
    flag: Option<PathBuf>,
    env: impl Fn(&str) -> Option<OsString>,
) -> Result<PathBuf, DirsError> {
    if let Some(dir) = flag.or_else(|| env(repo.env()).map(PathBuf::from)) {
        return Ok(dir);
    }
    let base = etcetera::choose_base_strategy().map_err(|_| DirsError::NoHome)?;
    Ok(repo.dir(&base).join(APP_DIR))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn env_overrides_default() {
        let env = |k: &str| match k {
            CONFIG_ENV => Some(OsString::from("/custom/config")),
            CACHE_ENV => Some(OsString::from("/custom/cache")),
            _ => None,
        };
        assert_eq!(
            resolve(Repo::Config, None, env).unwrap(),
            PathBuf::from("/custom/config")
        );
        assert_eq!(
            resolve(Repo::Cache, None, env).unwrap(),
            PathBuf::from("/custom/cache")
        );
    }

    #[test]
    fn flag_beats_env() {
        let env = |k: &str| (k == CONFIG_ENV).then(|| OsString::from("/env/config"));
        assert_eq!(
            resolve(Repo::Config, Some(PathBuf::from("/flag/config")), env,).unwrap(),
            PathBuf::from("/flag/config")
        );
    }
}
