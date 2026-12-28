//! config and cache directory resolution.

use std::ffi::OsString;
use std::path::{Path, PathBuf};

use etcetera::BaseStrategy;

use crate::config::ConfigError;

/// directory name in the platform base dirs.
const APP_DIR: &str = "skirt";
/// config dir env var override .
const CONFIG_ENV: &str = "SKIRT_CONFIG";
/// cache dir env var override.
const CACHE_ENV: &str = "SKIRT_CACHE";

// config filenames
pub const SERVICES_FILE: &str = "services.toml";
pub const TUNNELS_FILE: &str = "tunnels.toml";
pub const IDENTITIES_FILE: &str = "identities.toml";

/// resolved config and cache directories.
#[derive(Debug, Clone)]
pub(crate) struct Dirs {
    config: PathBuf,
    cache: PathBuf,
}

impl Dirs {
    /// resolves dirs from the config flag, env vars, and platform defaults (in that order).
    pub(crate) fn from_env(config_flag: Option<PathBuf>) -> Result<Self, ConfigError> {
        let env = |k: &str| std::env::var_os(k);
        let config = resolve(Repo::Config, config_flag, env)?;
        let cache = resolve(Repo::Cache, None, env)?;
        Ok(Self { config, cache })
    }

    pub(crate) fn config(&self) -> &Path {
        &self.config
    }

    pub(crate) fn cache(&self) -> &Path {
        &self.cache
    }

    pub(crate) fn services_file(&self) -> PathBuf {
        self.config.join(SERVICES_FILE)
    }

    pub(crate) fn tunnels_file(&self) -> PathBuf {
        self.config.join(TUNNELS_FILE)
    }

    pub(crate) fn identities_file(&self) -> PathBuf {
        self.config.join(IDENTITIES_FILE)
    }
}

/// resolves the cache dir from env and the platform default.
pub(crate) fn cache_dir_from_env() -> Result<PathBuf, ConfigError> {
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
) -> Result<PathBuf, ConfigError> {
    if let Some(dir) = flag.or_else(|| env(repo.env()).map(PathBuf::from)) {
        return Ok(dir);
    }
    let base = etcetera::choose_base_strategy().map_err(|_| ConfigError::NoHome)?;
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
            resolve(Repo::Config, Some(PathBuf::from("/flag/config")), env).unwrap(),
            PathBuf::from("/flag/config")
        );
    }
}
