//! reading and writing the config files.
//!
//! files are edited with `toml_edit` so comments and layout survive.

use std::collections::{HashMap, HashSet};
use std::fs;
use std::io;
use std::net::SocketAddr;
use std::path::{Path, PathBuf};

use indexmap::IndexMap;
use serde::{Deserialize, Serialize};
use toml_edit::{DocumentMut, RawString, Table, value};

use crate::config::paths::Dirs;
use crate::config::{ConfigError, ServiceConfig, TunnelConfig};
use crate::keys::{Address, KeyPair};

const SERVICES_TEMPLATE: &str = "\
# services run by `skirt serve`.
# each service is a [name] table, e.g.:
#
# [media]
# local = \"127.0.0.1:8096\"
# address = \"<address>.vld0.skirt\"
#
# `local` is the socket the service listens on.
# `address` is the service address that skirt clients connect to.
";

const TUNNELS_TEMPLATE: &str = "\
# tunnels opened by `skirt tunnel`.
# each tunnel is a [name] table, e.g.:
#
# [media]
# local = \"127.0.0.1:8080\"
# address = \"<address>.vld0.skirt\"
#
# `local` is the socket the tunnel listens on.
# `address` is the remote service's address.
";

const IDENTITIES_TEMPLATE: &str = "\
# service identities. 
# these let `skirt serve` host the service at its address.
#
# !! private, do not share !!
# anyone with a service's identity can take over its address.
#
# identities are keyed by service address, e.g.:
#
# [\"<address>.vld0.skirt\"]
# public = \"<public-key>.vld0.public\"
# secret = \"<secret-key>.vld0.secret\"
";

/// helper to read and write local config files
/// directories derived from env vars / os defaults, see [`Dirs`]
pub struct Configs {
    dirs: Dirs,
}

impl Configs {
    /// initialises config helpers.
    /// if Some, `config_path` takes precedence, otherwise it resolves from the `SKIRT_CONFIG` env var or otherwise falls back to the OS default.
    /// the cache dir is taken from either `SKIRT_CACHE` or the OS default.
    pub fn from_env(config_path: Option<PathBuf>) -> Result<Self, ConfigError> {
        Ok(Self {
            dirs: Dirs::from_env(config_path)?,
        })
    }

    pub fn config_dir(&self) -> &Path {
        self.dirs.config()
    }

    pub fn cache_dir(&self) -> &Path {
        self.dirs.cache()
    }

    /// loads all persisted services from services.toml, joining in their owner keypair from identities.toml.
    pub fn load_services(&self) -> Result<Vec<ServiceConfig>, ConfigError> {
        let entries = EntriesFile::from_services(&self.dirs).load()?;
        let identities = IdentitiesFile::from(&self.dirs).load()?;
        let mut services = Vec::with_capacity(entries.len());
        for (name, entry) in &entries {
            let keypair = identities.get(&entry.address).cloned().ok_or_else(|| {
                ConfigError::MissingIdentity {
                    name: name.clone(),
                    address: entry.address.clone(),
                    file: self.dirs.identities_file(),
                }
            })?;
            services.push(ServiceConfig::new(
                name.clone(),
                entry.address.clone(),
                keypair,
                entry.local,
            ));
        }
        // print a warning if there's any unused identities.
        // this is largely harmless, but we wanna gently discourage users from leaving stale keys around.
        let used: HashSet<&Address> = entries.values().map(|entry| &entry.address).collect();
        for address in identities.keys() {
            if !used.contains(address) {
                tracing::warn!(
                    %address,
                    file = %self.dirs.identities_file().to_string_lossy(),
                    "identity is not used by any service; to remove unused identities, run `skirt config service prune-identities`."
                );
            }
        }
        Ok(services)
    }

    /// lists identities not used by any saved service.
    pub fn unused_identities(&self) -> Result<Vec<Address>, ConfigError> {
        let used: HashSet<Address> = EntriesFile::from_services(&self.dirs)
            .load()?
            .values()
            .map(|entry| entry.address.clone())
            .collect();
        let identities = IdentitiesFile::from(&self.dirs).load()?;
        Ok(identities
            .into_keys()
            .filter(|address| !used.contains(address))
            .collect())
    }

    /// removes the given identities from identities.toml.
    pub fn remove_identities(&self, addresses: &[Address]) -> Result<usize, ConfigError> {
        IdentitiesFile::from(&self.dirs).remove_many(addresses)
    }

    /// loads all configured tunnels from tunnels.toml
    pub fn load_tunnels(&self) -> Result<Vec<TunnelConfig>, ConfigError> {
        let entries = EntriesFile::from_tunnels(&self.dirs).load()?;
        Ok(entries
            .into_iter()
            .map(|(name, entry)| TunnelConfig::new(name, entry.address, entry.local))
            .collect())
    }

    /// adds a new persisted service and its identity.
    pub fn add_service(
        &self,
        name: &str,
        local: SocketAddr,
        address: &Address,
        keypair: &KeyPair,
    ) -> Result<(), ConfigError> {
        validate_name(name)?;
        if EntriesFile::from_services(&self.dirs)
            .load()?
            .contains_key(name)
        {
            return Err(ConfigError::AlreadyExists(name.to_owned()));
        }
        // write the identity first,
        // so a partial failure leaves an unused identity rather than a service with no identity.
        IdentitiesFile::from(&self.dirs).insert(address, keypair)?;
        EntriesFile::from_services(&self.dirs).add(
            name,
            &ConfigEntry {
                local,
                address: address.clone(),
            },
        )
    }

    /// changes a persisted service's local socket.
    pub fn set_service_local(&self, name: &str, local: SocketAddr) -> Result<(), ConfigError> {
        EntriesFile::from_services(&self.dirs).set_local(name, local)
    }

    /// removes a persisted service.
    /// when `remove_identity` is set, also removes its identity (if unused),
    pub fn remove_service(&self, name: &str, remove_identity: bool) -> Result<(), ConfigError> {
        let services = EntriesFile::from_services(&self.dirs);
        let entries = services.load()?;
        let entry = entries
            .get(name)
            .ok_or_else(|| ConfigError::NotFound(name.to_owned()))?;
        let identity_still_used = entries
            .iter()
            .any(|(other, e)| other != name && e.address == entry.address);
        let entry = services.remove(name)?;

        if remove_identity {
            if identity_still_used {
                tracing::warn!(address = %entry.address, "identity not removed, it's still in use by another service");
            } else {
                IdentitiesFile::from(&self.dirs).remove(&entry.address)?;
            }
        }
        Ok(())
    }

    /// adds a new tunnel entry.
    pub fn add_tunnel(
        &self,
        name: &str,
        local: SocketAddr,
        address: &Address,
    ) -> Result<(), ConfigError> {
        EntriesFile::from_tunnels(&self.dirs).add(
            name,
            &ConfigEntry {
                local,
                address: address.clone(),
            },
        )
    }

    /// changes a tunnel's local listen socket.
    pub fn set_tunnel_local(&self, name: &str, local: SocketAddr) -> Result<(), ConfigError> {
        EntriesFile::from_tunnels(&self.dirs).set_local(name, local)
    }

    /// removes a tunnel.
    pub fn remove_tunnel(&self, name: &str) -> Result<(), ConfigError> {
        EntriesFile::from_tunnels(&self.dirs).remove(name)?;
        Ok(())
    }
}

/// one service or tunnel entry.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct ConfigEntry {
    pub(crate) local: SocketAddr,
    pub(crate) address: Address,
}

/// any file shaped like: `name -> { local, address }`.
/// used for both services.toml and tunnels.toml
struct EntriesFile {
    path: PathBuf,
    template: &'static str,
}

impl EntriesFile {
    fn from_services(dirs: &Dirs) -> Self {
        Self {
            path: dirs.services_file(),
            template: SERVICES_TEMPLATE,
        }
    }

    fn from_tunnels(dirs: &Dirs) -> Self {
        Self {
            path: dirs.tunnels_file(),
            template: TUNNELS_TEMPLATE,
        }
    }

    fn load(&self) -> Result<IndexMap<String, ConfigEntry>, ConfigError> {
        let Some(text) = read_optional(&self.path)? else {
            return Ok(IndexMap::new());
        };
        Ok(toml_edit::de::from_str(&text)?)
    }

    fn doc(&self) -> Result<DocumentMut, ConfigError> {
        doc_or_template(&self.path, self.template)
    }

    fn add(&self, name: &str, entry: &ConfigEntry) -> Result<(), ConfigError> {
        let mut doc = self.doc()?;
        insert_entry(&mut doc, name, entry)?;
        write_doc(&self.path, &doc)
    }

    fn set_local(&self, name: &str, local: SocketAddr) -> Result<(), ConfigError> {
        let mut doc = self.doc()?;
        set_local_in_doc(&mut doc, name, local)?;
        write_doc(&self.path, &doc)
    }

    fn remove(&self, name: &str) -> Result<ConfigEntry, ConfigError> {
        let mut doc = self.doc()?;
        let entries: IndexMap<String, ConfigEntry> = toml_edit::de::from_document(doc.clone())?;
        let entry = entries
            .get(name)
            .cloned()
            .ok_or_else(|| ConfigError::NotFound(name.to_owned()))?;
        remove_entry_in_doc(&mut doc, name);
        write_doc(&self.path, &doc)?;
        Ok(entry)
    }
}

/// any file shaped like: `address -> { public, secret }`.
/// identities.toml
struct IdentitiesFile {
    path: PathBuf,
    template: &'static str,
}

impl IdentitiesFile {
    fn from(dirs: &Dirs) -> Self {
        Self {
            path: dirs.identities_file(),
            template: IDENTITIES_TEMPLATE,
        }
    }

    fn load(&self) -> Result<HashMap<Address, KeyPair>, ConfigError> {
        let Some(text) = read_optional(&self.path)? else {
            return Ok(HashMap::new());
        };
        Ok(toml_edit::de::from_str(&text)?)
    }

    fn doc(&self) -> Result<DocumentMut, ConfigError> {
        doc_or_template(&self.path, self.template)
    }

    fn insert(&self, address: &Address, keypair: &KeyPair) -> Result<(), ConfigError> {
        let mut doc = self.doc()?;
        insert_identity_in_doc(&mut doc, address, keypair);
        write_doc(&self.path, &doc)
    }

    fn remove(&self, address: &Address) -> Result<bool, ConfigError> {
        let mut doc = self.doc()?;
        if !remove_identity_in_doc(&mut doc, address) {
            return Ok(false);
        }
        write_doc(&self.path, &doc)?;
        Ok(true)
    }

    fn remove_many(&self, addresses: &[Address]) -> Result<usize, ConfigError> {
        let mut doc = self.doc()?;
        let mut removed = 0;
        for address in addresses {
            if remove_identity_in_doc(&mut doc, address) {
                removed += 1;
            }
        }
        if removed > 0 {
            write_doc(&self.path, &doc)?;
        }
        Ok(removed)
    }
}

/// checks a service or tunnel name is a bare toml key: ascii alphanumeric, '-' or '_'.
/// technically we could allow just about anything here and toml would just quote it for us
/// but especially given that these names are used / printed in various places i'm nervous about unicode shenanigans
fn validate_name(name: &str) -> Result<(), ConfigError> {
    let valid = !name.is_empty()
        && name
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || c == '-' || c == '_');
    if valid {
        Ok(())
    } else {
        Err(ConfigError::InvalidName(name.to_owned()))
    }
}

/// reads a file, or `None` if it does not exist.
fn read_optional(path: &Path) -> Result<Option<String>, ConfigError> {
    match fs::read_to_string(path) {
        Ok(text) => Ok(Some(text)),
        Err(e) if e.kind() == io::ErrorKind::NotFound => Ok(None),
        Err(e) => Err(e.into()),
    }
}

/// reads a file, or the template if the file does not exist.
fn doc_or_template(path: &Path, template: &str) -> Result<DocumentMut, ConfigError> {
    let text = read_optional(path)?.unwrap_or_else(|| template.to_owned());
    parse_doc(&text)
}

/// writes via a temp file and rename, so a crash cannot truncate the config.
fn write_doc(path: &Path, doc: &DocumentMut) -> Result<(), ConfigError> {
    if let Some(parent) = path.parent() {
        fs::create_dir_all(parent)?;
    }
    let tmp = path.with_extension("toml.temp");
    fs::write(&tmp, doc.to_string())?;
    fs::rename(&tmp, path)?;
    Ok(())
}

fn entry_table(entry: &ConfigEntry) -> Table {
    let mut table = Table::new();
    table["local"] = value(entry.local.to_string());
    table["address"] = value(entry.address.to_string());
    table
}

fn identity_table(keypair: &KeyPair) -> Table {
    let mut table = Table::new();
    table["public"] = value(keypair.public.to_string());
    table["secret"] = value(keypair.secret.to_string());
    table
}

/// inserts an `[name]` entry into a services or tunnels document.
fn insert_entry(doc: &mut DocumentMut, name: &str, entry: &ConfigEntry) -> Result<(), ConfigError> {
    validate_name(name)?;
    if doc.contains_key(name) {
        return Err(ConfigError::AlreadyExists(name.to_owned()));
    }
    doc.insert(name, toml_edit::Item::Table(entry_table(entry)));
    Ok(())
}

/// sets the `local` field of an existing entry.
fn set_local_in_doc(
    doc: &mut DocumentMut,
    name: &str,
    local: SocketAddr,
) -> Result<(), ConfigError> {
    let table = doc
        .get_mut(name)
        .and_then(|item| item.as_table_mut())
        .ok_or_else(|| ConfigError::NotFound(name.to_owned()))?;
    // keep the old value's decor so trailing comments survive.
    let mut item = value(local.to_string());
    if let (Some(old), toml_edit::Item::Value(new)) = (table.get("local"), &mut item)
        && let Some(old) = old.as_value()
    {
        *new.decor_mut() = old.decor().clone();
    }
    table["local"] = item;
    Ok(())
}

/// removes an entry, returning whether it existed.
fn remove_entry_in_doc(doc: &mut DocumentMut, name: &str) -> bool {
    doc.remove(name).is_some()
}

/// inserts an identity entry keyed by address.
fn insert_identity_in_doc(doc: &mut DocumentMut, address: &Address, keypair: &KeyPair) {
    // reuse an existing key that parses to this address,
    // so old text forms do not end up duplicating the entry.
    let key = identity_key(doc, address).unwrap_or_else(|| address.to_string());
    doc.insert(&key, toml_edit::Item::Table(identity_table(keypair)));
}

/// finds the key in the root table that parses to `address`.
fn identity_key(doc: &DocumentMut, address: &Address) -> Option<String> {
    doc.as_table().iter().find_map(|(key, _)| {
        (key.parse::<Address>().ok().as_ref() == Some(address)).then(|| key.to_owned())
    })
}

/// removes an identity entry, returning whether it existed.
fn remove_identity_in_doc(doc: &mut DocumentMut, address: &Address) -> bool {
    match identity_key(doc, address) {
        Some(key) => doc.remove(&key).is_some(),
        None => false,
    }
}

fn parse_doc(text: &str) -> Result<DocumentMut, ConfigError> {
    let mut doc = text.parse::<DocumentMut>()?;
    // keep the file's leading comments above the entries.
    let leading = take_leading_comments(&mut doc);
    doc.as_table_mut().decor_mut().set_prefix(leading);
    Ok(doc)
}

/// removes and returns the comments before the first entry
/// (or the whole comment-only document when there are no entries).
fn take_leading_comments(doc: &mut DocumentMut) -> RawString {
    if let Some((_, item)) = doc.as_table_mut().iter_mut().next() {
        let Some(table) = item.as_table_mut() else {
            return RawString::default();
        };
        let prefix = table.decor().prefix().cloned().unwrap_or_default();
        table.decor_mut().set_prefix("");
        return prefix;
    }
    let trailing = doc.trailing().clone();
    doc.set_trailing("");
    trailing
}

#[cfg(test)]
mod tests {
    use super::*;

    fn address() -> Address {
        "roy52bis5foovumoukjb6ekqo6zp5bnf73njkvi2o6c5wpnqfkba"
            .parse()
            .unwrap()
    }

    fn keypair() -> KeyPair {
        KeyPair {
            public: "aeaqcaibaeaqcaibaeaqcaibaeaqcaibaeaqcaibaeaqcaibaeaq"
                .parse()
                .unwrap(),
            secret: "aibaeaqcaibaeaqcaibaeaqcaibaeaqcaibaeaqcaibaeaqcaiba"
                .parse()
                .unwrap(),
        }
    }

    fn local(port: u16) -> SocketAddr {
        format!("127.0.0.1:{port}").parse().unwrap()
    }

    #[test]
    fn template_is_valid_and_empty() {
        for template in [SERVICES_TEMPLATE, TUNNELS_TEMPLATE, IDENTITIES_TEMPLATE] {
            let doc = parse_doc(template).unwrap();
            assert!(doc.is_empty());
            assert_eq!(doc.to_string(), template);
        }
    }

    #[test]
    fn insert_and_read_back() {
        let mut doc = parse_doc(SERVICES_TEMPLATE).unwrap();
        let entry = ConfigEntry {
            local: local(8080),
            address: address(),
        };
        insert_entry(&mut doc, "media", &entry).unwrap();
        let parsed: IndexMap<String, ConfigEntry> =
            toml_edit::de::from_str(&doc.to_string()).unwrap();
        assert_eq!(parsed["media"], entry);
        // template comments survive
        assert!(doc.to_string().contains("# services run by"));
    }

    #[test]
    fn duplicate_names_are_rejected() {
        let mut doc = parse_doc(SERVICES_TEMPLATE).unwrap();
        let entry = ConfigEntry {
            local: local(8080),
            address: address(),
        };
        insert_entry(&mut doc, "media", &entry).unwrap();
        assert!(matches!(
            insert_entry(&mut doc, "media", &entry),
            Err(ConfigError::AlreadyExists(_))
        ));
    }

    #[test]
    fn invalid_names_are_rejected() {
        let mut doc = parse_doc(SERVICES_TEMPLATE).unwrap();
        let entry = ConfigEntry {
            local: local(8080),
            address: address(),
        };
        assert!(matches!(
            insert_entry(&mut doc, "", &entry),
            Err(ConfigError::InvalidName(_))
        ));
        assert!(matches!(
            insert_entry(&mut doc, "Bad Name", &entry),
            Err(ConfigError::InvalidName(_))
        ));
        assert!(matches!(
            insert_entry(&mut doc, "a.b", &entry),
            Err(ConfigError::InvalidName(_))
        ));
    }

    #[test]
    fn set_local_keeps_other_fields_and_comments() {
        let text = "\
# my note
[media]
local = \"127.0.0.1:8080\" # keep me
address = \"roy52bis5foovumoukjb6ekqo6zp5bnf73njkvi2o6c5wpnqfkba.vld0\"
";
        let mut doc = parse_doc(text).unwrap();
        set_local_in_doc(&mut doc, "media", local(9000)).unwrap();
        let rendered = doc.to_string();
        assert!(rendered.contains("# my note"));
        assert!(rendered.contains("# keep me"));
        assert!(rendered.contains("127.0.0.1:9000"));
        let parsed: IndexMap<String, ConfigEntry> = toml_edit::de::from_str(&rendered).unwrap();
        assert_eq!(parsed["media"].local, local(9000));
        assert_eq!(parsed["media"].address, address());
    }

    #[test]
    fn set_local_unknown_is_not_found() {
        let mut doc = parse_doc(SERVICES_TEMPLATE).unwrap();
        assert!(matches!(
            set_local_in_doc(&mut doc, "nope", local(1)),
            Err(ConfigError::NotFound(_))
        ));
    }

    #[test]
    fn remove_entry_and_identity() {
        let mut entries = parse_doc(SERVICES_TEMPLATE).unwrap();
        insert_entry(
            &mut entries,
            "media",
            &ConfigEntry {
                local: local(8080),
                address: address(),
            },
        )
        .unwrap();
        assert!(remove_entry_in_doc(&mut entries, "media"));
        assert!(!remove_entry_in_doc(&mut entries, "media"));
    }

    #[test]
    fn identity_roundtrip() {
        let mut identities = parse_doc(IDENTITIES_TEMPLATE).unwrap();
        insert_identity_in_doc(&mut identities, &address(), &keypair());
        let parsed: HashMap<Address, KeyPair> =
            toml_edit::de::from_str(&identities.to_string()).unwrap();
        assert_eq!(parsed[&address()], keypair());
        assert!(remove_identity_in_doc(&mut identities, &address()));
        assert!(identities.is_empty());
    }

    #[test]
    fn load_keeps_file_order() {
        let text = "\
[zeta]
local = \"127.0.0.1:8081\"
address = \"roy52bis5foovumoukjb6ekqo6zp5bnf73njkvi2o6c5wpnqfkba.vld0\"

[alpha]
local = \"127.0.0.1:8082\"
address = \"roy52bis5foovumoukjb6ekqo6zp5bnf73njkvi2o6c5wpnqfkba.vld0\"
";
        let parsed: IndexMap<String, ConfigEntry> = toml_edit::de::from_str(text).unwrap();
        assert_eq!(parsed.keys().collect::<Vec<_>>(), ["zeta", "alpha"]);
    }

    #[test]
    fn new_entries_append_below_template_comments() {
        let mut doc = parse_doc(SERVICES_TEMPLATE).unwrap();
        let entry = ConfigEntry {
            local: local(8080),
            address: address(),
        };
        insert_entry(&mut doc, "zeta", &entry).unwrap();
        insert_entry(&mut doc, "alpha", &entry).unwrap();
        let rendered = doc.to_string();
        let comment = rendered.find("# services run by").unwrap();
        let zeta = rendered.find("[zeta]").unwrap();
        let alpha = rendered.find("[alpha]").unwrap();
        assert!(comment < zeta, "comments stay at the top");
        assert!(zeta < alpha, "entries append in insertion order");
    }

    #[test]
    fn header_comments_survive_removing_the_first_entry() {
        let text = "\
# header comment
[first]
local = \"127.0.0.1:8001\"
address = \"roy52bis5foovumoukjb6ekqo6zp5bnf73njkvi2o6c5wpnqfkba.vld0\"
";
        let mut doc = parse_doc(text).unwrap();
        assert!(remove_entry_in_doc(&mut doc, "first"));
        assert!(doc.is_empty());
        // parse what was written (comments only) and add a new entry.
        let rendered = doc.to_string();
        assert!(rendered.contains("# header comment"));
        let mut doc = parse_doc(&rendered).unwrap();
        let entry = ConfigEntry {
            local: local(8080),
            address: address(),
        };
        insert_entry(&mut doc, "second", &entry).unwrap();
        let rendered = doc.to_string();
        let comment = rendered.find("# header comment").unwrap();
        let second = rendered.find("[second]").unwrap();
        assert!(comment < second);
    }
}
