//! Catalogue rows from the owner's installed Stremio addons. A worker thread reads the
//! addon collection (api.strem.io), then each addon's own catalogue endpoint, and keeps
//! the result next to the preferences so the row titles show at once on the next start.
//!
//! Configuration is the same `stremio.json` the Continue watching row uses. No file, no rows.
use serde_json::{Value, json};
use std::{fs, path::Path, sync::mpsc, thread, time::Duration};

const REFRESH: i64 = 30 * 60;
/// Enough rows to browse without asking every addon for everything at once.
const MAX_ROWS: usize = 12;
const MAX_CARDS: usize = 20;

#[derive(Clone, Debug, PartialEq, serde::Deserialize, serde::Serialize)]
pub struct Card {
    pub id: String,
    pub name: String,
    pub poster: Option<String>,
}

#[derive(Clone, Debug, PartialEq, serde::Deserialize, serde::Serialize)]
pub struct Row {
    pub title: String,
    pub addon: String,
    pub cards: Vec<Card>,
}

#[derive(Default)]
pub struct Catalog {
    pub rows: Vec<Row>,
    /// The last failure, shown in place of the rows rather than an empty page.
    pub error: Option<String>,
    pending: bool,
    next: i64,
    visible: bool,
}

impl Catalog {
    /// Refreshes while the catalogue page is open, and at most every half hour.
    pub fn tick(&mut self, service: &Service, page_visible: bool, now: i64) -> bool {
        let mut changed = false;
        if page_visible && !self.visible {
            self.visible = true;
            changed = true;
        } else if !page_visible {
            self.visible = false;
        }
        if page_visible
            && !self.pending
            && now >= self.next
            && let Some(sender) = &service.sender
            && sender.try_send(()).is_ok()
        {
            self.pending = true;
        }
        while let Ok(reply) = service.receiver.try_recv() {
            self.pending = false;
            self.next = now + REFRESH;
            match reply {
                // A failed refresh keeps the rows already on screen.
                Ok(rows) if rows != self.rows => {
                    self.rows = rows;
                    self.error = None;
                    changed = true;
                }
                Ok(_) => self.error = None,
                Err(error) => {
                    if self.rows.is_empty() {
                        self.error = Some(error);
                        changed = true;
                    }
                }
            }
        }
        changed
    }

    pub fn loading(&self) -> bool {
        self.pending && self.rows.is_empty()
    }
}

pub struct Service {
    sender: Option<mpsc::SyncSender<()>>,
    receiver: mpsc::Receiver<Result<Vec<Row>, String>>,
}

impl Service {
    pub fn new(preferences: &Path, enabled: bool) -> Self {
        let (sender, jobs) = mpsc::sync_channel::<()>(1);
        let (results, receiver) = mpsc::sync_channel(1);
        let directory = preferences.parent().unwrap_or(Path::new(".")).to_path_buf();
        let config = directory.join("stremio.json");
        if !enabled || !config.is_file() {
            return Self {
                sender: None,
                receiver,
            };
        }
        let cache = directory.join("catalog");
        let spawned = thread::Builder::new()
            .name("stremio-catalog".into())
            .spawn(move || {
                let agent = ureq::Agent::config_builder()
                    .timeout_global(Some(Duration::from_secs(15)))
                    .max_redirects(3)
                    .proxy(None)
                    .build()
                    .new_agent();
                let mut auth_key = None;
                while jobs.recv().is_ok() {
                    let result = load(&agent, &config, &cache, &mut auth_key);
                    if let Err(error) = &result {
                        eprintln!("Luma catalog: {error}");
                    }
                    if results.send(result).is_err() {
                        break;
                    }
                }
            });
        Self {
            sender: spawned.is_ok().then_some(sender),
            receiver,
        }
    }
}

/// The rows from the last successful refresh, shown while the next one runs.
pub fn load_cache(preferences: &Path) -> Vec<Row> {
    let directory = preferences.parent().unwrap_or(Path::new("."));
    if !directory.join("stremio.json").is_file() {
        return Vec::new();
    }
    fs::read(directory.join("catalog/rows.json"))
        .ok()
        .and_then(|bytes| serde_json::from_slice::<Vec<Row>>(&bytes).ok())
        .unwrap_or_default()
}

fn load(
    agent: &ureq::Agent,
    config: &Path,
    cache: &Path,
    auth_key: &mut Option<String>,
) -> Result<Vec<Row>, String> {
    let key = crate::resume::session(agent, config, auth_key)?;
    let collection = crate::resume::call(
        agent,
        "addonCollectionGet",
        json!({"authKey": key, "update": true}),
    )
    .inspect_err(|_| *auth_key = None)?;
    let addons = collection["addons"]
        .as_array()
        .ok_or("Stremio addon collection is not a list")?;
    let mut rows = Vec::new();
    for addon in addons {
        let manifest = &addon["manifest"];
        let addon_name = manifest["name"].as_str().unwrap_or("Addon").to_owned();
        let Some(base) = transport_base(addon["transportUrl"].as_str()) else {
            continue;
        };
        let Some(catalogs) = manifest["catalogs"].as_array() else {
            continue;
        };
        for catalog in catalogs {
            if rows.len() >= MAX_ROWS {
                break;
            }
            // Search-only catalogues need a query, so they have nothing to show here.
            if requires_extra(catalog) {
                continue;
            }
            let (Some(kind), Some(id)) = (catalog["type"].as_str(), catalog["id"].as_str()) else {
                continue;
            };
            let title = catalog["name"]
                .as_str()
                .map(str::to_owned)
                .unwrap_or_else(|| format!("{addon_name} {kind}"));
            let url = format!("{base}/catalog/{}/{}.json", encode(kind), encode(id));
            let Some(payload) = crate::resume::fetch_json(agent, &url) else {
                continue;
            };
            let cards: Vec<Card> = payload["metas"]
                .as_array()
                .map(|metas| {
                    metas
                        .iter()
                        .take(MAX_CARDS)
                        .filter_map(|meta| {
                            Some(Card {
                                id: meta["id"].as_str()?.to_owned(),
                                name: meta["name"].as_str().unwrap_or_default().to_owned(),
                                poster: meta["poster"].as_str().map(str::to_owned),
                            })
                        })
                        .collect()
                })
                .unwrap_or_default();
            if cards.is_empty() {
                continue;
            }
            rows.push(Row {
                title,
                addon: addon_name.clone(),
                cards,
            });
        }
        if rows.len() >= MAX_ROWS {
            break;
        }
    }
    if rows.is_empty() {
        return Err("no catalogue rows from the installed addons".into());
    }
    let _ = fs::create_dir_all(cache);
    if let Ok(json) = serde_json::to_string(&rows) {
        crate::resume::save_private(&cache.join("rows.json"), &json);
    }
    Ok(rows)
}

/// `https://host/path/manifest.json` addresses the addon at `https://host/path`.
fn transport_base(url: Option<&str>) -> Option<String> {
    let url = url?;
    let base = url.strip_suffix("/manifest.json").unwrap_or(url);
    base.starts_with("http")
        .then(|| base.trim_end_matches('/').to_owned())
}

/// True when the catalogue cannot be listed without an extra value, such as a search term.
fn requires_extra(catalog: &Value) -> bool {
    catalog["extra"]
        .as_array()
        .is_some_and(|extra| extra.iter().any(|entry| entry["isRequired"] == true))
        || catalog["extraRequired"]
            .as_array()
            .is_some_and(|required| !required.is_empty())
}

fn encode(value: &str) -> String {
    value
        .bytes()
        .map(|byte| match byte {
            b'A'..=b'Z' | b'a'..=b'z' | b'0'..=b'9' | b'-' | b'_' | b'.' | b'~' => {
                (byte as char).to_string()
            }
            _ => format!("%{byte:02X}"),
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_manifest_address_names_the_addon_root() {
        assert_eq!(
            transport_base(Some("https://example.com/abc/manifest.json")).as_deref(),
            Some("https://example.com/abc")
        );
        assert_eq!(
            transport_base(Some("https://example.com/abc/")).as_deref(),
            Some("https://example.com/abc")
        );
        assert_eq!(transport_base(Some("ftp://example.com")), None);
        assert_eq!(transport_base(None), None);
    }

    #[test]
    fn catalogues_that_need_a_search_term_are_left_out() {
        let search = json!({"extra": [{"name": "search", "isRequired": true}]});
        let browsable = json!({"extra": [{"name": "genre"}]});
        assert!(requires_extra(&search));
        assert!(!requires_extra(&browsable));
        assert!(requires_extra(&json!({"extraRequired": ["search"]})));
        assert!(!requires_extra(&json!({})));
    }

    #[test]
    fn path_segments_are_escaped() {
        assert_eq!(encode("top/series"), "top%2Fseries");
        assert_eq!(encode("movie"), "movie");
    }
}
