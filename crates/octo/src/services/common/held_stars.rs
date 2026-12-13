//! Persistent per-user instant hearts (`held-stars.json`).
//!
//! When `Subsonic:InstantHearts` is enabled, starring an outside song saves it immediately to
//! `<config_dir>/held-stars.json`, pins its routing in `ExternalIdRegistry` + `SeedIndex` so the
//! outside ID never evicts from the 10k LRU, starts the background download, and keeps the exact
//! click-time `starred_at` timestamp across restarts and download completions.
//!
//! - If a download finishes while the caller's RAM token is present, Octo immediately stars the
//!   landed `library_id` in Navidrome.
//! - If Octo restarted before the download landed, the entry stays `LandedPendingSync` and is
//!   synced lazily in the background on the user's next authenticated `/rest/*` request (no
//!   passwords are ever written to disk).
//! - If a download fails (or no song download source is enabled), the entry transitions to
//!   `StreamOnly` so the favorite never vanishes and remains playable via stream.
//! - Once synced, the entry remains recorded as `Synced { library_id }` so Octo can overlay the
//!   original click-time `starred_at` on `getStarred2`, `Liked Songs`, and `heart_marks`, keeping
//!   strict click order even when parallel downloads finish out of order.

use std::collections::{HashMap, HashSet};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, OnceLock, Weak};
use std::time::Duration;

use chrono::{DateTime, SecondsFormat, Utc};
use futures::FutureExt;
use futures::future::BoxFuture;
use indexmap::IndexMap;
use octo_core::common::{Clock, dotnet};
use octo_core::soulseek::SoulseekRouting;
use octo_subsonic::SubsonicCredential;
use parking_lot::Mutex;
use serde::{Deserialize, Serialize};
use tracing::{debug, info, warn};

use crate::services::common::acquisition_tracker::{self, AcquisitionEnd, AcquisitionTracker};
use crate::services::common::star_on_arrival::StarNavidrome;
use crate::services::family::{MemberCopies, MemberCredentials};
use crate::services::playlists::held_store::SongSnapshot;
use crate::services::playlists::seed_index::SeedIndex;
use crate::services::soulseek::ExternalIdRegistry;
use crate::services::state_file;

const FILE_VERSION: u32 = 1;
const DEFAULT_VISIBILITY_ATTEMPTS: usize = 40;
const DEFAULT_VISIBILITY_POLL: Duration = Duration::from_secs(15);
/// How old a `Synced` entry must be before a full Navidrome `getStarred2` read that omits its
/// `library_id` may prune it (protects against brief sync/indexing races).
const SYNCED_RECONCILE_GRACE: Duration = Duration::from_secs(120);

/// Lifecycle state of a persisted instant-heart entry.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "State", rename_all = "PascalCase")]
pub enum HeldStarState {
    /// Background download is queued, running, or held.
    Downloading,
    /// Download failed or no download source was enabled; stays starred as a streaming favorite.
    StreamOnly,
    /// File landed in Navidrome; waiting for `rest/star` as the user.
    LandedPendingSync {
        #[serde(rename = "LibraryId")]
        library_id: String,
    },
    /// Starred in Navidrome; retained to preserve strict click-time `starred_at` ordering.
    Synced {
        #[serde(rename = "LibraryId")]
        library_id: String,
        #[serde(default, skip_serializing_if = "Option::is_none", rename = "SyncedAt")]
        synced_at: Option<DateTime<Utc>>,
    },
}

impl HeldStarState {
    pub fn library_id(&self) -> Option<&str> {
        match self {
            Self::LandedPendingSync { library_id } | Self::Synced { library_id, .. } => {
                Some(library_id.as_str())
            }
            Self::Downloading | Self::StreamOnly => None,
        }
    }

    pub fn is_pending_sync(&self) -> bool {
        matches!(self, Self::LandedPendingSync { .. })
    }

    pub fn is_synced(&self) -> bool {
        matches!(self, Self::Synced { .. })
    }
}

/// One persisted instant-heart entry for a single user and song.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "PascalCase")]
pub struct HeldStarEntry {
    pub user: String,
    pub outside_id: String,
    pub provider: String,
    pub external_id: String,
    pub key: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub seed: Option<SoulseekRouting>,
    #[serde(default)]
    pub snapshot: SongSnapshot,
    pub starred_at: DateTime<Utc>,
    pub state: HeldStarState,
}

/// Outcome returned when removing an entry via `unstar`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RemovedHeldStar {
    pub outside_id: String,
    pub provider: String,
    pub external_id: String,
    pub library_id: Option<String>,
}

/// Snapshot of a user's held-star state for read endpoints (`getStarred2`, `Liked Songs`,
/// `heart_marks`).
#[derive(Debug, Clone, Default)]
pub struct UserHeldStars {
    /// Entries that are not yet confirmed in Navidrome (`Downloading`, `StreamOnly`, or
    /// `LandedPendingSync`), sorted newest click first.
    pub pending_outside: Vec<HeldStarEntry>,
    /// Strict click-time `starred_at` overrides keyed by both `library_id` (for `Synced` and
    /// `LandedPendingSync`) and `outside_id` (for all entries).
    pub timestamp_overrides: HashMap<String, DateTime<Utc>>,
    /// Click-time overrides specifically for landed `library_id`s.
    pub library_timestamps: HashMap<String, DateTime<Utc>>,
    /// All outside IDs currently starred for this user (for `heart_marks`).
    pub outside_timestamps: HashMap<String, DateTime<Utc>>,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(rename_all = "PascalCase", default)]
struct HeldStarsFile {
    version: u32,
    revision: u64,
    entries: Vec<HeldStarEntry>,
}

struct KeptAttachment {
    registry: Arc<ExternalIdRegistry>,
    seed_index: Arc<SeedIndex>,
}

type NavidromeCall = Arc<
    dyn Fn(String, IndexMap<String, String>) -> BoxFuture<'static, anyhow::Result<Vec<u8>>> + Send + Sync,
>;
type LibraryLookup =
    Arc<dyn Fn(String, String, String) -> BoxFuture<'static, anyhow::Result<Option<String>>> + Send + Sync>;

#[derive(Clone)]
pub struct HeldStarsSeams {
    pub call: Option<NavidromeCall>,
    pub library_lookup: Option<LibraryLookup>,
    pub visibility_attempts: usize,
    pub visibility_poll: Duration,
}

impl Default for HeldStarsSeams {
    fn default() -> Self {
        Self {
            call: None,
            library_lookup: None,
            visibility_attempts: DEFAULT_VISIBILITY_ATTEMPTS,
            visibility_poll: DEFAULT_VISIBILITY_POLL,
        }
    }
}

struct State {
    revision: u64,
    entries: Vec<HeldStarEntry>,
    /// In-memory-only credentials (passwords converted to tokens) for immediate sync before restart.
    ram_credentials: HashMap<String, SubsonicCredential>,
    /// Users whose background lazy-sync task is currently running.
    syncing_users: HashSet<String>,
    /// Previously pinned user keys in `ExternalIdRegistry` / `SeedIndex`.
    pinned_users: HashSet<String>,
}

pub struct HeldStars {
    path: Option<PathBuf>,
    state: Mutex<State>,
    has_any: AtomicBool,
    has_pending_sync: AtomicBool,
    tracker: Arc<AcquisitionTracker>,
    navidrome: Option<StarNavidrome>,
    clock: Clock,
    kept: OnceLock<KeptAttachment>,
    members: OnceLock<Arc<MemberCredentials>>,
    copies: OnceLock<Arc<dyn MemberCopies>>,
    seams: Mutex<HeldStarsSeams>,
    subscription: u64,
}

impl HeldStars {
    pub fn new(
        path: Option<PathBuf>,
        tracker: Arc<AcquisitionTracker>,
        navidrome: Option<StarNavidrome>,
        clock: Clock,
    ) -> Arc<Self> {
        let loaded = path.as_deref().and_then(load_file).unwrap_or_default();
        let has_any = !loaded.entries.is_empty();
        let has_pending_sync = loaded.entries.iter().any(|e| e.state.is_pending_sync());

        Arc::new_cyclic(|weak: &Weak<HeldStars>| {
            let listener = weak.clone();
            let subscription = tracker.subscribe_ended(Arc::new(move |end| {
                if let Some(stars) = listener.upgrade() {
                    stars.on_ended(end);
                }
            }));
            HeldStars {
                path,
                state: Mutex::new(State {
                    revision: loaded.revision.max(1),
                    entries: loaded.entries,
                    ram_credentials: HashMap::new(),
                    syncing_users: HashSet::new(),
                    pinned_users: HashSet::new(),
                }),
                has_any: AtomicBool::new(has_any),
                has_pending_sync: AtomicBool::new(has_pending_sync),
                tracker,
                navidrome,
                clock,
                kept: OnceLock::new(),
                members: OnceLock::new(),
                copies: OnceLock::new(),
                seams: Mutex::new(HeldStarsSeams::default()),
                subscription,
            }
        })
    }

    /// Attaches `ExternalIdRegistry` and `SeedIndex` and publishes all persisted seeds immediately.
    /// Must be called during startup **before** `registry.finish_start()`.
    pub fn attach_kept(&self, registry: Arc<ExternalIdRegistry>, seed_index: Arc<SeedIndex>) {
        let _ = self.kept.set(KeptAttachment { registry, seed_index });
        self.publish_kept();
    }

    pub fn use_member_credentials(&self, members: Arc<MemberCredentials>) {
        let _ = self.members.set(members);
    }

    pub fn use_member_copies(&self, copies: Arc<dyn MemberCopies>) {
        let _ = self.copies.set(copies);
    }

    #[cfg(test)]
    pub fn configure(&self, change: impl FnOnce(&mut HeldStarsSeams)) {
        change(&mut self.seams.lock());
    }

    pub fn has_any(&self) -> bool {
        self.has_any.load(Ordering::Relaxed)
    }

    pub fn has_pending_sync(&self) -> bool {
        self.has_pending_sync.load(Ordering::Relaxed)
    }

    pub fn has_pending_sync_for(&self, user: &str) -> bool {
        if !self.has_pending_sync() {
            return false;
        }
        let key = user_key(user);
        self.state
            .lock()
            .entries
            .iter()
            .any(|e| user_key(&e.user) == key && e.state.is_pending_sync())
    }

    /// Formats a timestamp for Subsonic `starred` attributes (RFC 3339 millisecond precision UTC).
    pub fn format_starred(at: DateTime<Utc>) -> String {
        at.to_rfc3339_opts(SecondsFormat::Millis, true)
    }

    /// Persists an instant heart on an outside song for `user`.
    /// Returns the recorded click-time `starred_at`.
    #[allow(clippy::too_many_arguments)]
    pub fn star(
        &self,
        user: &str,
        outside_id: &str,
        provider: &str,
        external_id: &str,
        seed: Option<SoulseekRouting>,
        snapshot: SongSnapshot,
        credential: Option<&SubsonicCredential>,
        stream_only: bool,
    ) -> DateTime<Utc> {
        let now = self.clock.now();
        let ukey = user_key(user);
        let track_key = acquisition_tracker::key_of(provider, external_id);
        let next_state = if stream_only {
            HeldStarState::StreamOnly
        } else {
            HeldStarState::Downloading
        };

        let to_save = {
            let mut state = self.state.lock();
            if let Some(cred) = credential {
                state
                    .ram_credentials
                    .insert(ukey.clone(), cred.without_password());
            }
            if let Some(existing) = state
                .entries
                .iter_mut()
                .find(|e| user_key(&e.user) == ukey && (e.outside_id == outside_id || e.key == track_key))
            {
                existing.outside_id = outside_id.to_string();
                existing.provider = provider.to_string();
                existing.external_id = external_id.to_string();
                existing.key = track_key;
                if seed.is_some() {
                    existing.seed = seed;
                }
                if !snapshot.title.is_empty() || existing.snapshot.title.is_empty() {
                    existing.snapshot = snapshot;
                }
                existing.starred_at = now;
                if !existing.state.is_synced() && !existing.state.is_pending_sync() {
                    existing.state = next_state;
                }
            } else {
                state.entries.push(HeldStarEntry {
                    user: user.trim().to_string(),
                    outside_id: outside_id.to_string(),
                    provider: provider.to_string(),
                    external_id: external_id.to_string(),
                    key: track_key,
                    seed,
                    snapshot,
                    starred_at: now,
                    state: next_state,
                });
            }
            state.revision += 1;
            self.refresh_flags(&state);
            self.snapshot_file(&state)
        };
        self.save_file(&to_save);
        self.publish_kept();
        now
    }

    /// Removes a held star matching either `outside_id` or `library_id` for `user`.
    pub fn unstar(&self, user: &str, id: &str) -> Option<RemovedHeldStar> {
        let ukey = user_key(user);
        let (removed, to_save) = {
            let mut state = self.state.lock();
            let pos = state.entries.iter().position(|e| {
                user_key(&e.user) == ukey && (e.outside_id == id || e.state.library_id() == Some(id))
            })?;
            let entry = state.entries.remove(pos);
            state.revision += 1;
            self.refresh_flags(&state);
            let file = self.snapshot_file(&state);
            (
                RemovedHeldStar {
                    outside_id: entry.outside_id,
                    provider: entry.provider,
                    external_id: entry.external_id,
                    library_id: entry.state.library_id().map(str::to_string),
                },
                file,
            )
        };
        self.save_file(&to_save);
        self.publish_kept();
        Some(removed)
    }

    /// Marks an entry as already synced to an owned Navidrome `library_id` while preserving its
    /// click-time `starred_at` (or recording `now` if not previously held).
    pub fn mark_synced_copy(&self, user: &str, outside_id: &str, library_id: &str) {
        let ukey = user_key(user);
        let now = self.clock.now();
        let to_save = {
            let mut state = self.state.lock();
            let Some(entry) = state
                .entries
                .iter_mut()
                .find(|e| user_key(&e.user) == ukey && e.outside_id == outside_id)
            else {
                return;
            };
            entry.state = HeldStarState::Synced {
                library_id: library_id.to_string(),
                synced_at: Some(now),
            };
            state.revision += 1;
            self.refresh_flags(&state);
            self.snapshot_file(&state)
        };
        self.save_file(&to_save);
    }

    /// Transitions an entry for `(user, provider, external_id)` to `LandedPendingSync` if it is
    /// currently held, and kicks off background Navidrome sync if credentials are available.
    pub fn note_landed(self: &Arc<Self>, user: &str, provider: &str, external_id: &str, library_id: &str) {
        let ukey = user_key(user);
        let track_key = acquisition_tracker::key_of(provider, external_id);
        let (cred, to_save) = {
            let mut state = self.state.lock();
            let Some(entry) = state.entries.iter_mut().find(|e| {
                user_key(&e.user) == ukey
                    && (e.key == track_key || e.outside_id == external_id)
                    && !e.state.is_synced()
            }) else {
                return;
            };
            entry.state = HeldStarState::LandedPendingSync {
                library_id: library_id.to_string(),
            };
            state.revision += 1;
            self.refresh_flags(&state);
            let cred = state.ram_credentials.get(&ukey).cloned();
            (cred, self.snapshot_file(&state))
        };
        self.save_file(&to_save);
        if let Some(cred) = cred {
            self.trigger_lazy_sync(user, cred);
        }
    }

    /// Returns whether `user` has a held star (any state) for `(provider, external_id)`.
    pub fn holds_song(&self, user: &str, provider: &str, external_id: &str) -> bool {
        let ukey = user_key(user);
        let track_key = acquisition_tracker::key_of(provider, external_id);
        self.state
            .lock()
            .entries
            .iter()
            .any(|e| user_key(&e.user) == ukey && e.key == track_key)
    }

    /// Returns the persisted Navidrome `library_id` for `outside_id` if it has already landed for
    /// `user`.
    pub fn library_copy_of(&self, user: &str, outside_id: &str) -> Option<String> {
        let ukey = user_key(user);
        self.state
            .lock()
            .entries
            .iter()
            .find(|e| user_key(&e.user) == ukey && e.outside_id == outside_id)
            .and_then(|e| e.state.library_id().map(str::to_string))
    }

    /// Returns a read snapshot of all held stars and strict click-time timestamp overrides for
    /// `user`.
    pub fn for_user(&self, user: &str) -> UserHeldStars {
        if !self.has_any() || dotnet::is_blank(user) {
            return UserHeldStars::default();
        }
        let ukey = user_key(user);
        let mut out = UserHeldStars::default();
        let state = self.state.lock();
        for entry in state.entries.iter().filter(|e| user_key(&e.user) == ukey) {
            out.timestamp_overrides
                .insert(entry.outside_id.clone(), entry.starred_at);
            out.outside_timestamps
                .insert(entry.outside_id.clone(), entry.starred_at);
            if let Some(lib_id) = entry.state.library_id() {
                out.timestamp_overrides
                    .insert(lib_id.to_string(), entry.starred_at);
                out.library_timestamps
                    .insert(lib_id.to_string(), entry.starred_at);
            }
            if !entry.state.is_synced() {
                out.pending_outside.push(entry.clone());
            }
        }
        out.pending_outside.sort_by(|a, b| {
            b.starred_at
                .cmp(&a.starred_at)
                .then_with(|| a.outside_id.cmp(&b.outside_id))
        });
        out
    }

    /// Prunes `Synced` entries whose `library_id` is no longer starred in Navidrome (for example,
    /// when a user unstarred the song directly in Navidrome's web UI bypassing Octo).
    pub fn reconcile_with_navidrome(&self, user: &str, navidrome_starred_ids: &HashSet<String>) {
        if !self.has_any() || dotnet::is_blank(user) {
            return;
        }
        let ukey = user_key(user);
        let now = self.clock.now();
        let to_save = {
            let mut state = self.state.lock();
            let before = state.entries.len();
            state.entries.retain(|e| {
                if user_key(&e.user) != ukey {
                    return true;
                }
                match &e.state {
                    HeldStarState::Synced {
                        library_id,
                        synced_at,
                    } => {
                        if navidrome_starred_ids.contains(library_id) {
                            return true;
                        }
                        let elapsed = synced_at
                            .map(|at| now.signed_duration_since(at))
                            .and_then(|d| d.to_std().ok())
                            .unwrap_or(SYNCED_RECONCILE_GRACE);
                        elapsed < SYNCED_RECONCILE_GRACE
                    }
                    _ => true,
                }
            });
            if state.entries.len() == before {
                return;
            }
            state.revision += 1;
            self.refresh_flags(&state);
            self.snapshot_file(&state)
        };
        self.save_file(&to_save);
        self.publish_kept();
    }

    /// Records the user's current token in memory and spawns a non-blocking background sync task
    /// if the user has any `LandedPendingSync` entries awaiting Navidrome `rest/star`.
    pub fn trigger_lazy_sync(self: &Arc<Self>, user: &str, credential: SubsonicCredential) {
        if dotnet::is_blank(user) {
            return;
        }
        let ukey = user_key(user);
        let clean_cred = credential.without_password();
        let pending: Vec<(String, String, String)> = {
            let mut state = self.state.lock();
            state.ram_credentials.insert(ukey.clone(), clean_cred.clone());
            if state.syncing_users.contains(&ukey) {
                return;
            }
            let items: Vec<(String, String, String)> = state
                .entries
                .iter()
                .filter_map(|e| {
                    if user_key(&e.user) != ukey {
                        return None;
                    }
                    match &e.state {
                        HeldStarState::LandedPendingSync { library_id } => {
                            Some((e.outside_id.clone(), e.key.clone(), library_id.clone()))
                        }
                        _ => None,
                    }
                })
                .collect();
            if items.is_empty() {
                return;
            }
            state.syncing_users.insert(ukey.clone());
            items
        };

        let stars = Arc::clone(self);
        let who = user.trim().to_string();
        let spawn_handle = tokio::runtime::Handle::try_current();
        if let Ok(handle) = spawn_handle {
            handle.spawn(async move {
                stars.run_sync_batch(&ukey, &who, &clean_cred, pending).await;
            });
        } else {
            // No tokio runtime (sync unit test); release syncing flag.
            self.state.lock().syncing_users.remove(&ukey);
        }
    }

    async fn run_sync_batch(
        &self,
        ukey: &str,
        who: &str,
        credential: &SubsonicCredential,
        pending: Vec<(String, String, String)>,
    ) {
        for (outside_id, track_key, library_id) in pending {
            let effective_id = self.resolve_member_library_id(who, &track_key, &library_id).await;
            let Some(target_id) = effective_id else {
                continue;
            };
            match self.star_in_navidrome(credential, who, &target_id).await {
                Ok(true) => {
                    let now = self.clock.now();
                    let to_save = {
                        let mut state = self.state.lock();
                        if let Some(entry) = state.entries.iter_mut().find(|e| {
                            user_key(&e.user) == ukey
                                && e.outside_id == outside_id
                                && matches!(e.state, HeldStarState::LandedPendingSync { .. })
                        }) {
                            entry.state = HeldStarState::Synced {
                                library_id: target_id.clone(),
                                synced_at: Some(now),
                            };
                            state.revision += 1;
                            self.refresh_flags(&state);
                            Some(self.snapshot_file(&state))
                        } else {
                            None
                        }
                    };
                    if let Some(file) = to_save {
                        self.save_file(&file);
                    }
                }
                Ok(false) => {
                    debug!("HeldStars: Navidrome refused star of {target_id} for {who}; will retry lazily");
                }
                Err(e) => {
                    debug!("HeldStars: could not sync star {target_id} for {who}: {e}");
                }
            }
        }
        self.state.lock().syncing_users.remove(ukey);
    }

    async fn resolve_member_library_id(
        &self,
        who: &str,
        track_key: &str,
        library_id: &str,
    ) -> Option<String> {
        let Some(copies) = self.copies.get() else {
            return Some(library_id.to_string());
        };
        // Check if this user has a personal library copy under Family mode; if not a member,
        // `own_copy_of` returns None and we fall back to the shared library copy.
        if let Some(own) = copies.own_copy_of(who, track_key, library_id).await {
            return Some(own);
        }
        Some(library_id.to_string())
    }

    async fn star_in_navidrome(
        &self,
        credential: &SubsonicCredential,
        who: &str,
        library_id: &str,
    ) -> anyhow::Result<bool> {
        let get_body = self
            .call("rest/getSong", credential.parameters(&[("id", library_id)]))
            .await?;
        if response_has_starred(&get_body) {
            return Ok(true);
        }
        let star_body = self
            .call("rest/star", credential.parameters(&[("id", library_id)]))
            .await?;
        let ok = response_is_ok(&star_body);
        if ok {
            info!("HeldStars: synced favorite {library_id} to Navidrome for {who}");
        }
        Ok(ok)
    }

    async fn call(
        &self,
        endpoint: &str,
        mut parameters: IndexMap<String, String>,
    ) -> anyhow::Result<Vec<u8>> {
        if let Some(members) = self.members.get() {
            members.refresh_parameters(&mut parameters);
        }
        let seam_call = self.seams.lock().call.clone();
        if let Some(call) = seam_call {
            return call(endpoint.to_string(), parameters).await;
        }
        let Some(navidrome) = &self.navidrome else {
            anyhow::bail!("there is no Navidrome to call");
        };
        Ok(navidrome.proxy.relay(endpoint, &parameters).await?.body.to_vec())
    }

    fn on_ended(self: &Arc<Self>, end: &AcquisitionEnd) {
        if !self.has_any() {
            return;
        }
        let mut to_sync: Vec<(String, SubsonicCredential)> = Vec::new();
        let mut to_watch: Vec<(String, String, String, String, String, String)> = Vec::new();
        let mut changed = false;

        let to_save = {
            let mut state = self.state.lock();
            let ram_creds = state.ram_credentials.clone();
            for entry in &mut state.entries {
                if entry.key != end.key {
                    continue;
                }
                if entry.state.is_synced() {
                    continue;
                }
                let ukey = user_key(&entry.user);
                let landed = end.landing_of(&entry.user).or_else(|| {
                    if end.done {
                        Some((end.library_id.clone(), end.path.clone()))
                    } else {
                        None
                    }
                });
                match landed {
                    Some((Some(library_id), _)) if !dotnet::is_blank(&library_id) => {
                        entry.state = HeldStarState::LandedPendingSync { library_id };
                        changed = true;
                        if let Some(cred) = ram_creds.get(&ukey) {
                            to_sync.push((entry.user.clone(), cred.clone()));
                        }
                    }
                    Some((None, Some(path))) if !dotnet::is_blank(&path) => {
                        to_watch.push((
                            entry.user.clone(),
                            entry.provider.clone(),
                            entry.external_id.clone(),
                            end.artist.clone().unwrap_or_default(),
                            end.title.clone().unwrap_or_default(),
                            path,
                        ));
                    }
                    _ => {
                        // Download failed or ended without a file: keep favorite as StreamOnly!
                        if !end.done && entry.state == HeldStarState::Downloading {
                            entry.state = HeldStarState::StreamOnly;
                            changed = true;
                        }
                    }
                }
            }
            if changed {
                state.revision += 1;
                self.refresh_flags(&state);
                Some(self.snapshot_file(&state))
            } else {
                None
            }
        };

        if let Some(file) = to_save {
            self.save_file(&file);
        }
        for (user, cred) in to_sync {
            self.trigger_lazy_sync(&user, cred);
        }
        for (user, provider, external_id, artist, title, path) in to_watch {
            self.watch_path_then_land(user, provider, external_id, artist, title, path);
        }
    }

    fn watch_path_then_land(
        self: &Arc<Self>,
        user: String,
        provider: String,
        external_id: String,
        artist: String,
        title: String,
        path: String,
    ) {
        let Ok(handle) = tokio::runtime::Handle::try_current() else {
            return;
        };
        let stars = Arc::clone(self);
        handle.spawn(async move {
            let seams = stars.seams.lock().clone();
            let Some(lookup) = seams.library_lookup.or_else(|| stars.resolve_lookup()) else {
                return;
            };
            for attempt in 0..seams.visibility_attempts.max(1) {
                if attempt > 0 {
                    tokio::time::sleep(seams.visibility_poll).await;
                }
                let id = lookup(artist.clone(), title.clone(), path.clone())
                    .await
                    .ok()
                    .flatten();
                if let Some(library_id) = id.filter(|i| !dotnet::is_blank(i)) {
                    stars.note_landed(&user, &provider, &external_id, &library_id);
                    return;
                }
            }
        });
    }

    fn resolve_lookup(&self) -> Option<LibraryLookup> {
        let navidrome = self.navidrome.as_ref()?;
        navidrome.identity.get_scan_auth()?;
        let resolver = navidrome.resolver.clone();
        Some(Arc::new(move |artist, title, path| {
            let resolver = resolver.clone();
            async move { Ok(resolver.find_id_by_path(&artist, &title, &path).await) }.boxed()
        }))
    }

    fn publish_kept(&self) {
        let Some(kept) = self.kept.get() else {
            return;
        };
        let (revision, by_user, stale_users) = {
            let mut state = self.state.lock();
            let mut by_user: HashMap<String, Vec<(String, SoulseekRouting)>> = HashMap::new();
            for entry in &state.entries {
                if let Some(seed) = &entry.seed {
                    by_user
                        .entry(user_key(&entry.user))
                        .or_default()
                        .push((entry.outside_id.clone(), seed.clone()));
                }
            }
            let current_keys: HashSet<String> = by_user.keys().cloned().collect();
            let stale: Vec<String> = state.pinned_users.difference(&current_keys).cloned().collect();
            state.pinned_users = current_keys;
            (state.revision, by_user, stale)
        };

        for ukey in stale_users {
            let pin_key = star_pin_key(&ukey);
            kept.registry.set_kept(&pin_key, revision, Vec::new());
            kept.seed_index.set(&pin_key, revision, Vec::new());
        }
        for (ukey, seeds) in by_user {
            let pin_key = star_pin_key(&ukey);
            let arc_seeds: Vec<(String, Arc<SoulseekRouting>)> = seeds
                .iter()
                .map(|(id, routing)| (id.clone(), Arc::new(routing.clone())))
                .collect();
            kept.registry.set_kept(&pin_key, revision, seeds);
            kept.seed_index.set(&pin_key, revision, arc_seeds);
        }
    }

    fn refresh_flags(&self, state: &State) {
        self.has_any.store(!state.entries.is_empty(), Ordering::Relaxed);
        self.has_pending_sync.store(
            state.entries.iter().any(|e| e.state.is_pending_sync()),
            Ordering::Relaxed,
        );
    }

    fn snapshot_file(&self, state: &State) -> HeldStarsFile {
        HeldStarsFile {
            version: FILE_VERSION,
            revision: state.revision,
            entries: state.entries.clone(),
        }
    }

    fn save_file(&self, file: &HeldStarsFile) {
        let Some(path) = self.path.as_deref() else {
            return;
        };
        match serde_json::to_string_pretty(file) {
            Ok(json) => {
                if let Err(e) = state_file::save_atomic(path, &json) {
                    warn!("HeldStars: failed to save {}: {e}", path.display());
                }
            }
            Err(e) => warn!("HeldStars: failed to serialize state: {e}"),
        }
    }
}

impl Drop for HeldStars {
    fn drop(&mut self) {
        self.tracker.unsubscribe_ended(self.subscription);
    }
}

fn user_key(user: &str) -> String {
    user.trim().to_ascii_lowercase()
}

fn star_pin_key(ukey: &str) -> String {
    format!("s{ukey}")
}

fn load_file(path: &Path) -> Option<HeldStarsFile> {
    let text = state_file::read_text(path).ok()??;
    match serde_json::from_str::<HeldStarsFile>(&text) {
        Ok(file) => Some(file),
        Err(e) => {
            warn!("HeldStars: ignoring unreadable {}: {e}", path.display());
            None
        }
    }
}

fn response_is_ok(body: &[u8]) -> bool {
    let Ok(val) = serde_json::from_slice::<serde_json::Value>(body) else {
        return std::str::from_utf8(body).is_ok_and(|text| text.contains("status=\"ok\""));
    };
    val.get("subsonic-response")
        .and_then(|r| r.get("status"))
        .and_then(serde_json::Value::as_str)
        .is_some_and(|s| s.eq_ignore_ascii_case("ok"))
}

fn response_has_starred(body: &[u8]) -> bool {
    let Ok(val) = serde_json::from_slice::<serde_json::Value>(body) else {
        return std::str::from_utf8(body).is_ok_and(|text| text.contains("starred=\""));
    };
    val.get("subsonic-response")
        .and_then(|r| r.get("song"))
        .and_then(|s| s.get("starred"))
        .and_then(serde_json::Value::as_str)
        .is_some_and(|s| !s.is_empty())
}

#[cfg(test)]
mod tests {
    use super::*;
    use tempfile::tempdir;

    fn make_tracker() -> Arc<AcquisitionTracker> {
        Arc::new(AcquisitionTracker::new(None, Clock::system()))
    }

    fn sample_snapshot(title: &str) -> SongSnapshot {
        SongSnapshot {
            title: title.to_string(),
            artist: "Artist".to_string(),
            album: "Album".to_string(),
            seconds: Some(200),
            ..Default::default()
        }
    }

    fn cred(user: &str) -> SubsonicCredential {
        let mut params = IndexMap::new();
        params.insert("u".to_string(), user.to_string());
        params.insert("t".to_string(), "tok".to_string());
        params.insert("s".to_string(), "salt".to_string());
        SubsonicCredential::from(&params).expect("credential")
    }

    #[test]
    fn persists_across_restart_and_pins_seeds() {
        let dir = tempdir().unwrap();
        let path = dir.path().join("held-stars.json");
        let tracker = make_tracker();
        let stars = HeldStars::new(Some(path.clone()), tracker.clone(), None, Clock::system());
        let registry = Arc::new(ExternalIdRegistry::new(None::<PathBuf>));
        let seed_index = Arc::new(SeedIndex::new());
        stars.attach_kept(registry.clone(), seed_index.clone());

        let routing = SoulseekRouting {
            artist: Some("Artist".into()),
            title: Some("Song One".into()),
            ..Default::default()
        };
        let t1 = stars.star(
            "alice",
            "ext1",
            "soulseek",
            "ext1",
            Some(routing.clone()),
            sample_snapshot("Song One"),
            Some(&cred("alice")),
            false,
        );
        assert!(stars.has_any());
        assert_eq!(
            seed_index.find("ext1").unwrap().title.as_deref(),
            Some("Song One")
        );

        // Reload from disk (simulating restart)
        let tracker2 = make_tracker();
        let reloaded = HeldStars::new(Some(path), tracker2, None, Clock::system());
        let registry2 = Arc::new(ExternalIdRegistry::new(None::<PathBuf>));
        let seed_index2 = Arc::new(SeedIndex::new());
        reloaded.attach_kept(registry2.clone(), seed_index2.clone());
        registry2.finish_start();

        let snap = reloaded.for_user("alice");
        assert_eq!(snap.pending_outside.len(), 1);
        assert_eq!(snap.pending_outside[0].outside_id, "ext1");
        assert_eq!(snap.pending_outside[0].starred_at, t1);
        assert_eq!(
            seed_index2.find("ext1").unwrap().title.as_deref(),
            Some("Song One")
        );
    }

    #[test]
    fn failed_download_transitions_to_stream_only_without_losing_star() {
        let tracker = make_tracker();
        let stars = HeldStars::new(None, tracker.clone(), None, Clock::system());
        stars.star(
            "alice",
            "ext1",
            "soulseek",
            "ext1",
            None,
            sample_snapshot("Song One"),
            None,
            false,
        );
        stars.on_ended(&AcquisitionEnd {
            key: acquisition_tracker::key_of("soulseek", "ext1"),
            artist: Some("Artist".into()),
            title: Some("Song One".into()),
            done: false,
            library_id: None,
            album_keys: vec![],
            path: None,
            already_there: false,
            wants: vec![],
        });

        let snap = stars.for_user("alice");
        assert_eq!(snap.pending_outside.len(), 1);
        assert_eq!(snap.pending_outside[0].state, HeldStarState::StreamOnly);
    }

    #[tokio::test]
    async fn lazy_sync_stars_landed_song_after_restart_and_preserves_click_time() {
        let dir = tempdir().unwrap();
        let path = dir.path().join("held-stars.json");
        let tracker = make_tracker();
        let stars = HeldStars::new(Some(path.clone()), tracker.clone(), None, Clock::system());
        let click_time = stars.star(
            "alice",
            "ext1",
            "soulseek",
            "ext1",
            None,
            sample_snapshot("Song One"),
            None,
            false,
        );
        // Song lands while no RAM credentials are held (e.g. after restart)
        stars.note_landed("alice", "soulseek", "ext1", "nav-42");
        assert!(stars.has_pending_sync_for("alice"));

        // Reload from disk and trigger lazy sync on next authenticated request
        let reloaded = HeldStars::new(Some(path), make_tracker(), None, Clock::system());
        assert!(reloaded.has_pending_sync_for("alice"));

        let calls: Arc<Mutex<Vec<String>>> = Arc::new(Mutex::new(Vec::new()));
        let calls_capture = Arc::clone(&calls);
        reloaded.configure(|seams| {
            seams.call = Some(Arc::new(move |endpoint, params| {
                let calls = Arc::clone(&calls_capture);
                async move {
                    let id = params.get("id").cloned().unwrap_or_default();
                    calls.lock().push(format!("{endpoint}:{id}"));
                    if endpoint == "rest/getSong" {
                        Ok(br#"{"subsonic-response":{"status":"ok","song":{"id":"nav-42"}}}"#.to_vec())
                    } else {
                        Ok(br#"{"subsonic-response":{"status":"ok"}}"#.to_vec())
                    }
                }
                .boxed()
            }));
        });

        reloaded.trigger_lazy_sync("alice", cred("alice"));
        // Wait briefly for spawned sync task
        for _ in 0..40 {
            if !reloaded.has_pending_sync_for("alice") {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        assert!(!reloaded.has_pending_sync_for("alice"));
        assert_eq!(
            *calls.lock(),
            vec!["rest/getSong:nav-42".to_string(), "rest/star:nav-42".to_string()]
        );

        let snap = reloaded.for_user("alice");
        assert!(snap.pending_outside.is_empty());
        assert_eq!(snap.library_timestamps.get("nav-42"), Some(&click_time));
        assert_eq!(
            reloaded.library_copy_of("alice", "ext1").as_deref(),
            Some("nav-42")
        );

        // Unstarring by library_id removes it cleanly
        let removed = reloaded.unstar("alice", "nav-42").expect("removed");
        assert_eq!(removed.outside_id, "ext1");
        assert_eq!(removed.library_id.as_deref(), Some("nav-42"));
        assert!(!reloaded.has_any());
    }

    #[test]
    fn strict_click_order_survives_out_of_order_landings_and_reconcile_prunes_stale_synced() {
        let base = DateTime::parse_from_rfc3339("2026-12-13T12:00:00Z")
            .unwrap()
            .with_timezone(&Utc);
        let tick = Arc::new(Mutex::new(base));
        let tick_clock = Arc::clone(&tick);
        let clock = Clock::new(move || *tick_clock.lock());
        let stars = HeldStars::new(None, make_tracker(), None, clock);

        // User clicks Track A at 12:00, Track B at 12:01
        let t_a = stars.star(
            "alice",
            "extA",
            "soulseek",
            "extA",
            None,
            sample_snapshot("Track A"),
            None,
            false,
        );
        *tick.lock() = base + chrono::Duration::seconds(60);
        let t_b = stars.star(
            "alice",
            "extB",
            "soulseek",
            "extB",
            None,
            sample_snapshot("Track B"),
            None,
            false,
        );

        // Track B lands first (12:02), Track A lands later (12:05)
        *tick.lock() = base + chrono::Duration::seconds(120);
        stars.mark_synced_copy("alice", "extB", "libB");
        *tick.lock() = base + chrono::Duration::seconds(300);
        stars.mark_synced_copy("alice", "extA", "libA");

        // Strict click-time overrides preserve T_A < T_B even though libA synced after libB!
        let snap = stars.for_user("alice");
        assert_eq!(snap.library_timestamps.get("libA"), Some(&t_a));
        assert_eq!(snap.library_timestamps.get("libB"), Some(&t_b));
        assert!(snap.library_timestamps["libB"] > snap.library_timestamps["libA"]);

        // Reconciling with Navidrome after grace period prunes a song unstarred directly in Navidrome
        *tick.lock() = base + chrono::Duration::seconds(600);
        let mut nav_ids = HashSet::new();
        nav_ids.insert("libB".to_string());
        stars.reconcile_with_navidrome("alice", &nav_ids);
        let after = stars.for_user("alice");
        assert!(!after.library_timestamps.contains_key("libA"));
        assert_eq!(after.library_timestamps.get("libB"), Some(&t_b));
    }
}
