//! Global track play counts fetched from YouTube Music via `yt-dlp-shim` and cached in
//! `<config>/global-plays.db`.
//!
//! Reads are served immediately from SQLite (stale-while-revalidate), while missing or stale
//! entries trigger deduplicated, low-priority background refreshes (artist top-100 batch,
//! album batch, or capped single-track search fallback) so page opens and playback are never
//! blocked.

use std::collections::{HashMap, HashSet};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use chrono::Utc;
use octo_core::common::SongIdentity;
use octo_core::settings::SettingsStore;
use octo_store::{Migration, Schema, Store};
use parking_lot::Mutex;
use rusqlite::{OptionalExtension, params};
use tokio::sync::{OnceCell, Semaphore};
use tracing::{debug, warn};

use crate::services::you_tube::you_tube_music_client::{YouTubeMusicClient, YtmRow};

/// The SQLite cache file inside the config directory.
pub const GLOBAL_PLAYS_DB: &str = "global-plays.db";

/// Negative cache TTL: do not re-query tracks that returned no play count for 24 hours.
pub const NEGATIVE_TTL_MS: i64 = 24 * 60 * 60 * 1000;

/// Maximum individual track searches enqueued from a single list visit (playlists/favorites).
pub const MAX_SINGLE_TRACKS_PER_VISIT: usize = 15;

/// Concurrent background refresh workers hitting `yt-dlp-shim` `/ytm/*-plays`.
const MAX_REFRESH_CONCURRENCY: usize = 2;

const MIGRATIONS: &[Migration] = &[Migration {
    to_version: 1,
    sql: "
        CREATE TABLE track_plays (
            norm_key    TEXT NOT NULL PRIMARY KEY,
            artist      TEXT NOT NULL,
            title       TEXT NOT NULL,
            plays       INTEGER,
            video_id    TEXT,
            source      TEXT NOT NULL,
            fetched_ms  INTEGER NOT NULL
        ) STRICT, WITHOUT ROWID;
        CREATE INDEX track_plays_fetched ON track_plays (fetched_ms);

        CREATE TABLE collection_sync (
            kind        TEXT NOT NULL,
            norm_key    TEXT NOT NULL,
            fetched_ms  INTEGER NOT NULL,
            PRIMARY KEY (kind, norm_key)
        ) STRICT, WITHOUT ROWID;
    ",
}];

const SCHEMA: Schema = Schema {
    version: 1,
    min_reader_version: 1,
    migrations: MIGRATIONS,
};

/// One track whose global play count is being looked up or refreshed.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TrackQuery {
    pub id: String,
    pub artist: String,
    pub title: String,
    pub album: Option<String>,
}

/// Hint describing what kind of page requested the lookup, used to pick the best batch strategy.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RefreshScope {
    Artist(String),
    Album { artist: String, album: String },
    List,
}

/// Result of a single SQLite batch lookup.
#[derive(Debug, Clone, Default)]
pub struct LookupBatch {
    /// Known positive play counts keyed by `norm_key`.
    pub by_key: HashMap<String, i64>,
    /// Tracks that are either absent from the cache or older than the configured TTL.
    pub need_refresh: Vec<TrackQuery>,
}

/// Snapshot for the Admin UI status panel.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize)]
#[serde(rename_all = "camelCase")]
pub struct GlobalPlaysStats {
    pub enabled: bool,
    pub offered: bool,
    pub shim_configured: bool,
    pub ttl_days: u32,
    pub cached_tracks: u64,
}

/// Normalized track key (`artist|title`) matching across library copies, external tracks, and
/// remastered/featured editions via [`SongIdentity::match_key`].
pub fn track_norm_key(artist: &str, title: &str) -> Option<String> {
    let artist = artist.trim();
    let title = title.trim();
    if artist.is_empty() || title.is_empty() {
        return None;
    }
    let key = SongIdentity::match_key(artist, title);
    let (a, t) = key.split_once('|')?;
    if a.is_empty() || t.is_empty() {
        return None;
    }
    Some(key)
}

fn collection_norm_key(parts: &[&str]) -> Option<String> {
    let normed: Vec<String> = parts.iter().map(|part| SongIdentity::key(part.trim())).collect();
    if normed.iter().any(|s| s.is_empty()) {
        return None;
    }
    Some(normed.join("|"))
}

struct UpsertTrack {
    norm_key: String,
    artist: String,
    title: String,
    plays: Option<i64>,
    video_id: Option<String>,
}

pub struct GlobalPlaysService {
    path: PathBuf,
    store: OnceCell<Option<Store>>,
    settings: Arc<SettingsStore>,
    ytm: Arc<YouTubeMusicClient>,
    has_any: AtomicBool,
    in_flight: Mutex<HashSet<String>>,
    semaphore: Arc<Semaphore>,
}

impl GlobalPlaysService {
    pub fn new(path: PathBuf, settings: Arc<SettingsStore>, ytm: Arc<YouTubeMusicClient>) -> Self {
        Self {
            path,
            store: OnceCell::new(),
            settings,
            ytm,
            has_any: AtomicBool::new(false),
            in_flight: Mutex::new(HashSet::new()),
            semaphore: Arc::new(Semaphore::new(MAX_REFRESH_CONCURRENCY)),
        }
    }

    pub fn in_config(config_dir: &Path, settings: Arc<SettingsStore>, ytm: Arc<YouTubeMusicClient>) -> Self {
        Self::new(config_dir.join(GLOBAL_PLAYS_DB), settings, ytm)
    }

    /// Whether `octoGlobalPlays` v1 should be advertised to clients and song rows filled.
    /// Requires `Subsonic:GlobalPlays` AND either a configured `yt-dlp-shim` or cached rows.
    pub fn offered(&self) -> bool {
        let sub = &self.settings.current().subsonic;
        sub.global_plays && (self.ytm.configured() || self.has_any())
    }

    pub fn has_any(&self) -> bool {
        self.has_any.load(Ordering::Relaxed)
    }

    pub fn can_fetch_remote(&self) -> bool {
        let sub = &self.settings.current().subsonic;
        sub.global_plays && sub.outside_music.shows_outside() && self.ytm.configured()
    }

    fn positive_ttl_ms(&self) -> i64 {
        let days = self
            .settings
            .current()
            .subsonic
            .global_plays_ttl_days
            .clamp(1, 90);
        i64::from(days) * 24 * 60 * 60 * 1000
    }

    async fn store(&self) -> Option<&Store> {
        self.store
            .get_or_init(|| async {
                let store = match Store::open(&self.path, SCHEMA) {
                    Ok(store) => store,
                    Err(error) => {
                        warn!(error = %error, "global-plays cache {} could not be opened", self.path.display());
                        return None;
                    }
                };
                match store.opened().await {
                    Ok(()) => {
                        if let Ok(count) = store
                            .read(|conn| {
                                conn.query_row(
                                    "SELECT COUNT(*) FROM track_plays WHERE plays IS NOT NULL AND plays > 0",
                                    [],
                                    |row| row.get::<_, i64>(0),
                                )
                            })
                            .await
                            && count > 0
                        {
                            self.has_any.store(true, Ordering::Relaxed);
                        }
                        Some(store)
                    }
                    Err(error) => {
                        warn!(error = %error, "global-plays cache {} could not be opened", self.path.display());
                        None
                    }
                }
            })
            .await
            .as_ref()
    }

    /// Read cached play counts for `tracks` in a single SQLite read transaction.
    pub async fn lookup_batch(&self, tracks: &[TrackQuery]) -> LookupBatch {
        let mut out = LookupBatch::default();
        if tracks.is_empty() {
            return out;
        }
        let mut keyed: Vec<(String, TrackQuery)> = Vec::with_capacity(tracks.len());
        let mut unique_keys: Vec<String> = Vec::new();
        let mut seen_keys: HashSet<String> = HashSet::new();
        for t in tracks {
            if let Some(key) = track_norm_key(&t.artist, &t.title) {
                if seen_keys.insert(key.clone()) {
                    unique_keys.push(key.clone());
                }
                keyed.push((key, t.clone()));
            }
        }
        if unique_keys.is_empty() {
            return out;
        }

        let Some(store) = self.store().await else {
            out.need_refresh = keyed.into_iter().map(|(_, t)| t).collect();
            return out;
        };

        let keys_for_read = unique_keys.clone();
        let rows_res = store
            .read(move |conn| {
                let mut map: HashMap<String, (Option<i64>, i64)> = HashMap::new();
                // Chunk to stay comfortably below SQLite's parameter limit.
                for chunk in keys_for_read.chunks(400) {
                    let placeholders = vec!["?"; chunk.len()].join(",");
                    let sql = format!(
                        "SELECT norm_key, plays, fetched_ms FROM track_plays WHERE norm_key IN ({placeholders})"
                    );
                    let mut stmt = conn.prepare(&sql)?;
                    let params = rusqlite::params_from_iter(chunk.iter());
                    let iter = stmt.query_map(params, |row| {
                        Ok((
                            row.get::<_, String>(0)?,
                            row.get::<_, Option<i64>>(1)?,
                            row.get::<_, i64>(2)?,
                        ))
                    })?;
                    for item in iter {
                        let (k, plays, fetched_ms) = item?;
                        map.insert(k, (plays, fetched_ms));
                    }
                }
                Ok(map)
            })
            .await;

        let found = match rows_res {
            Ok(map) => map,
            Err(error) => {
                warn!(error = %error, "global-plays batch read failed");
                HashMap::new()
            }
        };

        let now_ms = Utc::now().timestamp_millis();
        let pos_ttl = self.positive_ttl_ms();
        let mut need_seen = HashSet::new();

        for (key, track) in keyed {
            match found.get(&key) {
                Some((Some(plays), fetched_ms)) if *plays > 0 => {
                    out.by_key.insert(key.clone(), *plays);
                    if now_ms.saturating_sub(*fetched_ms) > pos_ttl && need_seen.insert(key) {
                        out.need_refresh.push(track);
                    }
                }
                Some((_, fetched_ms)) => {
                    if now_ms.saturating_sub(*fetched_ms) > NEGATIVE_TTL_MS && need_seen.insert(key) {
                        out.need_refresh.push(track);
                    }
                }
                None => {
                    if need_seen.insert(key) {
                        out.need_refresh.push(track);
                    }
                }
            }
        }
        out
    }

    /// Persist a batch of track play counts. When `prefer_max` is true (e.g. multiple rows from
    /// one artist/album search), keep the larger positive play count on conflict within the same
    /// batch, while allowing a newer refresh to overwrite older values.
    async fn upsert_tracks(&self, entries: Vec<UpsertTrack>, collection: Option<(&'static str, String)>) {
        if entries.is_empty() && collection.is_none() {
            return;
        }
        let Some(store) = self.store().await else {
            return;
        };
        let now_ms = Utc::now().timestamp_millis();
        // Deduplicate within batch, keeping the highest positive count for a normalized key.
        let mut deduped: HashMap<String, UpsertTrack> = HashMap::new();
        for entry in entries {
            match deduped.get_mut(&entry.norm_key) {
                Some(existing) => {
                    if entry.plays.unwrap_or(0) > existing.plays.unwrap_or(0) {
                        *existing = entry;
                    }
                }
                None => {
                    deduped.insert(entry.norm_key.clone(), entry);
                }
            }
        }
        let any_positive = deduped.values().any(|e| e.plays.is_some_and(|p| p > 0));
        let rows: Vec<UpsertTrack> = deduped.into_values().collect();
        let written = store
            .write(move |tx| {
                {
                    let mut stmt = tx.prepare(
                        "INSERT INTO track_plays (norm_key, artist, title, plays, video_id, source, fetched_ms)
                         VALUES (?1, ?2, ?3, ?4, ?5, 'ytm', ?6)
                         ON CONFLICT (norm_key) DO UPDATE SET
                             artist = excluded.artist,
                             title = excluded.title,
                             plays = COALESCE(excluded.plays, track_plays.plays),
                             video_id = COALESCE(excluded.video_id, track_plays.video_id),
                             fetched_ms = excluded.fetched_ms",
                    )?;
                    for row in rows {
                        stmt.execute(params![
                            row.norm_key,
                            row.artist,
                            row.title,
                            row.plays,
                            row.video_id,
                            now_ms
                        ])?;
                    }
                }
                if let Some((kind, norm_key)) = collection {
                    tx.execute(
                        "INSERT INTO collection_sync (kind, norm_key, fetched_ms)
                         VALUES (?1, ?2, ?3)
                         ON CONFLICT (kind, norm_key) DO UPDATE SET fetched_ms = excluded.fetched_ms",
                        params![kind, norm_key, now_ms],
                    )?;
                }
                Ok(())
            })
            .await;
        match written {
            Ok(()) => {
                if any_positive {
                    self.has_any.store(true, Ordering::Relaxed);
                }
            }
            Err(error) => warn!(error = %error, "global-plays write failed"),
        }
    }

    async fn collection_fresh(&self, kind: &'static str, norm_key: &str) -> bool {
        let Some(store) = self.store().await else {
            return false;
        };
        let key = norm_key.to_string();
        let fetched = store
            .read(move |conn| {
                conn.query_row(
                    "SELECT fetched_ms FROM collection_sync WHERE kind = ?1 AND norm_key = ?2",
                    params![kind, key],
                    |row| row.get::<_, i64>(0),
                )
                .optional()
            })
            .await
            .ok()
            .flatten();
        let Some(fetched_ms) = fetched else {
            return false;
        };
        Utc::now().timestamp_millis().saturating_sub(fetched_ms) <= self.positive_ttl_ms()
    }

    /// Silently record any play counts piggybacked on existing `/ytm/search` responses.
    pub fn record_ytm_rows(self: &Arc<Self>, rows: &[YtmRow]) {
        if !self.settings.current().subsonic.global_plays {
            return;
        }
        let entries = ytm_rows_to_upserts(rows, None);
        if entries.is_empty() {
            return;
        }
        let this = Arc::clone(self);
        tokio::spawn(async move {
            this.upsert_tracks(entries, None).await;
        });
    }

    /// Schedule deduplicated background refreshes for `missing_or_stale` tracks.
    /// Returns `true` if any work was newly scheduled or is currently in-flight for these tracks.
    pub async fn schedule_refresh(
        self: &Arc<Self>,
        scope: RefreshScope,
        missing_or_stale: Vec<TrackQuery>,
    ) -> bool {
        if !self.can_fetch_remote() {
            return false;
        }
        let mut pending = false;

        match scope {
            RefreshScope::Artist(artist) if !artist.trim().is_empty() => {
                if let Some(norm) = collection_norm_key(&[&artist]) {
                    let flight_key = format!("artist:{norm}");
                    if self.is_in_flight(&flight_key) {
                        pending = true;
                    } else if !self.collection_fresh("artist", &norm).await {
                        self.spawn_artist_refresh(flight_key, norm, artist);
                        pending = true;
                    }
                }
                // Also handle remaining missing tracks by album if artist top-100 didn't cover them.
                if !pending && !missing_or_stale.is_empty() {
                    pending |= self.schedule_grouped_list(missing_or_stale).await;
                }
            }
            RefreshScope::Album { artist, album } if !album.trim().is_empty() => {
                if let Some(norm) = collection_norm_key(&[&artist, &album]) {
                    let flight_key = format!("album:{norm}");
                    if self.is_in_flight(&flight_key) {
                        pending = true;
                    } else if !self.collection_fresh("album", &norm).await {
                        self.spawn_album_refresh(flight_key, norm, artist, album);
                        pending = true;
                    }
                }
            }
            _ => {
                if !missing_or_stale.is_empty() {
                    pending |= self.schedule_grouped_list(missing_or_stale).await;
                }
            }
        }

        pending
    }

    async fn schedule_grouped_list(self: &Arc<Self>, tracks: Vec<TrackQuery>) -> bool {
        let mut pending = false;
        let mut by_album: HashMap<String, (String, String, Vec<TrackQuery>)> = HashMap::new();
        let mut no_album: Vec<TrackQuery> = Vec::new();

        for track in tracks {
            if let Some(album) = track.album.as_deref().map(str::trim).filter(|a| !a.is_empty())
                && let Some(key) = collection_norm_key(&[&track.artist, album])
            {
                by_album
                    .entry(key)
                    .or_insert_with(|| (track.artist.clone(), album.to_string(), Vec::new()))
                    .2
                    .push(track);
            } else {
                no_album.push(track);
            }
        }

        let mut singles: Vec<TrackQuery> = no_album;
        let mut by_artist: HashMap<String, (String, Vec<TrackQuery>)> = HashMap::new();

        for (norm, (artist, album, group)) in by_album {
            if group.len() >= 2 {
                let flight_key = format!("album:{norm}");
                if self.is_in_flight(&flight_key) {
                    pending = true;
                } else if !self.collection_fresh("album", &norm).await {
                    self.spawn_album_refresh(flight_key, norm, artist, album);
                    pending = true;
                }
            } else {
                singles.extend(group);
            }
        }

        for track in singles {
            if let Some(norm) = collection_norm_key(&[&track.artist]) {
                by_artist
                    .entry(norm)
                    .or_insert_with(|| (track.artist.clone(), Vec::new()))
                    .1
                    .push(track);
            }
        }

        let mut remaining_singles: Vec<TrackQuery> = Vec::new();
        for (norm, (artist, group)) in by_artist {
            if group.len() >= 3 {
                let flight_key = format!("artist:{norm}");
                if self.is_in_flight(&flight_key) {
                    pending = true;
                } else if !self.collection_fresh("artist", &norm).await {
                    self.spawn_artist_refresh(flight_key, norm, artist);
                    pending = true;
                } else {
                    remaining_singles.extend(group);
                }
            } else {
                remaining_singles.extend(group);
            }
        }

        for track in remaining_singles.into_iter().take(MAX_SINGLE_TRACKS_PER_VISIT) {
            if let Some(norm) = track_norm_key(&track.artist, &track.title) {
                let flight_key = format!("track:{norm}");
                if self.is_in_flight(&flight_key) {
                    pending = true;
                } else {
                    self.spawn_track_refresh(flight_key, norm, track.artist, track.title);
                    pending = true;
                }
            }
        }

        pending
    }

    fn is_in_flight(&self, key: &str) -> bool {
        self.in_flight.lock().contains(key)
    }

    fn try_claim(&self, key: &str) -> bool {
        self.in_flight.lock().insert(key.to_string())
    }

    fn release_claim(&self, key: &str) {
        self.in_flight.lock().remove(key);
    }

    fn spawn_artist_refresh(self: &Arc<Self>, flight_key: String, norm: String, artist: String) {
        if !self.try_claim(&flight_key) {
            return;
        }
        let this = Arc::clone(self);
        tokio::spawn(async move {
            let _permit = this.semaphore.acquire().await;
            let result = this.ytm.artist_plays(&artist, true).await;
            match result {
                Ok(Some((matched_artist, rows))) => {
                    let fallback_artist = matched_artist.as_deref().unwrap_or(&artist);
                    let entries = ytm_rows_to_upserts(&rows, Some(fallback_artist));
                    this.upsert_tracks(entries, Some(("artist", norm))).await;
                }
                Ok(None) => {
                    debug!("ytm artist_plays busy/unavailable for {artist}");
                }
                Err(error) => {
                    debug!("ytm artist_plays failed for {artist}: {error}");
                }
            }
            this.release_claim(&flight_key);
        });
    }

    fn spawn_album_refresh(
        self: &Arc<Self>,
        flight_key: String,
        norm: String,
        artist: String,
        album: String,
    ) {
        if !self.try_claim(&flight_key) {
            return;
        }
        let this = Arc::clone(self);
        tokio::spawn(async move {
            let _permit = this.semaphore.acquire().await;
            let result = this.ytm.album_plays(&artist, &album, true).await;
            match result {
                Ok(Some(rows)) => {
                    let entries = ytm_rows_to_upserts(&rows, Some(&artist));
                    this.upsert_tracks(entries, Some(("album", norm))).await;
                }
                Ok(None) => {
                    debug!("ytm album_plays busy/unavailable for {artist} - {album}");
                }
                Err(error) => {
                    debug!("ytm album_plays failed for {artist} - {album}: {error}");
                }
            }
            this.release_claim(&flight_key);
        });
    }

    fn spawn_track_refresh(
        self: &Arc<Self>,
        flight_key: String,
        norm: String,
        artist: String,
        title: String,
    ) {
        if !self.try_claim(&flight_key) {
            return;
        }
        let this = Arc::clone(self);
        tokio::spawn(async move {
            let _permit = this.semaphore.acquire().await;
            let query = format!("{artist} {title}");
            match this.ytm.search_limited_background(&query, "songs", 5).await {
                Ok(rows) => {
                    let mut entries = ytm_rows_to_upserts(&rows, None);
                    // Also record best match (or negative cache) specifically for the requested key.
                    let matched_exact = entries.iter().any(|e| e.norm_key == norm);
                    if !matched_exact {
                        let best_plays = rows
                            .iter()
                            .filter(|r| r.plays.is_some_and(|p| p > 0))
                            .find(|r| {
                                let row_artist = r.artists.first().map(String::as_str).unwrap_or("");
                                SongIdentity::same(
                                    &octo_core::common::song_identity::SongRef::new(&title, &artist),
                                    &octo_core::common::song_identity::SongRef::new(&r.title, row_artist),
                                    None,
                                )
                                .is_same()
                            })
                            .map(|r| (r.plays, Some(r.video_id.clone())));
                        let (plays, video_id) = best_plays.unwrap_or((None, None));
                        entries.push(UpsertTrack {
                            norm_key: norm,
                            artist: artist.clone(),
                            title: title.clone(),
                            plays,
                            video_id,
                        });
                    }
                    this.upsert_tracks(entries, None).await;
                }
                Err(_) => {
                    debug!("ytm background search skipped for {artist} - {title}");
                }
            }
            this.release_claim(&flight_key);
        });
    }

    /// Cache statistics for the Admin UI.
    pub async fn stats(&self) -> GlobalPlaysStats {
        let sub = &self.settings.current().subsonic;
        let cached_tracks = if let Some(store) = self.store().await {
            store
                .read(|conn| {
                    conn.query_row(
                        "SELECT COUNT(*) FROM track_plays WHERE plays IS NOT NULL AND plays > 0",
                        [],
                        |row| row.get::<_, i64>(0),
                    )
                })
                .await
                .unwrap_or(0)
                .max(0) as u64
        } else {
            0
        };
        if cached_tracks > 0 {
            self.has_any.store(true, Ordering::Relaxed);
        }
        GlobalPlaysStats {
            enabled: sub.global_plays,
            offered: self.offered(),
            shim_configured: self.ytm.configured(),
            ttl_days: sub.global_plays_ttl_days.clamp(1, 90),
            cached_tracks,
        }
    }

    /// Clear all cached play counts and collection sync timestamps.
    pub async fn clear(&self) -> anyhow::Result<()> {
        if let Some(store) = self.store().await {
            store
                .write(|tx| {
                    tx.execute("DELETE FROM track_plays", [])?;
                    tx.execute("DELETE FROM collection_sync", [])?;
                    Ok(())
                })
                .await?;
        }
        self.has_any.store(false, Ordering::Relaxed);
        Ok(())
    }

    /// Seed a cached play count directly (for tests).
    #[cfg(test)]
    pub async fn seed_for_test(&self, artist: &str, title: &str, plays: Option<i64>, fetched_ms: i64) {
        let Some(norm_key) = track_norm_key(artist, title) else {
            return;
        };
        if let Some(store) = self.store().await {
            let artist = artist.to_string();
            let title = title.to_string();
            let _ = store
                .write(move |tx| {
                    tx.execute(
                        "INSERT INTO track_plays (norm_key, artist, title, plays, video_id, source, fetched_ms)
                         VALUES (?1, ?2, ?3, ?4, 'v-test', 'ytm', ?5)
                         ON CONFLICT (norm_key) DO UPDATE SET plays = excluded.plays, fetched_ms = excluded.fetched_ms",
                        params![norm_key, artist, title, plays, fetched_ms],
                    )?;
                    Ok(())
                })
                .await;
            if plays.is_some_and(|p| p > 0) {
                self.has_any.store(true, Ordering::Relaxed);
            }
        }
    }
}

fn ytm_rows_to_upserts(rows: &[YtmRow], fallback_artist: Option<&str>) -> Vec<UpsertTrack> {
    let mut out = Vec::new();
    for row in rows {
        let Some(plays) = row.plays.filter(|&p| p > 0) else {
            continue;
        };
        let artist = row
            .artists
            .first()
            .map(String::as_str)
            .filter(|a| !a.trim().is_empty())
            .or(fallback_artist)
            .unwrap_or("");
        let Some(norm_key) = track_norm_key(artist, &row.title) else {
            continue;
        };
        out.push(UpsertTrack {
            norm_key,
            artist: artist.to_string(),
            title: row.title.clone(),
            plays: Some(plays),
            video_id: (!row.video_id.is_empty()).then(|| row.video_id.clone()),
        });
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;
    use octo_core::settings::AppSettings;
    use wiremock::matchers::{method, path};
    use wiremock::{Mock, MockServer, ResponseTemplate};

    fn settings_with(global_plays: bool, ttl_days: u32) -> Arc<SettingsStore> {
        let mut s = AppSettings::default();
        s.subsonic.global_plays = global_plays;
        s.subsonic.global_plays_ttl_days = ttl_days;
        Arc::new(SettingsStore::for_tests(s))
    }

    #[test]
    fn track_norm_key_matches_remasters_and_featured_artists() {
        let a = track_norm_key("Radiohead", "Creep").unwrap();
        let b = track_norm_key("radiohead", "Creep (Remastered)").unwrap();
        assert_eq!(a, b);
        let c = track_norm_key("Drake feat. Rihanna", "Too Good").unwrap();
        let d = track_norm_key("Drake", "Too Good (feat. Rihanna)").unwrap();
        assert_eq!(c, d);
        assert!(track_norm_key("", "Creep").is_none());
    }

    #[tokio::test]
    async fn offered_requires_shim_or_existing_cache() {
        let dir = tempfile::tempdir().unwrap();
        let svc = GlobalPlaysService::in_config(
            dir.path(),
            settings_with(true, 14),
            Arc::new(YouTubeMusicClient::with_shim_url(None)),
        );
        assert!(
            !svc.offered(),
            "unconfigured shim + empty cache must not advertise"
        );

        svc.seed_for_test(
            "Radiohead",
            "Creep",
            Some(2_400_000_000),
            Utc::now().timestamp_millis(),
        )
        .await;
        assert!(svc.offered(), "populated cache allows read-only serving");

        svc.clear().await.unwrap();
        assert!(!svc.offered(), "clearing cache drops offered when shim is absent");
    }

    #[tokio::test]
    async fn stale_while_revalidate_returns_old_value_and_flags_refresh() {
        let dir = tempfile::tempdir().unwrap();
        let svc = GlobalPlaysService::in_config(
            dir.path(),
            settings_with(true, 14),
            Arc::new(YouTubeMusicClient::with_shim_url(Some("http://shim"))),
        );
        let stale_ms = Utc::now().timestamp_millis() - 20 * 24 * 60 * 60 * 1000;
        let fresh_ms = Utc::now().timestamp_millis() - 2 * 24 * 60 * 60 * 1000;
        svc.seed_for_test("Radiohead", "Creep", Some(2_400_000_000), stale_ms)
            .await;
        svc.seed_for_test("Radiohead", "You", Some(6_800_000), fresh_ms)
            .await;
        // Negative cache entry within 24h must NOT be refreshed yet
        svc.seed_for_test(
            "Unknown Band",
            "Rare Demo",
            None,
            Utc::now().timestamp_millis() - 60_000,
        )
        .await;

        let batch = svc
            .lookup_batch(&[
                TrackQuery {
                    id: "1".into(),
                    artist: "Radiohead".into(),
                    title: "Creep".into(),
                    album: Some("Pablo Honey".into()),
                },
                TrackQuery {
                    id: "2".into(),
                    artist: "Radiohead".into(),
                    title: "You".into(),
                    album: Some("Pablo Honey".into()),
                },
                TrackQuery {
                    id: "3".into(),
                    artist: "Unknown Band".into(),
                    title: "Rare Demo".into(),
                    album: None,
                },
            ])
            .await;

        assert_eq!(
            batch.by_key.get(&track_norm_key("Radiohead", "Creep").unwrap()),
            Some(&2_400_000_000)
        );
        assert_eq!(
            batch.by_key.get(&track_norm_key("Radiohead", "You").unwrap()),
            Some(&6_800_000)
        );
        let refresh_ids: Vec<&str> = batch.need_refresh.iter().map(|t| t.id.as_str()).collect();
        assert_eq!(refresh_ids, vec!["1"]);
    }

    #[tokio::test]
    async fn artist_refresh_fetches_batch_from_shim_and_populates_sqlite() {
        let server = MockServer::start().await;
        Mock::given(method("GET"))
            .and(path("/ytm/artist-plays"))
            .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
                "artist": "Кино",
                "tracks": [
                    {"videoId": "v1", "title": "Спокойная ночь", "artists": ["Кино"], "album": "Последний герой", "plays": 151000000},
                    {"videoId": "v2", "title": "Группа крови", "artists": ["Кино"], "album": "Группа крови", "plays": 124000000}
                ]
            })))
            .expect(1)
            .mount(&server)
            .await;

        let dir = tempfile::tempdir().unwrap();
        let svc = Arc::new(GlobalPlaysService::in_config(
            dir.path(),
            settings_with(true, 14),
            Arc::new(YouTubeMusicClient::with_shim_url(Some(&server.uri()))),
        ));

        let pending = svc
            .schedule_refresh(
                RefreshScope::Artist("Кино".into()),
                vec![TrackQuery {
                    id: "s1".into(),
                    artist: "Кино".into(),
                    title: "Спокойная ночь".into(),
                    album: None,
                }],
            )
            .await;
        assert!(pending);

        // Wait briefly for the spawned background task to complete
        for _ in 0..40 {
            let batch = svc
                .lookup_batch(&[TrackQuery {
                    id: "s1".into(),
                    artist: "Кино".into(),
                    title: "Спокойная ночь".into(),
                    album: None,
                }])
                .await;
            if batch
                .by_key
                .contains_key(&track_norm_key("Кино", "Спокойная ночь").unwrap())
            {
                assert_eq!(
                    batch.by_key[&track_norm_key("Кино", "Спокойная ночь").unwrap()],
                    151_000_000
                );
                assert_eq!(svc.stats().await.cached_tracks, 2);
                return;
            }
            tokio::time::sleep(std::time::Duration::from_millis(25)).await;
        }
        panic!("background artist refresh did not populate global-plays.db in time");
    }
}
