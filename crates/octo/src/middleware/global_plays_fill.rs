//! Attaches cached global YouTube Music play counts (`globalPlayCount`) to every song row
//! returned by Subsonic or native library endpoints, and triggers deduplicated background
//! refreshes when entries are missing or stale (except on empty `search3`/`search2` sync walks).

use std::collections::HashMap;

use axum::body::Body;
use axum::extract::{Request, State};
use axum::http::header::{
    CONTENT_ENCODING, CONTENT_LENGTH, CONTENT_TYPE, ETAG, IF_MODIFIED_SINCE, IF_NONE_MATCH, LAST_MODIFIED,
};
use axum::http::{HeaderMap, HeaderValue, Method, StatusCode};
use axum::middleware::Next;
use axum::response::Response;
use indexmap::IndexMap;
use octo_core::json::dom::Node;
use octo_subsonic::xml::XElement;
use serde_json::{Map, Value};

use super::family_gate::gate_path;
use super::serve_context;
use super::size_flag::{MAX_BODY, Read, read_whole};
use crate::app::AppState;
use crate::services::family::list_rules::{Edit, edit};
use crate::services::global_plays::{RefreshScope, TrackQuery, track_norm_key};
use octo_core::family::endpoints::rest_endpoint_name;

const SONG_ROWS: &[&str] = &["song", "entry", "child"];

pub async fn global_plays_fill(State(state): State<AppState>, mut request: Request, next: Next) -> Response {
    let service = &state.global_plays;
    let path = request.uri().path().to_string();
    let query_str = request.uri().query().unwrap_or("").to_string();
    if request.method() == Method::HEAD
        || !service.offered()
        || !serve_context::covered(&path)
        || !full_shape()
    {
        return next.run(request).await;
    }

    let endpoint = rest_endpoint_name(&gate_path(&path)).map(str::to_ascii_lowercase);
    // Do not intercept getGlobalPlayCounts itself or endpoints that never return song lists.
    if matches!(
        endpoint.as_deref(),
        Some("getglobalplaycounts" | "getopensubsonicextensions" | "ping" | "getlicense" | "scrobble")
    ) {
        return next.run(request).await;
    }

    request.headers_mut().remove(IF_NONE_MATCH);
    request.headers_mut().remove(IF_MODIFIED_SINCE);
    let (mut parts, body) = next.run(request).await.into_parts();
    parts.headers.remove(ETAG);
    parts.headers.remove(LAST_MODIFIED);
    if !readable(parts.status, &parts.headers) {
        return Response::from_parts(parts, body);
    }
    let bytes = match read_whole(body, MAX_BODY).await {
        Read::Whole(bytes) => bytes,
        Read::Unread(body) => return Response::from_parts(parts, body),
    };

    let native = is_native(&path);
    let (tracks, scope_hint) = extract_tracks(&bytes, native, endpoint.as_deref());
    if tracks.is_empty() {
        return Response::from_parts(parts, Body::from(bytes));
    }

    let lookup = service.lookup_batch(&tracks).await;
    let sync_walk = is_sync_walk(endpoint.as_deref(), &query_str);
    if !sync_walk && (!lookup.need_refresh.is_empty() || matches!(scope_hint, RefreshScope::Artist(_))) {
        let _ = service.schedule_refresh(scope_hint, lookup.need_refresh).await;
    }

    if lookup.by_key.is_empty() {
        return Response::from_parts(parts, Body::from(bytes));
    }

    let Some(filled) = apply_counts(&bytes, native, &lookup.by_key) else {
        return Response::from_parts(parts, Body::from(bytes));
    };
    parts
        .headers
        .insert(CONTENT_LENGTH, HeaderValue::from(filled.len()));
    Response::from_parts(parts, Body::from(filled))
}

fn full_shape() -> bool {
    serve_context::current().is_none_or(|context| context.song_shape().is_full())
}

fn is_native(path: &str) -> bool {
    gate_path(path)
        .get(..5)
        .is_some_and(|head| head.eq_ignore_ascii_case("/api/"))
}

fn is_sync_walk(endpoint: Option<&str>, query_str: &str) -> bool {
    if !matches!(endpoint, Some("search3" | "search2")) {
        return false;
    }
    let mut query_val: Option<String> = None;
    for pair in query_str.split('&') {
        if let Some((k, v)) = pair.split_once('=')
            && k.eq_ignore_ascii_case("query")
        {
            query_val = Some(percent_decode(v));
        }
    }
    match query_val {
        None => true,
        Some(q) => {
            let trimmed = q.trim().trim_matches('"').trim_matches('\'').trim();
            trimmed.is_empty()
        }
    }
}

fn percent_decode(s: &str) -> String {
    url::form_urlencoded::parse(format!("q={s}").as_bytes())
        .next()
        .map(|(_, v)| v.into_owned())
        .unwrap_or_else(|| s.to_string())
}

fn readable(status: StatusCode, headers: &HeaderMap) -> bool {
    if status != StatusCode::OK || headers.contains_key(CONTENT_ENCODING) {
        return false;
    }
    let too_large = headers
        .get(CONTENT_LENGTH)
        .and_then(|value| value.to_str().ok())
        .and_then(|value| value.trim().parse::<usize>().ok())
        .is_some_and(|length| length > MAX_BODY);
    if too_large {
        return false;
    }
    let Some(kind) = headers.get(CONTENT_TYPE).and_then(|value| value.to_str().ok()) else {
        return false;
    };
    let essence = kind
        .split(';')
        .next()
        .unwrap_or_default()
        .trim()
        .to_ascii_lowercase();
    essence.ends_with("/xml") || essence.ends_with("/json") || essence.ends_with("/javascript")
}

fn is_song_row(key: &str) -> bool {
    SONG_ROWS.contains(&key)
}

fn extract_tracks(body: &[u8], native: bool, endpoint: Option<&str>) -> (Vec<TrackQuery>, RefreshScope) {
    let mut tracks = Vec::new();
    let scope = RefreshScope::List;
    if native {
        let Ok(text) = std::str::from_utf8(body) else {
            return (tracks, scope);
        };
        let Ok(root) = Node::parse(text.trim_start_matches('\u{feff}')) else {
            return (tracks, scope);
        };
        collect_native_tracks(&root, &mut tracks);
        return (tracks, scope);
    }

    let state = std::cell::RefCell::new((tracks, scope));
    let _ = edit(
        body,
        |response| {
            if response.get("status").and_then(Value::as_str) != Some("ok") {
                return false;
            }
            let mut guard = state.borrow_mut();
            let (ref mut tracks, ref mut scope) = *guard;
            if endpoint == Some("getalbum")
                && let Some(album) = response.get("album").and_then(Value::as_object)
                && let (Some(artist), Some(name)) = (
                    album.get("artist").and_then(Value::as_str),
                    album.get("name").and_then(Value::as_str),
                )
            {
                *scope = RefreshScope::Album {
                    artist: artist.to_string(),
                    album: name.to_string(),
                };
            } else if matches!(endpoint, Some("getartist" | "getartisttopsongs" | "gettopsongs")) {
                if let Some(artist) = response
                    .get("artist")
                    .and_then(Value::as_object)
                    .and_then(|a| a.get("name"))
                    .and_then(Value::as_str)
                {
                    *scope = RefreshScope::Artist(artist.to_string());
                } else if let Some(artist) = response
                    .get("topSongs")
                    .and_then(Value::as_object)
                    .and_then(|t| t.get("artist"))
                    .and_then(Value::as_str)
                {
                    *scope = RefreshScope::Artist(artist.to_string());
                }
            }
            for (key, value) in response.iter() {
                collect_json_tracks(value, is_song_row(key), tracks);
            }
            false
        },
        |root| {
            if root.attribute("status") == Some("ok") {
                let mut guard = state.borrow_mut();
                let (ref mut tracks, ref mut scope) = *guard;
                if endpoint == Some("getalbum")
                    && let Some(album) = root.elements().find(|e| e.name == "album")
                    && let (Some(artist), Some(name)) = (album.attribute("artist"), album.attribute("name"))
                {
                    *scope = RefreshScope::Album {
                        artist: artist.to_string(),
                        album: name.to_string(),
                    };
                } else if endpoint == Some("getartist")
                    && let Some(artist) = root
                        .elements()
                        .find(|e| e.name == "artist")
                        .and_then(|e| e.attribute("name"))
                {
                    *scope = RefreshScope::Artist(artist.to_string());
                }
                collect_xml_tracks(root, tracks);
            }
            false
        },
    );

    let (tracks, mut scope) = state.into_inner();

    if matches!(scope, RefreshScope::List)
        && matches!(endpoint, Some("getartisttopsongs" | "gettopsongs"))
        && let Some(first) = tracks.first()
    {
        scope = RefreshScope::Artist(first.artist.clone());
    }

    (tracks, scope)
}

fn collect_json_tracks(value: &Value, song_rows: bool, out: &mut Vec<TrackQuery>) {
    match value {
        Value::Array(items) => {
            for item in items {
                collect_json_tracks(item, song_rows, out);
            }
        }
        Value::Object(fields) => {
            if song_rows
                && fields.get("isDir").and_then(Value::as_bool) != Some(true)
                && let (Some(title), Some(artist)) = (
                    fields.get("title").and_then(Value::as_str),
                    fields
                        .get("artist")
                        .and_then(Value::as_str)
                        .or_else(|| fields.get("displayArtist").and_then(Value::as_str)),
                )
            {
                let id = fields.get("id").and_then(Value::as_str).unwrap_or("").to_string();
                let album = fields.get("album").and_then(Value::as_str).map(str::to_string);
                out.push(TrackQuery {
                    id,
                    artist: artist.to_string(),
                    title: title.to_string(),
                    album,
                });
            }
            for (key, child) in fields {
                collect_json_tracks(child, is_song_row(key), out);
            }
        }
        _ => {}
    }
}

fn collect_xml_tracks(element: &XElement, out: &mut Vec<TrackQuery>) {
    if is_song_row(&element.name)
        && element.attribute("isDir") != Some("true")
        && let (Some(title), Some(artist)) = (element.attribute("title"), element.attribute("artist"))
    {
        out.push(TrackQuery {
            id: element.attribute("id").unwrap_or("").to_string(),
            artist: artist.to_string(),
            title: title.to_string(),
            album: element.attribute("album").map(str::to_string),
        });
    }
    for child in element.elements() {
        collect_xml_tracks(child, out);
    }
}

fn collect_native_tracks(node: &Node, out: &mut Vec<TrackQuery>) {
    match node {
        Node::Array(items) => {
            for item in items {
                collect_native_tracks(item, out);
            }
        }
        Node::Object(fields) => {
            if !matches!(fields.get("isDir"), Some(Node::Bool(true)))
                && let (Some(title), Some(artist)) = (
                    fields.get("title").and_then(Node::as_str),
                    fields.get("artist").and_then(Node::as_str),
                )
            {
                let id = fields
                    .get("mediaFileId")
                    .or_else(|| fields.get("id"))
                    .and_then(Node::as_str)
                    .unwrap_or("")
                    .to_string();
                let album = fields.get("album").and_then(Node::as_str).map(str::to_string);
                out.push(TrackQuery {
                    id,
                    artist: artist.to_string(),
                    title: title.to_string(),
                    album,
                });
            }
            for child in fields.values() {
                collect_native_tracks(child, out);
            }
        }
        _ => {}
    }
}

pub(crate) fn apply_counts(body: &[u8], native: bool, counts: &HashMap<String, i64>) -> Option<Vec<u8>> {
    if native {
        let text = std::str::from_utf8(body).ok()?;
        let mut root = Node::parse(text.trim_start_matches('\u{feff}')).ok()?;
        if !fill_native_node(&mut root, counts) {
            return None;
        }
        return Some(root.to_json_string(false).into_bytes());
    }

    let edited = edit(
        body,
        |response| {
            if response.get("status").and_then(Value::as_str) != Some("ok") {
                return false;
            }
            let mut changed = false;
            for (key, value) in response.iter_mut() {
                changed |= fill_json(value, counts, is_song_row(key));
            }
            changed
        },
        |root| root.attribute("status") == Some("ok") && fill_xml(root, counts),
    );
    match edited {
        Edit::Changed(bytes) => Some(bytes),
        Edit::Unchanged | Edit::Unreadable => None,
    }
}

fn fill_json(value: &mut Value, counts: &HashMap<String, i64>, song_rows: bool) -> bool {
    match value {
        Value::Array(items) => items.iter_mut().fold(false, |changed, item| {
            fill_json(item, counts, song_rows) | changed
        }),
        Value::Object(fields) => {
            let mut changed = song_rows && fill_json_row(fields, counts);
            for (key, child) in fields.iter_mut() {
                changed |= fill_json(child, counts, is_song_row(key));
            }
            changed
        }
        _ => false,
    }
}

fn fill_json_row(fields: &mut Map<String, Value>, counts: &HashMap<String, i64>) -> bool {
    if fields.get("isDir").and_then(Value::as_bool) == Some(true) {
        return false;
    }
    if fields
        .get("globalPlayCount")
        .and_then(Value::as_i64)
        .is_some_and(|v| v > 0)
    {
        return false;
    }
    let Some(title) = fields.get("title").and_then(Value::as_str) else {
        return false;
    };
    let Some(artist) = fields
        .get("artist")
        .and_then(Value::as_str)
        .or_else(|| fields.get("displayArtist").and_then(Value::as_str))
    else {
        return false;
    };
    let Some(key) = track_norm_key(artist, title) else {
        return false;
    };
    let Some(&plays) = counts.get(&key) else {
        return false;
    };
    fields.insert("globalPlayCount".to_string(), Value::from(plays));
    true
}

fn fill_xml(element: &mut XElement, counts: &HashMap<String, i64>) -> bool {
    let mut changed = false;
    if is_song_row(&element.name)
        && element.attribute("isDir") != Some("true")
        && element.attribute("globalPlayCount").is_none()
        && let (Some(artist), Some(title)) = (element.attribute("artist"), element.attribute("title"))
        && let Some(key) = track_norm_key(artist, title)
        && let Some(&plays) = counts.get(&key)
    {
        element.set_attr("globalPlayCount", plays);
        changed = true;
    }
    for child in element.elements_mut() {
        changed |= fill_xml(child, counts);
    }
    changed
}

fn fill_native_node(node: &mut Node, counts: &HashMap<String, i64>) -> bool {
    match node {
        Node::Array(items) => items
            .iter_mut()
            .fold(false, |changed, item| fill_native_node(item, counts) | changed),
        Node::Object(fields) => {
            let mut changed = fill_native_row(fields, counts);
            for child in fields.values_mut() {
                changed |= fill_native_node(child, counts);
            }
            changed
        }
        _ => false,
    }
}

fn fill_native_row(fields: &mut IndexMap<String, Node>, counts: &HashMap<String, i64>) -> bool {
    if matches!(fields.get("isDir"), Some(Node::Bool(true))) {
        return false;
    }
    if fields.contains_key("globalPlayCount") {
        return false;
    }
    let Some(title) = fields.get("title").and_then(Node::as_str) else {
        return false;
    };
    let Some(artist) = fields.get("artist").and_then(Node::as_str) else {
        return false;
    };
    let Some(key) = track_norm_key(artist, title) else {
        return false;
    };
    let Some(&plays) = counts.get(&key) else {
        return false;
    };
    fields.insert("globalPlayCount".to_string(), Node::Number(plays.to_string()));
    true
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn fills_both_library_and_external_song_rows_in_json() {
        let body = serde_json::json!({
            "subsonic-response": {
                "status": "ok",
                "version": "1.16.1",
                "album": {
                    "id": "al1",
                    "name": "Pablo Honey",
                    "artist": "Radiohead",
                    "song": [
                        {"id": "s1", "title": "Creep", "artist": "Radiohead", "playCount": 3},
                        {"id": "ext-deezer-1", "title": "You", "artist": "Radiohead", "isExternal": true}
                    ]
                }
            }
        })
        .to_string();
        let mut counts = HashMap::new();
        counts.insert(track_norm_key("Radiohead", "Creep").unwrap(), 2_400_000_000);
        counts.insert(track_norm_key("Radiohead", "You").unwrap(), 6_800_000);

        let filled = apply_counts(body.as_bytes(), false, &counts).expect("changed");
        let parsed: Value = serde_json::from_slice(&filled).unwrap();
        let songs = parsed["subsonic-response"]["album"]["song"].as_array().unwrap();
        assert_eq!(songs[0]["globalPlayCount"], 2_400_000_000i64);
        assert_eq!(songs[0]["playCount"], 3);
        assert_eq!(songs[1]["globalPlayCount"], 6_800_000i64);
    }

    #[test]
    fn sync_walk_detects_empty_search3_queries() {
        assert!(is_sync_walk(Some("search3"), "query=&songCount=500&f=json"));
        assert!(is_sync_walk(Some("search3"), "query=%22%22&songCount=500"));
        assert!(is_sync_walk(Some("search2"), "songCount=500"));
        assert!(!is_sync_walk(Some("search3"), "query=Radiohead&songCount=20"));
        assert!(!is_sync_walk(Some("getalbum"), "id=al1"));
    }
}
