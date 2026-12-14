//! An outside song someone hearted reads as their favorite in every answer that lists it: one
//! waiting for its download that becomes a favorite when it lands, and one whose library copy a
//! heart made the favorite. Apps that draw the heart from a song's own `starred` field (an album
//! page, the song's page, a search) keep it through a refresh. Only the caller's own hearts are
//! marked, only for a sign-in Navidrome accepts, and a song that already says when it was
//! starred keeps that.

use axum::body::Body;
use axum::extract::{Request, State};
use axum::http::header::{CONTENT_LENGTH, ETAG};
use axum::http::{HeaderValue, Method};
use axum::middleware::Next;
use axum::response::Response;
use chrono::{DateTime, SecondsFormat, Utc};
use octo_subsonic::SubsonicCredential;
use octo_subsonic::xml::XElement;
use serde_json::{Map, Value};

use super::family_gate::{body_limit, gate_path};
use super::size_flag::{MAX_BODY, Read, answer_format, read_whole};
use crate::app::AppState;
use crate::controllers::subsonic::caller_checks::{SubsonicCall, signed_in_user};
use crate::services::common::StarOnArrival;
use crate::services::family::list_rules::{Edit, edit};
use crate::services::subsonic::CredentialVerdict;

/// Endpoints whose answers are never song lists, the hearts' own, which say it themselves, the
/// imports, whose bodies are a whole file or list, and the picture routes, whose uploads are read
/// only after their sign-in.
const UNMARKED: &[&str] = &[
    "stream",
    "download",
    "getcoverart",
    "getavatar",
    "hls",
    "star",
    "unstar",
    "getstarred",
    "getstarred2",
    "importfile",
    "importtext",
    "setcover",
    "setartistimage",
    "getartistimage",
    "getcovercandidate",
];

pub async fn heart_marks(State(state): State<AppState>, request: Request, next: Next) -> Response {
    if request.method() == Method::HEAD
        || !marked_endpoint(&request)
        || (!state.star_on_arrival.marks_anyone() && !state.held_stars.has_any())
    {
        return next.run(request).await;
    }
    let limit = body_limit(&gate_path(request.uri().path()));
    let (parts, body) = request.into_parts();
    let body = match crate::http::rest_body::read_rest_body(&state, &parts, body, limit).await {
        Ok(body) => body,
        Err(refused) => return refused,
    };
    let call = SubsonicCall::from_parts(&state, &parts, body.clone());
    let response = next.run(Request::from_parts(parts, Body::from(body))).await;
    if answer_format(response.status(), response.headers()).is_none() {
        return response;
    }
    let Some(credential) = SubsonicCredential::from(&call.parameters) else {
        return response;
    };
    let Ok(who) = signed_in_user(&state, &call).await else {
        return response;
    };
    let holder = StarOnArrival::holder_name(&credential, Some(&who));
    let mut marks = state.star_on_arrival.marks(&holder);
    let held_user = state.held_stars.for_user(&holder);
    let overrides = held_user.library_timestamps;
    for (id, at) in held_user.outside_timestamps {
        if let Some(existing) = marks.iter_mut().find(|(existing_id, _)| *existing_id == id) {
            existing.1 = at;
        } else {
            marks.push((id, at));
        }
    }
    for (id, at) in &overrides {
        if let Some(existing) = marks.iter_mut().find(|(existing_id, _)| existing_id == id) {
            existing.1 = *at;
        } else {
            marks.push((id.clone(), *at));
        }
    }
    if marks.is_empty() && overrides.is_empty() {
        return response;
    }
    let accepted = state
        .credential_check
        .check(Some(&credential), &call.proxy)
        .await
        .is_ok_and(|verdict| verdict == CredentialVerdict::Accepted);
    if !accepted {
        return response;
    }
    let (mut parts, body) = response.into_parts();
    let bytes = match read_whole(body, MAX_BODY).await {
        Read::Whole(bytes) => bytes,
        Read::Unread(body) => return Response::from_parts(parts, body),
    };
    let Some(marked) = mark_with_overrides(&bytes, &marks, &overrides) else {
        return Response::from_parts(parts, Body::from(bytes));
    };
    parts
        .headers
        .insert(CONTENT_LENGTH, HeaderValue::from(marked.len()));
    parts.headers.remove(ETAG);
    Response::from_parts(parts, Body::from(marked))
}

/// A Subsonic call (under `/rest/`) whose answer can list songs.
fn marked_endpoint(request: &Request) -> bool {
    let path = request.uri().path().to_ascii_lowercase();
    let Some((_, endpoint)) = path.split_once("/rest/") else {
        return false;
    };
    let endpoint = endpoint.trim_end_matches('/');
    let endpoint = endpoint.strip_suffix(".view").unwrap_or(endpoint);
    !UNMARKED.contains(&endpoint)
}

/// The answer with each listed song in `marks` given its `starred` time, or `None` when nothing
/// changed or the answer is not a Subsonic answer.
pub fn mark(body: &[u8], marks: &[(String, DateTime<Utc>)]) -> Option<Vec<u8>> {
    mark_with_overrides(body, marks, &std::collections::HashMap::new())
}

/// Like [`mark`], and also overwrites an existing `starred` timestamp when a song's `id` is in
/// `overrides` (used for strict click-time ordering of landed instant hearts).
pub fn mark_with_overrides(
    body: &[u8],
    marks: &[(String, DateTime<Utc>)],
    overrides: &std::collections::HashMap<String, DateTime<Utc>>,
) -> Option<Vec<u8>> {
    let starred_of = |id: &str| {
        marks
            .iter()
            .find(|(marked, _)| marked == id)
            .map(|(_, at)| at.to_rfc3339_opts(SecondsFormat::Millis, true))
    };
    let override_of = |id: &str| {
        overrides
            .get(id)
            .map(|at| at.to_rfc3339_opts(SecondsFormat::Millis, true))
    };
    let edited = edit(
        body,
        |response| {
            if response.get("status").and_then(Value::as_str) != Some("ok") {
                return false;
            }
            let mut changed = false;
            for value in response.values_mut() {
                changed |= mark_json(value, &starred_of, &override_of);
            }
            changed
        },
        |root| root.attribute("status") == Some("ok") && mark_xml(root, &starred_of, &override_of),
    );
    match edited {
        Edit::Changed(bytes) => Some(bytes),
        Edit::Unchanged | Edit::Unreadable => None,
    }
}

fn mark_json(
    value: &mut Value,
    starred_of: &impl Fn(&str) -> Option<String>,
    override_of: &impl Fn(&str) -> Option<String>,
) -> bool {
    match value {
        Value::Array(items) => items.iter_mut().fold(false, |changed, item| {
            mark_json(item, starred_of, override_of) | changed
        }),
        Value::Object(fields) => {
            let mut changed = mark_fields(fields, starred_of, override_of);
            for child in fields.values_mut() {
                changed |= mark_json(child, starred_of, override_of);
            }
            changed
        }
        _ => false,
    }
}

fn mark_fields(
    fields: &mut Map<String, Value>,
    starred_of: &impl Fn(&str) -> Option<String>,
    override_of: &impl Fn(&str) -> Option<String>,
) -> bool {
    if fields.get("isDir").and_then(Value::as_bool) == Some(true) {
        return false;
    }
    let Some(id) = fields.get("id").and_then(Value::as_str) else {
        return false;
    };
    if fields.contains_key("starred") {
        let Some(over) = override_of(id) else {
            return false;
        };
        if fields.get("starred").and_then(Value::as_str) == Some(over.as_str()) {
            return false;
        }
        fields.insert("starred".into(), Value::String(over));
        return true;
    }
    let Some(starred) = starred_of(id) else {
        return false;
    };
    fields.insert("starred".into(), Value::String(starred));
    true
}

fn mark_xml(
    element: &mut XElement,
    starred_of: &impl Fn(&str) -> Option<String>,
    override_of: &impl Fn(&str) -> Option<String>,
) -> bool {
    let mut changed = false;
    if element.attribute("isDir") != Some("true")
        && let Some(id) = element.attribute("id")
    {
        if let Some(existing) = element.attribute("starred") {
            if let Some(over) = override_of(id)
                && existing != over
            {
                element.set_attr("starred", over);
                changed = true;
            }
        } else if let Some(starred) = starred_of(id) {
            element.set_attr("starred", starred);
            changed = true;
        }
    }
    for child in element.elements_mut() {
        changed |= mark_xml(child, starred_of, override_of);
    }
    changed
}

#[cfg(test)]
#[path = "heart_marks_tests.rs"]
mod tests;
