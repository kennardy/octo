"""YouTube Music search, radio, and global play counts through ytmusicapi (no sign-in)."""
import re
import threading

from ytmusicapi import YTMusic

# One client per thread: ytmusicapi promises no thread safety, and gunicorn serves the shim
# from 32 threads.
_local = threading.local()

_PLAYS_RE = re.compile(
    r"^\s*([0-9]+(?:[.,][0-9]+)?)\s*([KMB])?(?:\s+(?:plays?|views?))?\s*$",
    re.IGNORECASE,
)
_PLAYS_MULT = {"K": 1_000, "M": 1_000_000, "B": 1_000_000_000}


def client():
    ytm = getattr(_local, "ytm", None)
    if ytm is None:
        ytm = _local.ytm = YTMusic()
    return ytm


def parse_plays(value):
    """Parse a YouTube Music plays/views string ('2.4B plays', '151M plays', '363K', '1,234 plays')
    or positive integer into a positive int; None when missing or unparseable."""
    if value is None or isinstance(value, bool):
        return None
    if isinstance(value, int):
        return value if value > 0 else None
    if isinstance(value, float):
        n = int(round(value))
        return n if n > 0 else None
    if not isinstance(value, str):
        return None
    text = value.strip()
    if not text:
        return None
    # Strip thousands separators like "1,234 plays" or "1 234 plays" (without a K/M/B suffix)
    plain = re.sub(r"(?<=\d)[,\u00a0 ](?=\d{3}(?:\D|$))", "", text)
    m = _PLAYS_RE.match(plain)
    if not m:
        return None
    num_str, suffix = m.group(1), m.group(2)
    try:
        num = float(num_str.replace(",", "."))
    except ValueError:
        return None
    mult = _PLAYS_MULT[suffix.upper()] if suffix else 1
    out = int(round(num * mult))
    return out if out > 0 else None


def seconds(length):
    """'2:26' or '1:02:03' as seconds; None when it is not a length."""
    if not length or not isinstance(length, str):
        return None
    total = 0
    for part in length.split(":"):
        if not part.isdigit():
            return None
        total = total * 60 + int(part)
    return total


def _row(item):
    video_id = item.get("videoId")
    title = item.get("title")
    if not video_id or not title:
        return None
    album = item.get("album")
    row = {
        "videoId": video_id,
        "title": title,
        "artists": [a.get("name") for a in (item.get("artists") or []) if a and a.get("name")],
        "album": album.get("name") if isinstance(album, dict) else None,
        "durationSeconds": item.get("duration_seconds") or seconds(item.get("length") or item.get("duration")),
        "videoType": item.get("videoType") or ("MUSIC_VIDEO_TYPE_ATV" if item.get("resultType") == "song" else None),
    }
    if isinstance(item.get("isExplicit"), bool):
        row["isExplicit"] = item["isExplicit"]
    plays = parse_plays(item.get("views") or item.get("plays"))
    if plays is not None:
        row["plays"] = plays
    return row


def _walk_renderers(node, out):
    if isinstance(node, dict):
        r = node.get("musicResponsiveListItemRenderer")
        if isinstance(r, dict):
            out.append(r)
        for v in node.values():
            _walk_renderers(v, out)
    elif isinstance(node, list):
        for v in node:
            _walk_renderers(v, out)


def _find_browse_ids(node, prefix, out):
    if isinstance(node, dict):
        bid = node.get("browseId")
        if isinstance(bid, str) and bid.startswith(prefix) and bid not in out:
            out.append(bid)
        for v in node.values():
            _find_browse_ids(v, prefix, out)
    elif isinstance(node, list):
        for v in node:
            _find_browse_ids(v, prefix, out)


def _extract_plays_rows(browse_doc, default_artist=None, default_album=None):
    """Extract track rows with plays from a raw YouTube Music Innertube browse document."""
    renderers = []
    _walk_renderers(browse_doc, renderers)
    rows = []
    seen = set()
    for r in renderers:
        vid = (r.get("playlistItemData") or {}).get("videoId")
        if not vid:
            nav = r.get("navigationEndpoint") or {}
            vid = (nav.get("watchEndpoint") or {}).get("videoId")
        cols = []
        for c in r.get("flexColumns") or []:
            runs = (c.get("musicResponsiveListItemFlexColumnRenderer") or {}).get("text", {}).get("runs") or []
            text = "".join(x.get("text", "") for x in runs if isinstance(x, dict)).strip()
            cols.append((text, runs))
        if not cols:
            continue
        title = cols[0][0]
        if not title:
            continue
        plays = None
        artists = []
        album = None
        for idx, (text, runs) in enumerate(cols[1:], start=1):
            if not text:
                continue
            parsed = parse_plays(text)
            if parsed is not None:
                plays = parsed
                continue
            # Also check individual runs separated by " • " (e.g. "Artist • 151M plays")
            found_in_run = False
            for run in runs:
                if not isinstance(run, dict):
                    continue
                rt = (run.get("text") or "").strip()
                rp = parse_plays(rt)
                if rp is not None:
                    plays = rp
                    found_in_run = True
                    continue
                ep = (run.get("navigationEndpoint") or {}).get("browseEndpoint") or {}
                bid = ep.get("browseId") or ""
                if bid.startswith("UC") and rt and rt not in artists:
                    artists.append(rt)
                elif bid.startswith("MPREb") and rt and not album:
                    album = rt
            if not found_in_run and idx == 1 and not artists:
                # Split "Artist A & Artist B" only by separator runs, or keep plain artist name
                for run in runs:
                    rt = (run.get("text") or "").strip()
                    if rt and rt not in ("•", ",", "&", "and", "feat."):
                        if parse_plays(rt) is None and rt not in artists:
                            artists.append(rt)
        if not artists and default_artist:
            artists = [default_artist]
        if not album and default_album:
            album = default_album
        if plays is None:
            continue
        dedup_key = vid or (title.lower(), tuple(a.lower() for a in artists))
        if dedup_key in seen:
            continue
        seen.add(dedup_key)
        rows.append({
            "videoId": vid or "",
            "title": title,
            "artists": artists,
            "album": album,
            "plays": plays,
        })
    return rows


def _norm_match(text):
    return re.sub(r"[^a-z0-9\u0400-\u04ff]+", " ", (text or "").lower()).strip()


def _browse(ytm_client, browse_id):
    return ytm_client._send_request("browse", {"browseId": browse_id})


def search(query, filter_name="songs", limit=10):
    rows = client().search(query, filter=filter_name, limit=limit)
    return [r for r in (_row(item) for item in rows) if r]


def radio(video_id, limit=50):
    playlist = client().get_watch_playlist(videoId=video_id, radio=True, limit=limit)
    return [r for r in (_row(item) for item in playlist.get("tracks") or []) if r]


def artist_radio(name, limit=50):
    """The artist's radio, found through search: its rows carry the radio's playlist id
    (get_artist's radioId can be None on 1.12.3, ytmusicapi #1019). Returns (artist, rows)."""
    for hit in client().search(name, filter="artists", limit=5):
        radio_id = hit.get("radioId")
        if radio_id:
            playlist = client().get_watch_playlist(playlistId=radio_id, limit=limit)
            return hit.get("artist"), [r for r in (_row(item) for item in playlist.get("tracks") or []) if r]
    return None, []


def artist_plays(name):
    """Fetch global play counts for an artist's top songs (up to 100 tracks) in 1-2 Innertube calls.
    Returns (matched_artist_name, rows)."""
    ytm_client = client()
    target = _norm_match(name)
    hits = ytm_client.search(name, filter="artists", limit=5) or []
    chosen = None
    for hit in hits:
        if hit.get("browseId") and _norm_match(hit.get("artist")) == target:
            chosen = hit
            break
    if chosen is None:
        chosen = next((h for h in hits if h.get("browseId")), None)
    if not chosen:
        return None, []
    artist_name = chosen.get("artist") or name
    browse_doc = _browse(ytm_client, chosen["browseId"])
    rows = _extract_plays_rows(browse_doc, default_artist=artist_name)
    # If the artist page links to the full top-songs playlist (VLOLAK5uy_...), fetch up to 100 tracks in 1 call
    vl_ids = []
    _find_browse_ids(browse_doc, "VLOLAK5uy_", vl_ids)
    if vl_ids:
        try:
            pl_doc = _browse(ytm_client, vl_ids[0])
            pl_rows = _extract_plays_rows(pl_doc, default_artist=artist_name)
            if len(pl_rows) >= len(rows):
                rows = pl_rows
        except Exception:
            pass
    return artist_name, rows


def album_plays(artist, album):
    """Fetch global play counts for every track on an album in 1-2 Innertube calls.
    Returns (matched_artist, matched_album, rows)."""
    ytm_client = client()
    query = f"{artist} {album}".strip() if artist else album.strip()
    hits = ytm_client.search(query, filter="albums", limit=5) or []
    target_album = _norm_match(album)
    target_artist = _norm_match(artist)

    def score(hit):
        if not hit.get("browseId"):
            return -1
        s = 0
        ht = _norm_match(hit.get("title"))
        if ht == target_album:
            s += 4
        elif target_album and (target_album in ht or ht in target_album):
            s += 2
        if target_artist:
            hit_artists = [_norm_match(a.get("name")) for a in (hit.get("artists") or []) if isinstance(a, dict)]
            if any(ha == target_artist for ha in hit_artists):
                s += 3
            elif any(target_artist in ha or ha in target_artist for ha in hit_artists if ha):
                s += 1
        return s

    ranked = sorted((h for h in hits if h.get("browseId")), key=score, reverse=True)
    if not ranked:
        return artist or None, album or None, []
    chosen = ranked[0]
    matched_album = chosen.get("title") or album
    chosen_artists = [a.get("name") for a in (chosen.get("artists") or []) if isinstance(a, dict) and a.get("name")]
    matched_artist = chosen_artists[0] if chosen_artists else (artist or None)
    browse_doc = _browse(ytm_client, chosen["browseId"])
    rows = _extract_plays_rows(browse_doc, default_artist=matched_artist, default_album=matched_album)
    return matched_artist, matched_album, rows
