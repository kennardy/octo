"""YouTube Music search and radio for Octo's radio: the row shape Octo reads, the endpoints, the
cache, and what a failure answers."""
import sys
import threading
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
app = pytest.importorskip("app")
ytm = pytest.importorskip("ytm")


@pytest.mark.parametrize("text,expected", [
    ("2:26", 146), ("1:02:03", 3723), ("0:45", 45), ("", None), (None, None), ("live", None), (180, None),
])
def test_seconds(text, expected):
    assert ytm.seconds(text) == expected


def test_a_watch_track_becomes_a_row():
    row = ytm._row({
        "videoId": "v1", "title": "Murder In My Mind", "length": "2:26",
        "artists": [{"name": "Kordhell", "id": "UC1"}, {"name": None}], "album": {"name": "A Million Ways", "id": "MP"},
        "videoType": "MUSIC_VIDEO_TYPE_ATV",
    })
    assert row == {"videoId": "v1", "title": "Murder In My Mind", "artists": ["Kordhell"],
                   "album": "A Million Ways", "durationSeconds": 146, "videoType": "MUSIC_VIDEO_TYPE_ATV"}


def test_a_song_search_row_is_a_release_and_keeps_its_seconds():
    row = ytm._row({"videoId": "v2", "title": "Roads", "resultType": "song", "duration": "5:05",
                    "duration_seconds": 305, "artists": [{"name": "Portishead"}], "album": None})
    assert row["durationSeconds"] == 305
    assert row["videoType"] == "MUSIC_VIDEO_TYPE_ATV"
    assert row["album"] is None


def test_a_row_without_an_id_is_dropped():
    assert ytm._row({"title": "No id"}) is None


def test_explicit_flag_is_preserved_when_present():
    explicit = ytm._row({"videoId": "v3", "title": "Song", "isExplicit": True})
    clean = ytm._row({"videoId": "v4", "title": "Song", "isExplicit": False})
    unknown = ytm._row({"videoId": "v5", "title": "Song"})
    assert explicit["isExplicit"] is True
    assert clean["isExplicit"] is False
    assert "isExplicit" not in unknown


def test_each_thread_has_its_own_client(monkeypatch):
    made = []
    monkeypatch.setattr(ytm, "YTMusic", lambda: made.append(object()) or made[-1])
    monkeypatch.setattr(ytm, "_local", threading.local())
    first = ytm.client()
    assert ytm.client() is first
    other = []
    worker = threading.Thread(target=lambda: other.append(ytm.client()))
    worker.start()
    worker.join()
    assert other[0] is not first
    assert len(made) == 2


@pytest.fixture
def client(monkeypatch):
    with app._YTM_LOCK:
        for cache in app._YTM_CACHE.values():
            cache.clear()
    return app.app.test_client()


def test_a_burst_of_radios_never_pushes_the_searches_out(client, monkeypatch):
    monkeypatch.setattr(ytm, "search", lambda q, f, n: [{"videoId": "s", "title": q}])
    monkeypatch.setattr(ytm, "radio", lambda v, n: [])
    monkeypatch.setitem(app._YTM_LIMIT, "radio", 3)
    client.get("/ytm/search?q=kept")
    for i in range(10):
        client.get(f"/ytm/radio?videoId=v{i}")
    assert len(app._YTM_CACHE["radio"]) == 3
    assert len(app._YTM_CACHE["search"]) == 1


def test_a_full_gate_answers_busy_quickly(client, monkeypatch):
    monkeypatch.setattr(app, "_YTM_GATE_WAIT", 0.05)
    held = [app._YTM_GATE.acquire(timeout=1) for _ in range(3)]
    try:
        assert client.get("/ytm/radio?videoId=v").status_code == 503
    finally:
        for got in held:
            if got:
                app._YTM_GATE.release()


def test_search_needs_a_query_and_a_known_filter(client):
    assert client.get("/ytm/search").status_code == 400
    assert client.get("/ytm/search?q=x&filter=albums").status_code == 400


def test_search_answers_rows_and_is_cached(client, monkeypatch):
    calls = []
    monkeypatch.setattr(ytm, "search", lambda q, f, n: calls.append((q, f, n)) or [{"videoId": "v", "title": q}])
    first = client.get("/ytm/search?q=Roads&filter=songs&limit=5").get_json()
    second = client.get("/ytm/search?q=roads&filter=songs&limit=5").get_json()
    assert first == {"tracks": [{"videoId": "v", "title": "Roads"}]}
    assert second == first
    assert calls == [("Roads", "songs", 5)]


def test_a_junk_limit_falls_back_to_the_default(client, monkeypatch):
    seen = []
    monkeypatch.setattr(ytm, "radio", lambda v, n: seen.append(n) or [])
    assert client.get("/ytm/radio?videoId=v&limit=lots").status_code == 200
    assert seen == [50]


def test_radio_answers_rows(client, monkeypatch):
    monkeypatch.setattr(ytm, "radio", lambda v, n: [{"videoId": "next", "title": "Next"}])
    assert client.get("/ytm/radio?videoId=v").get_json() == {"tracks": [{"videoId": "next", "title": "Next"}]}
    assert client.get("/ytm/radio").status_code == 400


def test_a_youtube_music_failure_is_a_502_not_a_crash(client, monkeypatch):
    def broken(*_):
        raise KeyError("contents")
    monkeypatch.setattr(ytm, "radio", broken)
    response = client.get("/ytm/radio?videoId=v")
    assert response.status_code == 502
    assert response.get_json() == {"error": "ytm_failed"}


def test_artist_radio_says_which_artist_it_found(client, monkeypatch):
    monkeypatch.setattr(ytm, "artist_radio", lambda q, n: ("Massive Attack", [{"videoId": "a", "title": "Angel"}]))
    assert client.get("/ytm/artist-radio?q=massive attack").get_json() == {
        "artist": "Massive Attack", "tracks": [{"videoId": "a", "title": "Angel"}]}


def test_artist_radio_uses_the_search_rows_radio_id(monkeypatch):
    class Fake:
        def search(self, name, filter=None, limit=None):
            assert filter == "artists"
            return [{"artist": "Nobody", "radioId": None}, {"artist": "Massive Attack", "radioId": "RDEMx"}]

        def get_watch_playlist(self, playlistId=None, limit=None):
            assert playlistId == "RDEMx"
            return {"tracks": [{"videoId": "a", "title": "Angel", "length": "6:19", "artists": [{"name": "Massive Attack"}]}]}

    monkeypatch.setattr(ytm, "client", lambda: Fake())
    artist, rows = ytm.artist_radio("massive attack", 10)
    assert artist == "Massive Attack"
    assert rows[0]["durationSeconds"] == 379


@pytest.mark.parametrize("raw,expected", [
    ("2.4B plays", 2_400_000_000),
    ("151M plays", 151_000_000),
    ("8.1M views", 8_100_000),
    ("363K plays", 363_000),
    ("1,234 plays", 1_234),
    ("842 plays", 842),
    ("1.5M", 1_500_000),
    (42_000, 42_000),
    ("0 plays", None),
    ("", None),
    (None, None),
    (True, None),
    ("Unknown", None),
])
def test_parse_plays(raw, expected):
    assert ytm.parse_plays(raw) == expected


def test_row_keeps_plays_from_views_when_present():
    row = ytm._row({"videoId": "v6", "title": "Creep", "views": "2.4B plays"})
    assert row["plays"] == 2_400_000_000


def _flex_row(video_id, cols):
    return {
        "musicResponsiveListItemRenderer": {
            "playlistItemData": {"videoId": video_id},
            "flexColumns": [
                {"musicResponsiveListItemFlexColumnRenderer": {"text": {"runs": [{"text": c}]}}}
                for c in cols
            ],
        }
    }


def test_artist_plays_prefers_top_playlist_and_parses_flex_columns(monkeypatch):
    class Fake:
        def search(self, name, filter=None, limit=None):
            assert filter == "artists"
            return [{"artist": "Кино", "browseId": "UCkino"}]

        def _send_request(self, endpoint, body):
            assert endpoint == "browse"
            if body["browseId"] == "UCkino":
                return {
                    "contents": [
                        _flex_row("v1", ["Группа крови", "Кино", "124M plays"]),
                        {"navigationEndpoint": {"browseEndpoint": {"browseId": "VLOLAK5uy_top"}}},
                    ]
                }
            assert body["browseId"] == "VLOLAK5uy_top"
            return {
                "contents": [
                    _flex_row("v1", ["Группа крови", "Кино", "124M plays", "Группа крови"]),
                    _flex_row("v2", ["Спокойная ночь", "Кино", "151M plays", "Последний герой"]),
                ]
            }

    monkeypatch.setattr(ytm, "client", lambda: Fake())
    artist, rows = ytm.artist_plays("кино")
    assert artist == "Кино"
    assert [(r["videoId"], r["title"], r["plays"]) for r in rows] == [
        ("v1", "Группа крови", 124_000_000),
        ("v2", "Спокойная ночь", 151_000_000),
    ]


def test_album_plays_extracts_all_tracks_with_default_artist_and_album(monkeypatch):
    class Fake:
        def search(self, query, filter=None, limit=None):
            assert filter == "albums"
            return [{"title": "Pablo Honey", "artists": [{"name": "Radiohead"}], "browseId": "MPREb_1"}]

        def _send_request(self, endpoint, body):
            assert body["browseId"] == "MPREb_1"
            return {
                "contents": [
                    _flex_row("v1", ["You", "", "6.8M plays"]),
                    _flex_row("v2", ["Creep", "", "2.4B plays"]),
                ]
            }

    monkeypatch.setattr(ytm, "client", lambda: Fake())
    artist, album, rows = ytm.album_plays("Radiohead", "Pablo Honey")
    assert (artist, album) == ("Radiohead", "Pablo Honey")
    assert [(r["title"], r["artists"], r["album"], r["plays"]) for r in rows] == [
        ("You", ["Radiohead"], "Pablo Honey", 6_800_000),
        ("Creep", ["Radiohead"], "Pablo Honey", 2_400_000_000),
    ]


def test_artist_and_album_plays_endpoints_cache_and_validate(client, monkeypatch):
    artist_calls = []
    monkeypatch.setattr(
        ytm,
        "artist_plays",
        lambda q: artist_calls.append(q) or ("Radiohead", [{"videoId": "v2", "title": "Creep", "plays": 2_400_000_000}]),
    )
    assert client.get("/ytm/artist-plays").status_code == 400
    r1 = client.get("/ytm/artist-plays?q=Radiohead").get_json()
    r2 = client.get("/ytm/artist-plays?q=radiohead").get_json()
    assert r1 == r2 == {"artist": "Radiohead", "tracks": [{"videoId": "v2", "title": "Creep", "plays": 2_400_000_000}]}
    assert artist_calls == ["Radiohead"]

    album_calls = []
    monkeypatch.setattr(
        ytm,
        "album_plays",
        lambda a, al: album_calls.append((a, al)) or ("Radiohead", "Pablo Honey", [{"videoId": "v2", "title": "Creep", "plays": 2_400_000_000}]),
    )
    assert client.get("/ytm/album-plays").status_code == 400
    a1 = client.get("/ytm/album-plays?artist=Radiohead&album=Pablo%20Honey").get_json()
    a2 = client.get("/ytm/album-plays?artist=radiohead&album=pablo%20honey").get_json()
    assert a1 == a2
    assert a1["album"] == "Pablo Honey"
    assert album_calls == [("Radiohead", "Pablo Honey")]
