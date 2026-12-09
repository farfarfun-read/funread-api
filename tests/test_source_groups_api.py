from fastapi.testclient import TestClient

from funread.legado.manage.source.storage import init_source_db
from funread.legado.reader.storage import upsert_source_prefs
from funread_api.app import create_app


def test_historical_source_groups_are_managed_and_survive_reimport():
    def seed(url_id, kind, name, tag, **stats):
        group_field = "bookSourceGroup" if kind == "book" else "sourceGroup"
        url_field = "bookSourceUrl" if kind == "book" else "sourceUrl"
        upsert_source_prefs(
            [
                {
                    "source_type": kind,
                    "url_id": url_id,
                    "name": name,
                    "source_json": {
                        group_field: tag,
                        url_field: f"https://example.com/{url_id}",
                    },
                    **stats,
                }
            ]
        )

    init_source_db()
    client = TestClient(create_app())
    seed(
        1, "book", "漫画", "漫画；精选；搜索失效", test_count=1, test_ok_count=1, last_test_ok=True
    )
    seed(2, "book", "小说", "小说,漫画", test_count=10, test_ok_count=9, last_test_ok=True)
    seed(3, "book", "综合", "普通，666666")
    seed(4, "rss", "资讯", "新闻;工具", manual_locked=True)

    def catalog(kind):
        return {row["name"]: row for row in client.get(f"/api/v1/pool/groups/{kind}").json()}

    def pool(kind, group=None, sort="rank"):
        params = {"source_type": kind, "sort": sort}
        if group is not None:
            params["group"] = group
        response = client.get("/api/v1/pool", params=params)
        assert response.status_code == 200, response.text
        return response.json()["items"]

    book = catalog("book")
    manga = book["漫画与图像"]["id"]
    novels = book["小说"]["id"]
    assert book["漫画与图像"]["count"] == 2
    assert book["未归类"]["count"] == 1
    assert [row["url_id"] for row in pool("book")] == [2, 1, 3]
    assert [row["url_id"] for row in pool("book", "book_verified")] == [2, 1]
    assert pool("book")[1]["groups"] == ["漫画与图像", "FunRead·精选", "FunRead·书源"]
    assert catalog("rss")["FunRead·精修订阅"]["count"] == 1
    assert catalog("rss")["新闻资讯"]["count"] == 1
    assert (
        client.get("/api/v1/pool", params={"source_type": "rss", "group": "book_all"}).status_code
        == 422
    )

    merged = client.post(f"/api/v1/pool/groups/book/{manga}/merge", json={"target_id": novels})
    assert merged.json() == {"updated": 2}
    assert catalog("book")["小说"]["count"] == 2
    assert client.patch(f"/api/v1/pool/groups/book/{novels}", json={"name": "阅读"}).is_success
    seed(5, "book", "新源", "漫画")
    assert {row["url_id"] for row in pool("book", novels, "domain_asc")} == {1, 2, 5}
    assert client.delete(f"/api/v1/pool/groups/book/{novels}").json() == {"updated": 3}
    seed(6, "book", "新小说", "小说")
    assert {row["url_id"] for row in pool("book", "ungrouped")} == {1, 2, 3, 5, 6}

    created = client.post("/api/v1/pool/groups/book", json={"name": "追更"})
    assert created.status_code == 201, created.text
    new_id = created.json()["id"]
    members_url = "/api/v1/pool/groups/book/members"
    assert (
        client.put(members_url, json={"url_ids": [1, 4], "group_ids": [new_id]}).status_code == 404
    )
    assert client.put(members_url, json={"url_ids": [1, 5], "group_ids": [new_id]}).is_success
    assert client.put(members_url, json={"url_ids": [1, 5], "group_ids": [new_id]}).is_success
    assert client.put(
        members_url, json={"url_ids": [1], "group_ids": [], "replace": True}
    ).is_success
    assert [row["url_id"] for row in pool("book", new_id)] == [5]
    assert client.get("/api/v1/pool/book/5/rules").json()["rules"]["bookSourceGroup"] == "漫画"
