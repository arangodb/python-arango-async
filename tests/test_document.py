import asyncio

import pytest
from packaging import version

from arangoasync.exceptions import (
    ArangoServerError,
    DocumentDeleteError,
    DocumentGetError,
    DocumentInsertError,
    DocumentParseError,
    DocumentReplaceError,
    DocumentRevisionError,
    DocumentUpdateError,
    SortValidationError,
)
from tests.helpers import generate_col_name


@pytest.mark.asyncio
async def test_document_insert(doc_col, bad_col, docs):
    # Test insert document with no key
    result = await doc_col.insert({})
    assert await doc_col.get(result["_key"]) is not None

    # Test insert document with ID
    doc_id = f"{doc_col.name}/foo"
    result = await doc_col.insert({"_id": doc_id})
    assert doc_id == result["_id"]
    assert result["_key"] == "foo"
    assert await doc_col.get("foo") is not None
    assert await doc_col.get(doc_id) is not None

    with pytest.raises(DocumentParseError) as err:
        await doc_col.insert({"_id": f"{generate_col_name()}/foo"})
    assert "Bad collection name" in err.value.message

    with pytest.raises(DocumentInsertError):
        await bad_col.insert({})

    # Test insert with default options
    for doc in docs:
        result = await doc_col.insert(doc)
        assert result["_id"] == f"{doc_col.name}/{doc['_key']}"
        assert result["_key"] == doc["_key"]
        assert isinstance(result["_rev"], str)
        assert (await doc_col.get(doc["_key"]))["val"] == doc["val"]


@pytest.mark.asyncio
async def test_document_update(doc_col, bad_col, docs):
    # Test updating a non-existent document
    with pytest.raises(DocumentUpdateError):
        await bad_col.update({"_key": "non-existent", "val": 42})

    # Verbose update
    doc = docs[0]
    assert doc["val"] != 42
    await doc_col.insert(doc)
    doc["val"] = 42
    updated = await doc_col.update(doc, return_old=True, return_new=True)
    assert updated["_key"] == doc["_key"]
    assert "old" in updated
    assert "new" in updated
    new_value = await doc_col.get(doc)
    assert new_value["val"] == doc["val"]

    # Silent update
    doc["val"] = None
    updated = await doc_col.update(doc, silent=True, keep_null=False)
    assert updated is True
    new_value = await doc_col.get(doc)
    assert "val" not in new_value

    # Test wrong revision
    with pytest.raises(DocumentRevisionError):
        await doc_col.update(new_value, if_match="foobar")

    # Update using correct revision
    doc["val"] = 24
    result = await doc_col.update(new_value, silent=True, if_match=new_value["_rev"])
    assert result is True


@pytest.mark.asyncio
async def test_document_replace(doc_col, bad_col, docs):
    # Test updating a non-existent document
    with pytest.raises(DocumentReplaceError):
        await bad_col.replace({"_key": "non-existent", "val": 42})
    # Verbose replace
    doc = docs[0]
    assert doc["val"] != 42
    await doc_col.insert(doc)
    doc["val"] = 42
    doc.pop("loc")
    doc.pop("text")
    replaced = await doc_col.replace(doc, return_old=True, return_new=True)
    assert replaced["_key"] == doc["_key"]
    new_value = await doc_col.get(doc)
    assert new_value["val"] == doc["val"]
    assert "text" not in new_value
    assert "loc" not in new_value
    assert "new" in replaced
    assert "old" in replaced

    # Silent replace
    doc["text"] = "abcd"
    doc["new_entry"] = 3.14
    replaced = await doc_col.replace(doc, silent=True)
    assert replaced is True
    new_value = await doc_col.get(doc)
    assert new_value["text"] == doc["text"]
    assert new_value["new_entry"] == doc["new_entry"]

    # Test wrong revision
    with pytest.raises(DocumentRevisionError):
        await doc_col.replace(new_value, if_match="foobar")

    # Replace using correct revision
    doc["foo"] = "foobar"
    result = await doc_col.replace(new_value, silent=True, if_match=new_value["_rev"])
    assert result is True


@pytest.mark.asyncio
async def test_document_delete(doc_col, bad_col, docs):
    # Test deleting a non-existent document
    with pytest.raises(DocumentDeleteError):
        await bad_col.delete({"_key": "non-existent"})
    deleted = await doc_col.delete({"_key": "non-existent"}, ignore_missing=True)
    assert deleted is False

    # Verbose delete
    doc = docs[0]
    inserted = await doc_col.insert(doc)
    deleted = await doc_col.delete(doc, return_old=True)
    assert deleted["_key"] == inserted["_key"]

    # Silent delete
    await doc_col.insert(doc)
    deleted = await doc_col.delete(doc, silent=True, ignore_missing=True)
    assert deleted is True

    # Test wrong revision
    inserted = await doc_col.insert(doc)
    with pytest.raises(DocumentRevisionError):
        await doc_col.delete(inserted, if_match="foobar")

    # Delete using correct revision
    deleted = await doc_col.delete(doc, silent=True, if_match=inserted["_rev"])
    assert deleted is True


@pytest.mark.asyncio
async def test_document_get(doc_col, bad_col, docs):
    # Test getting a non-existent document
    with pytest.raises(DocumentGetError):
        await bad_col.get({"_key": "non-existent"})
    result = await doc_col.get({"_key": "non-existent"})
    assert result is None

    doc = docs[0]
    inserted = await doc_col.insert(doc)
    result = await doc_col.get(doc)
    assert result["_key"] == inserted["_key"]

    # Test with good revision
    result = await doc_col.get(inserted["_key"], if_match=inserted["_rev"])
    assert result["_key"] == inserted["_key"]

    # Test with non-matching revision
    result = await doc_col.get(inserted["_id"], if_none_match="foobar")
    assert result["_key"] == inserted["_key"]

    # Test with incorrect revision
    with pytest.raises(DocumentGetError):
        await doc_col.get(inserted["_id"], if_none_match=inserted["_rev"])
    with pytest.raises(DocumentRevisionError):
        await doc_col.get(inserted["_id"], if_match="foobar")


@pytest.mark.asyncio
async def test_document_has(doc_col, bad_col, docs):
    # Test getting a non-existent document
    result = await bad_col.has({"_key": "non-existent"})
    assert result is False
    result = await doc_col.has({"_key": "non-existent"})
    assert result is False

    doc = docs[0]
    inserted = await doc_col.insert(doc)
    result = await doc_col.has(doc)
    assert result is True

    # Test with good revision
    result = await doc_col.has(inserted["_key"], if_match=inserted["_rev"])
    assert result is True

    # Test with non-matching revision
    result = await doc_col.has(inserted["_id"], if_none_match="foobar")
    assert result is True

    # Test with incorrect revision
    with pytest.raises(DocumentGetError):
        await doc_col.has(inserted["_id"], if_none_match=inserted["_rev"])
    with pytest.raises(DocumentRevisionError):
        await doc_col.has(inserted["_id"], if_match="foobar")


@pytest.mark.asyncio
async def test_document_get_many(doc_col, bad_col, docs):
    # Test with invalid collection
    with pytest.raises(DocumentGetError):
        await bad_col.get_many(["non-existent"])

    # Insert all documents first
    await asyncio.gather(*[doc_col.insert(doc) for doc in docs])

    # Test with good keys
    many = await doc_col.get_many([doc["_key"] for doc in docs])
    assert len(many) == len(docs)

    # Test with partially good keys
    keys = [doc["_key"] for doc in docs]
    keys.append("invalid_key")
    many = await doc_col.get_many(keys)
    assert len(many) == len(keys) - 1
    assert "error" not in many[-1]

    # Test with full documents
    many = await doc_col.get_many(docs)
    assert len(many) == len(docs)

    # Revs
    bad_rev = many
    bad_rev[0]["_rev"] = "foobar"
    many = await doc_col.get_many([bad_rev[0]], ignore_revs=True)
    assert len(many) == 1
    assert "error" not in many[0]
    many = await doc_col.get_many([bad_rev[0]], ignore_revs=False)
    assert len(many) == 0

    # Empty list
    many = await doc_col.get_many([])
    assert len(many) == 0


@pytest.mark.asyncio
async def test_document_find(doc_col, bad_col, docs):
    # Check errors first
    with pytest.raises(DocumentGetError):
        await bad_col.find()
    with pytest.raises(ValueError):
        await doc_col.find(limit=-1)
    with pytest.raises(ValueError):
        await doc_col.find(skip="abcd")
    with pytest.raises(ValueError):
        await doc_col.find(filters="abcd")
    with pytest.raises(SortValidationError):
        await doc_col.find(sort="abcd")
    with pytest.raises(SortValidationError):
        await doc_col.find(sort=[{"x": "text", "sort_order": "ASC"}])

    # Insert all documents
    await asyncio.gather(*[doc_col.insert(doc) for doc in docs])

    # Empty find
    filter_docs = []
    async for doc in await doc_col.find():
        filter_docs.append(doc)
    assert len(filter_docs) == len(docs)

    # Test with filter
    filter_docs = []
    async for doc in await doc_col.find(filters={"val": 42}):
        filter_docs.append(doc)
    assert len(filter_docs) == 0
    async for doc in await doc_col.find(filters={"text": "foo"}):
        filter_docs.append(doc)
    assert len(filter_docs) == 3
    filter_docs = []
    async for doc in await doc_col.find(filters={"text": "foo", "val": 1}):
        filter_docs.append(doc)
    assert len(filter_docs) == 1

    # Test with limit
    filter_docs = []
    async for doc in await doc_col.find(limit=2):
        filter_docs.append(doc)
    assert len(filter_docs) == 2

    # Test with skip
    filter_docs = []
    async for doc in await doc_col.find(skip=2, allow_dirty_read=True):
        filter_docs.append(doc)
    assert len(filter_docs) == len(docs) - 2

    # Test with sort
    filter_docs = []
    async for doc in await doc_col.find(
        {}, sort=[{"sort_by": "text", "sort_order": "ASC"}]
    ):
        filter_docs.append(doc)

    for idx in range(len(filter_docs) - 1):
        assert filter_docs[idx]["text"] <= filter_docs[idx + 1]["text"]


@pytest.mark.asyncio
async def test_document_match_with_invalid_field_name(doc_col):
    field = "foo`bar"
    dotted_field = "foo.bar"
    complex_field = "foo.bar`baz.qux`quux"

    await doc_col.insert_many(
        [
            {
                "_key": "find",
                field: "find",
                dotted_field: "find",
                complex_field: "find",
            },
            {
                "_key": "update",
                field: "update",
                dotted_field: "update",
                complex_field: "update",
            },
            {
                "_key": "replace",
                field: "replace",
                dotted_field: "replace",
                complex_field: "replace",
            },
            {
                "_key": "delete",
                field: "delete",
                dotted_field: "delete",
                complex_field: "delete",
            },
            {
                "_key": "nested",
                "foo": {"bar`baz": {"qux`quux": "nested"}},
            },
        ]
    )

    assert [doc["_key"] async for doc in await doc_col.find({field: "find"})] == [
        "find"
    ]
    assert [
        doc["_key"] async for doc in await doc_col.find({dotted_field: "find"})
    ] == ["find"]
    assert [
        doc["_key"] async for doc in await doc_col.find({complex_field: "find"})
    ] == ["find"]
    assert [
        doc["_key"] async for doc in await doc_col.find({complex_field: "nested"})
    ] == ["nested"]
    assert [
        doc["_key"]
        async for doc in await doc_col.find(
            {}, sort=[{"sort_by": complex_field, "sort_order": "ASC"}]
        )
    ] == ["delete", "find", "nested", "replace", "update"]

    assert await doc_col.update_match({field: "update"}, {"updated": True}) == 1
    assert (await doc_col.get("update"))["updated"] is True

    assert await doc_col.replace_match({field: "replace"}, {"replaced": True}) == 1
    assert (await doc_col.get("replace"))["replaced"] is True

    assert await doc_col.delete_match({field: "delete"}) == 1
    assert not await doc_col.has("delete")


@pytest.mark.asyncio
async def test_document_insert_many(cluster, db_version, doc_col, bad_col, docs):
    # Check errors
    with pytest.raises(DocumentInsertError):
        await bad_col.insert_many(docs)

    # Insert all documents
    result = await doc_col.insert_many(docs, return_new=True)
    assert len(result) == len(docs)
    for res in result:
        assert "error" not in res

    # Empty list
    result = await doc_col.insert_many([])
    assert len(result) == 0

    # Insert again (should not work due to unique constraint)
    result = await doc_col.insert_many(docs)
    assert len(result) == len(docs)
    for res in result:
        assert "error" in res

    # Silent mode
    if cluster and db_version < version.parse("3.12.0"):
        pytest.skip("Skipping silent option")

    result = await doc_col.insert_many(docs, silent=True)
    assert len(result) == len(docs)
    for res in result:
        assert "error" in res
    await doc_col.truncate()
    result = await doc_col.insert_many(docs, silent=True)
    assert len(result) == 0


@pytest.mark.asyncio
async def test_document_replace_many(cluster, db_version, doc_col, bad_col, docs):
    # Check errors
    with pytest.raises(DocumentReplaceError):
        await bad_col.replace_many(docs)

    # Empty list
    result = await doc_col.replace_many([])
    assert len(result) == 0

    # Replace "not found" documents
    result = await doc_col.replace_many(docs, return_new=True)
    assert len(result) == len(docs)
    for res in result:
        assert "error" in res

    # Replace successfully
    result = await doc_col.insert_many(docs, return_new=True)
    replacements = []
    for doc in result:
        replacements.append({"_key": doc["_key"], "val": 42})
    result = await doc_col.replace_many(replacements, return_new=True)
    assert len(result) == len(docs)
    for doc in result:
        assert doc["new"]["val"] == 42
        assert "text" not in doc["new"]

    # Silent mode
    if cluster and db_version < version.parse("3.12.0"):
        pytest.skip("Skipping silent option")

    result = await doc_col.replace_many(docs, silent=True)
    assert len(result) == 0
    await doc_col.truncate()
    result = await doc_col.replace_many(docs, silent=True)
    assert len(result) == len(docs)
    for res in result:
        assert "error" in res


@pytest.mark.asyncio
async def test_document_update_many(db_version, cluster, doc_col, bad_col, docs):
    # Check errors
    with pytest.raises(DocumentUpdateError):
        await bad_col.update_many(docs)

    # Empty list
    result = await doc_col.update_many([])
    assert len(result) == 0

    # Update "not found" documents
    result = await doc_col.update_many(docs, return_new=True)
    assert len(result) == len(docs)
    for res in result:
        assert "error" in res

    # Update successfully
    result = await doc_col.insert_many(docs, return_new=True)
    updates = []
    for doc in result:
        updates.append({"_key": doc["_key"], "val": 42})
    result = await doc_col.update_many(updates, return_new=True)
    assert len(result) == len(docs)
    for doc in result:
        assert doc["new"]["val"] == 42
        assert "text" in doc["new"]

    # Silent mode
    if cluster and db_version < version.parse("3.12.0"):
        pytest.skip("Skipping silent option")

    result = await doc_col.update_many(docs, silent=True)
    assert len(result) == 0
    await doc_col.truncate()
    result = await doc_col.update_many(docs, silent=True)
    assert len(result) == len(docs)
    for res in result:
        assert "error" in res


@pytest.mark.asyncio
async def test_document_delete_many(db_version, cluster, doc_col, bad_col, docs):
    # Check errors
    with pytest.raises(DocumentDeleteError):
        await bad_col.delete_many(docs)

    # Empty list
    result = await doc_col.delete_many([])
    assert len(result) == 0

    # Delete "not found" documents
    result = await doc_col.delete_many(docs, return_old=True)
    assert len(result) == len(docs)
    for res in result:
        assert "error" in res

    # Delete successfully
    result = await doc_col.insert_many(docs, return_new=True)
    deleted = []
    for doc in result:
        deleted.append({"_key": doc["_key"], "val": 42})
    result = await doc_col.delete_many(deleted, return_old=True)
    assert len(result) == len(docs)

    # Wrong and right rev
    result = await doc_col.insert_many(docs, return_new=True)
    deleted = [result[0]["new"], result[1]["new"]]
    deleted[1]["_rev"] = "foobar"
    result = await doc_col.delete_many(deleted, ignore_revs=False)
    assert "_key" in result[0]
    assert "error" in result[1]

    # Silent mode
    if cluster and db_version < version.parse("3.12.0"):
        pytest.skip("Skipping silent option")

    await doc_col.truncate()
    _ = await doc_col.insert_many(docs)
    result = await doc_col.delete_many(docs, silent=True)
    assert len(result) == 0
    result = await doc_col.delete_many(docs, silent=True)
    assert len(result) == len(docs)
    for res in result:
        assert "error" in res


@pytest.mark.asyncio
async def test_document_update_match(doc_col, bad_col, docs):
    # Check errors first
    with pytest.raises(DocumentUpdateError):
        await bad_col.update_match({}, {})
    with pytest.raises(ValueError):
        await doc_col.update_match({}, {}, limit=-1)
    with pytest.raises(ValueError):
        await doc_col.update_match("abcd", {})

    # Insert all documents
    await doc_col.insert_many(docs)

    # Update value for all documents
    count = await doc_col.update_match({}, {"val": 42})
    async for doc in await doc_col.find():
        assert doc["val"] == 42
    assert count == len(docs)

    # Update documents partially
    count = await doc_col.update_match({"text": "foo"}, {"val": 24})
    async for doc in await doc_col.find():
        if doc["text"] == "foo":
            assert doc["val"] == 24
    assert count == sum([1 for doc in docs if doc["text"] == "foo"])

    # No matching documents
    count = await doc_col.update_match({"text": "no_matching"}, {"val": -1})
    async for doc in await doc_col.find():
        assert doc["val"] != -1
    assert count == 0


@pytest.mark.asyncio
async def test_document_replace_match(doc_col, bad_col, docs):
    # Check errors first
    with pytest.raises(DocumentReplaceError):
        await bad_col.replace_match({}, {})
    with pytest.raises(ValueError):
        await doc_col.replace_match({}, {}, limit=-1)
    with pytest.raises(ValueError):
        await doc_col.replace_match("abcd", {})

    # Replace all documents
    await doc_col.insert_many(docs)
    count = await doc_col.replace_match({}, {"replacement": 42})
    async for doc in await doc_col.find():
        assert "replacement" in doc
        assert "val" not in doc
    assert count == len(docs)
    await doc_col.truncate()

    # Replace documents partially
    await doc_col.insert_many(docs)
    count = await doc_col.replace_match({"text": "foo"}, {"replacement": 24})
    async for doc in await doc_col.find():
        if doc.get("text") == "bar":
            assert "replacement" not in doc
        else:
            assert "replacement" in doc
    assert count == sum([1 for doc in docs if doc["text"] == "foo"])
    await doc_col.truncate()

    # No matching documents
    await doc_col.insert_many(docs)
    count = await doc_col.replace_match({"text": "no_matching"}, {"val": -1})
    async for doc in await doc_col.find():
        assert doc["val"] != -1
    assert count == 0


@pytest.mark.asyncio
async def test_document_delete_match(doc_col, bad_col, docs):
    # Check errors first
    with pytest.raises(DocumentDeleteError):
        await bad_col.delete_match({})
    with pytest.raises(ValueError):
        await doc_col.delete_match({}, limit=-1)
    with pytest.raises(ValueError):
        await doc_col.delete_match("abcd")

    # Delete all documents
    await doc_col.insert_many(docs)
    count = await doc_col.delete_match({})
    assert count == len(docs)
    assert await doc_col.count() == 0

    # Delete documents partially
    await doc_col.insert_many(docs)
    count = await doc_col.delete_match({"text": "foo"})
    async for doc in await doc_col.find():
        assert doc["text"] != "foo"
    assert count == sum([1 for doc in docs if doc["text"] == "foo"])
    await doc_col.truncate()

    # No matching documents
    await doc_col.insert_many(docs)
    count = await doc_col.delete_match({"text": "no_matching"})
    assert count == 0


@pytest.mark.asyncio
async def test_document_db_operations(db, bad_db, doc_col, docs):
    # Insert a document through the collection API
    doc = await doc_col.insert(docs[0])

    # Check if the document exists in the database
    assert await db.has_document(doc) is True
    assert await db.has_document({"_id": "missing_col/missing_doc"}) is False
    assert await db.has_document("missing_doc") is False
    with pytest.raises(DocumentGetError):
        await bad_db.has_document(doc)

    # Get the document
    doc2 = await db.document(doc["_id"])
    assert doc2["_id"] == doc["_id"]
    with pytest.raises(DocumentGetError):
        await bad_db.document(doc["_id"])

    # Insert a new document
    doc = await db.insert_document(doc_col.name, docs[1])
    assert doc["_id"] == f"{doc_col.name}/{doc['_key']}"
    with pytest.raises(DocumentInsertError):
        await bad_db.insert_document(doc_col.name, docs[2])

    # Update the document
    doc["val"] = 100
    updated_doc = await db.update_document(doc, return_new=True)
    assert updated_doc["_id"] == doc["_id"]
    assert updated_doc["new"]["val"] == 100
    with pytest.raises(DocumentUpdateError):
        await bad_db.update_document(doc)

    # Replace the document
    doc["val"] = 200
    replaced_doc = await db.replace_document(doc, return_new=True)
    assert replaced_doc["_id"] == doc["_id"]
    assert replaced_doc["new"]["val"] == 200
    with pytest.raises(DocumentReplaceError):
        await bad_db.replace_document(doc)

    # Delete the document
    deleted_doc = await db.delete_document(doc["_id"], return_old=True)
    assert deleted_doc["_id"] == doc["_id"]
    assert deleted_doc["old"]["val"] == 200
    with pytest.raises(DocumentDeleteError):
        await bad_db.delete_document(doc)


@pytest.mark.asyncio
async def test_document_key_with_slash(db):
    """A key containing slashes must not address another collection."""
    col = await db.create_collection(generate_col_name())
    other = await db.create_collection(generate_col_name())
    await other.insert({"_key": "k1", "val": 1})
    key = f"../{other.name}/k1"
    doc_id = f"{col.name}/{key}"

    # The server either reports a missing document or refuses the illegal key.
    for document in [doc_id, {"_key": key}, {"_id": doc_id}]:
        for func in [col.get, col.has]:
            try:
                assert not await func(document)
            except ArangoServerError as err:
                assert err.http_code in {400, 404}
        with pytest.raises(DocumentDeleteError):
            await col.delete(document)

    for body in [{"_key": key, "val": 2}, {"_id": doc_id, "val": 2}]:
        with pytest.raises(DocumentUpdateError):
            await col.update(body)
        with pytest.raises(DocumentReplaceError):
            await col.replace(body)

    assert (await other.get("k1"))["val"] == 1


@pytest.mark.asyncio
async def test_document_key_punctuation(doc_col):
    """Every character permitted in a key must survive the round trip."""
    key = "a_-:.@()+,=;$!*'%41"
    await doc_col.insert({"_key": key, "val": 1})

    assert await doc_col.has(key)
    assert (await doc_col.get(f"{doc_col.name}/{key}"))["val"] == 1
    await doc_col.update({"_key": key, "val": 2})
    assert (await doc_col.get({"_key": key}))["val"] == 2
    await doc_col.replace({"_key": key, "val": 3})
    assert (await doc_col.get(key))["val"] == 3
    assert await doc_col.delete(key)
    assert not await doc_col.has(key)
