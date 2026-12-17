import os
import shutil
import pytest
from otterbrix import Client

database_name = "testdb2"
collection_name = "testcol2"

# Hermetic: start from a clean on-disk state so the fixed _id rows below don't
# collide with data persisted by a previous run (mirrors test_collection_sql.py).
_path = os.getcwd() + "/test_collection_sql2"
if os.path.exists(_path):
    shutil.rmtree(_path)
client = Client(_path)
client.execute("CREATE SCHEMA {};".format(database_name))
client.execute("CREATE TABLE {}.{}();".format(database_name, collection_name))


def gen_id(num):
    res = str(num)
    while len(res) < 24:
        res = '0' + res
    return res


@pytest.fixture()
def col(request):
    client.execute("CREATE SCHEMA {};".format(database_name))
    client.execute("CREATE TABLE {}.{}();".format(database_name, collection_name))

    # Insert 100 rows with various types
    query = "INSERT INTO {}.{} (_id, count, count_str, countFloat, count_bool) VALUES ".format(
        database_name, collection_name)
    rows = []
    for num in range(100):
        _id = gen_id(num)
        count_str = str(num)
        count_float = num + 0.1
        count_bool = 'TRUE' if num % 2 != 0 else 'FALSE'
        rows.append("('{}', {}, '{}', {}::DOUBLE, {})".format(_id, num, count_str, count_float, count_bool))
    query += ", ".join(rows) + ";"
    c = client.execute(query)
    assert c.rowcount == 100
    c.close()

    def finalize():
        client.execute("DROP TABLE {}.{};".format(database_name, collection_name)).close()

    request.addfinalizer(finalizer=finalize)
    return client


def test_select_all(col):
    c = col.execute("SELECT * FROM {}.{};".format(database_name, collection_name))
    assert len(c) == 100
    c.close()

def test_select_count(col):
    c = col.execute("SELECT COUNT(*) FROM {}.{};".format(database_name, collection_name))
    assert len(c) == 1
    c.close()


def test_select_where_eq(col):
    c = col.execute("SELECT * FROM {}.{} WHERE count = 50;".format(database_name, collection_name))
    assert len(c) == 1
    c.close()


def test_select_where_gt(col):
    c = col.execute("SELECT * FROM {}.{} WHERE count > 90;".format(database_name, collection_name))
    assert len(c) == 9
    c.close()


def test_select_where_gte(col):
    c = col.execute("SELECT * FROM {}.{} WHERE count >= 90;".format(database_name, collection_name))
    assert len(c) == 10
    c.close()


def test_select_where_lt(col):
    c = col.execute("SELECT * FROM {}.{} WHERE count < 10;".format(database_name, collection_name))
    assert len(c) == 10
    c.close()


def test_select_where_lte(col):
    c = col.execute("SELECT * FROM {}.{} WHERE count <= 10;".format(database_name, collection_name))
    assert len(c) == 11
    c.close()


def test_select_where_ne(col):
    c = col.execute("SELECT * FROM {}.{} WHERE count != 50;".format(database_name, collection_name))
    assert len(c) == 99
    c.close()


def test_select_where_and(col):
    c = col.execute("SELECT * FROM {}.{} WHERE count > 10 AND count <= 50;".format(
        database_name, collection_name))
    assert len(c) == 40
    c.close()


def test_select_where_or(col):
    c = col.execute("SELECT * FROM {}.{} WHERE count < 10 OR count >= 90;".format(
        database_name, collection_name))
    assert len(c) == 20
    c.close()


def test_select_where_bool(col):
    c = col.execute("SELECT * FROM {}.{} WHERE count_bool = TRUE;".format(
        database_name, collection_name))
    assert len(c) == 50
    c.close()


def test_select_where_string(col):
    c = col.execute("SELECT * FROM {}.{} WHERE count_str = '42';".format(
        database_name, collection_name))
    assert len(c) == 1
    c.close()


def test_select_order_by_asc(col):
    c = col.execute("SELECT * FROM {}.{} ORDER BY count ASC;".format(
        database_name, collection_name))
    assert len(c) == 100
    c.next()
    assert c['count'] == 0
    c.next()
    assert c['count'] == 1
    c.close()


def test_select_order_by_desc(col):
    c = col.execute("SELECT * FROM {}.{} ORDER BY count DESC;".format(
        database_name, collection_name))
    assert len(c) == 100
    c.next()
    assert c['count'] == 99
    c.next()
    assert c['count'] == 98
    c.close()


def test_delete_where(col):
    c = col.execute("DELETE FROM {}.{} WHERE count > 90;".format(database_name, collection_name))
    assert c.rowcount == 9
    c.close()

    c = col.execute("SELECT * FROM {}.{};".format(database_name, collection_name))
    assert len(c) == 91
    c.close()


def test_delete_all(col):
    c = col.execute("DELETE FROM {}.{};".format(database_name, collection_name))
    assert c.rowcount == 100
    c.close()

    c = col.execute("SELECT * FROM {}.{};".format(database_name, collection_name))
    assert len(c) == 0
    c.close()


def test_update_set(col):
    c = col.execute("UPDATE {}.{} SET count = 1000 WHERE count < 10;".format(
        database_name, collection_name))
    assert c.rowcount == 10
    c.close()

    c = col.execute("SELECT * FROM {}.{} WHERE count = 1000;".format(
        database_name, collection_name))
    assert len(c) == 10
    c.close()

    c = col.execute("SELECT * FROM {}.{} WHERE count < 10;".format(
        database_name, collection_name))
    assert len(c) == 0
    c.close()


def test_update_set_string(col):
    c = col.execute("UPDATE {}.{} SET count_str = 'updated' WHERE count = 50;".format(
        database_name, collection_name))
    assert c.rowcount == 1
    c.close()

    c = col.execute("SELECT * FROM {}.{} WHERE count_str = 'updated';".format(
        database_name, collection_name))
    assert len(c) == 1
    c.close()


def test_insert_additional_rows(col):
    query = "INSERT INTO {}.{} (_id, count, count_str, countFloat, count_bool) VALUES ".format(
        database_name, collection_name)
    rows = []
    for num in range(100, 110):
        _id = gen_id(num)
        rows.append("('{}', {}, '{}', {}::DOUBLE, TRUE)".format(_id, num, str(num), num + 0.1))
    query += ", ".join(rows) + ";"
    c = col.execute(query)
    assert c.rowcount == 10
    c.close()

    c = col.execute("SELECT * FROM {}.{};".format(database_name, collection_name))
    assert len(c) == 110
    c.close()


def test_create_table_reports_the_oid_it_created():
    created = client.execute("CREATE TABLE {}.created_oid (id bigint);".format(database_name))
    oid = created.created_oid
    created.close()
    assert oid is not None
    catalog = client.execute("SELECT oid FROM pg_catalog.pg_class WHERE relname = 'created_oid';")
    assert catalog.created_oid is None
    assert len(catalog) == 1
    assert catalog.fetchone() == (oid,)
    catalog.close()
