import os
import uuid
from typing import TypedDict

import geopandas
import pytest
from dagster import build_output_context
from shapely.geometry import LineString, Point
from sqlalchemy import create_engine, text
from sqlalchemy.engine import URL

from pipeline.resources.postgis_geopandas_io_manager import PostGISGeoPandasIOManager


class DBConfig(TypedDict):
    host: str
    port: int
    user: str
    password: str
    database: str


# Defaults match the postgis service of docker-compose.dev.yml
DB_CONFIG: DBConfig = {
    'host': os.getenv('TEST_POSTGIS_HOST', 'postgis'),
    'port': int(os.getenv('TEST_POSTGIS_PORT', '5432')),
    'user': os.getenv('TEST_POSTGIS_USER', 'admin'),
    'password': os.getenv('TEST_POSTGIS_PASSWORD', 'admin'),
    'database': os.getenv('TEST_POSTGIS_DB', 'pipeline'),
}


@pytest.fixture
def engine():
    url = URL.create(
        'postgresql+psycopg2',
        username=DB_CONFIG['user'],
        password=DB_CONFIG['password'],
        host=DB_CONFIG['host'],
        port=DB_CONFIG['port'],
        database=DB_CONFIG['database'],
    )
    engine = create_engine(url)
    try:
        with engine.connect() as con:
            con.execute(text('CREATE EXTENSION IF NOT EXISTS postgis'))
            con.commit()
    except Exception as e:
        pytest.skip(f'No PostGIS database reachable: {e}')
    yield engine
    engine.dispose()


@pytest.fixture
def schema(engine):
    schema = f'test_{uuid.uuid4().hex[:8]}'
    yield schema
    with engine.connect() as con:
        con.execute(text(f'DROP SCHEMA IF EXISTS {schema} CASCADE'))
        con.commit()


@pytest.fixture
def io_manager() -> PostGISGeoPandasIOManager:
    return PostGISGeoPandasIOManager(**DB_CONFIG)


def _write(io_manager, schema, frame):
    io_manager.handle_output(build_output_context(asset_key=[schema, 'stations']), frame)


def _columns(engine, schema) -> dict[str, str]:
    with engine.connect() as con:
        rows = con.execute(
            text(
                """SELECT a.attname, format_type(a.atttypid, a.atttypmod) FROM pg_attribute a
                    WHERE a.attrelid = :rel ::regclass AND a.attnum > 0 AND NOT a.attisdropped"""
            ),
            {'rel': f'{schema}.stations'},
        )
        return dict(rows.fetchall())


def _frame(geometry=None, **columns) -> geopandas.GeoDataFrame:
    return geopandas.GeoDataFrame(
        {'id': ['a'], **{k: [v] for k, v in columns.items()}},
        geometry=[geometry or Point(9.0, 48.0)],
        crs='EPSG:4326',
    ).set_index('id')


def test_new_column_recreates_table(io_manager, engine, schema):
    _write(io_manager, schema, _frame(name='Station A'))
    _write(io_manager, schema, _frame(name='Station A', capacity=10))

    assert {'id', 'name', 'capacity', 'geometry'} <= set(_columns(engine, schema))


def test_missing_column_is_kept(io_manager, engine, schema):
    _write(io_manager, schema, _frame(name='Station A', capacity=10))
    _write(io_manager, schema, _frame(name='Station A'))

    assert 'capacity' in _columns(engine, schema)
    with engine.connect() as con:
        assert con.execute(text(f'SELECT capacity FROM {schema}.stations')).scalar_one() is None


def test_missing_column_is_kept_when_recreating(io_manager, engine, schema):
    _write(io_manager, schema, _frame(LineString([(9.0, 48.0), (9.1, 48.1)]), name='Station A', capacity=10))
    _write(io_manager, schema, _frame(LineString([(9.0, 48.0), (9.1, 48.1)]), name='Station A'))

    columns = _columns(engine, schema)
    assert columns['geometry'] == 'geometry(LineString,4326)'
    assert columns['capacity'] == 'bigint'


def test_unchanged_schema_keeps_table(io_manager, engine, schema):
    _write(io_manager, schema, _frame(name='Station A'))
    with engine.connect() as con:
        oid_before = con.execute(text(f"SELECT '{schema}.stations'::regclass::oid")).scalar_one()

    _write(io_manager, schema, _frame(name='Station B'))

    with engine.connect() as con:
        assert con.execute(text(f"SELECT '{schema}.stations'::regclass::oid")).scalar_one() == oid_before
        assert con.execute(text(f'SELECT name FROM {schema}.stations')).scalar_one() == 'Station B'
