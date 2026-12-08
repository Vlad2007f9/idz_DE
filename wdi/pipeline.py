import hashlib
from contextlib import closing
import sqlite3
from datetime import datetime, timezone
from pathlib import Path
import pandas as pd
from wdi.config import *
from wdi.client import get_countries, get_indicators, load_series


def workspace(run_id):
    path = DATA / 'staging' / hashlib.sha256(run_id.encode()).hexdigest()[:24]
    path.mkdir(parents=True, exist_ok=True)
    return path


def extract(run_id):
    path = workspace(run_id)
    countries, indicators = get_countries(), get_indicators()
    frames = []
    for code, metric in regional_map.items():
        df = load_series(code, countries, indicators, regional_codes, START_YEAR, END_YEAR)
        df['metric'] = metric
        frames.append(df)
    long = pd.concat(frames, ignore_index=True)
    long['geographic_group'] = long.country_code.map(region_lookup)
    long['sector'] = long.indicator_code.map(sector_lookup)
    metadata = indicators[indicators.id.isin(regional_map)].copy()
    metadata['metric'] = metadata.id.map(regional_map)
    metadata['sector'] = metadata.id.map(sector_lookup)
    world = load_series('SP.DYN.LE00.IN', countries, indicators, 'all', 2022, 2022)
    for name, df in dict(countries=countries, indicators=indicators, regional_long=long,
                         regional_indicator_metadata=metadata, world_life_expectancy=world).items():
        df.to_csv(path / f'{name}.csv', index=False)
    (path / 'retrieved_at.txt').write_text(datetime.now(timezone.utc).isoformat())


def build_panel(long, countries):
    keys = ['country_code','year','metric']
    if long.duplicated(keys).any():
        raise ValueError('Duplicate observation keys')
    grid = pd.MultiIndex.from_product([regional_codes, range(START_YEAR, END_YEAR+1), list(regional_map.values())], names=keys)
    actual = long.set_index(keys)['value']
    if not actual.index.isin(grid).all():
        raise ValueError('Unexpected observation keys')
    values = actual.reindex(grid)
    quality = values.groupby(level='metric').agg(total='size', available='count').reset_index()
    quality['missing'] = quality.total - quality.available
    quality['missing_percent'] = 100 * quality.missing / quality.total
    panel = values.unstack('metric').reset_index()
    panel.columns.name = None
    panel = panel.merge(countries[['country_code','country']], on='country_code', how='left', validate='many_to_one')
    panel['geographic_group'] = panel.country_code.map(region_lookup)
    return panel[['geographic_group','country_code','country','year',*regional_map.values()]], quality


def transform(run_id):
    path = workspace(run_id)
    panel, quality = build_panel(pd.read_csv(path/'regional_long.csv'), pd.read_csv(path/'countries.csv'))
    panel.to_csv(path/'regional_panel.csv', index=False)
    quality.to_csv(path/'regional_quality.csv', index=False)


def validate(run_id):
    path = workspace(run_id)
    panel = pd.read_csv(path/'regional_panel.csv')
    quality = pd.read_csv(path/'regional_quality.csv')
    expected = len(regional_codes)*(END_YEAR-START_YEAR+1)
    if len(panel)!=expected or panel.duplicated(['country_code','year']).any() or panel.country.isna().any():
        raise ValueError('Invalid panel')
    if set(quality.metric)!=set(regional_map.values()) or not quality.total.eq(expected).all():
        raise ValueError('Invalid quality grid')
    if not quality.set_index('metric').available.eq(panel[list(regional_map.values())].count()).all():
        raise ValueError('Quality mismatch')
    if quality.available.eq(0).all():
        raise ValueError('No numerical observations returned')


TABLES = ['countries','indicators','regional_long','regional_indicator_metadata','world_life_expectancy','regional_panel','regional_quality']


def publish(run_id):
    path = workspace(run_id)
    validate(run_id)
    # Build a complete database in a separate file, then atomically replace the published snapshot.
    tmp = path/'publish.sqlite3'
    tmp.unlink(missing_ok=True)
    with closing(sqlite3.connect(tmp)) as conn, conn:
        for name in TABLES:
            pd.read_csv(path/f'{name}.csv').to_sql(name, conn, index=False, if_exists='replace')
        conn.execute('CREATE UNIQUE INDEX panel_key ON regional_panel(country_code, year)')
        conn.execute('CREATE UNIQUE INDEX observation_key ON regional_long(country_code, year, metric)')
        pd.DataFrame([{'run_id':run_id,'retrieved_at':(path/'retrieved_at.txt').read_text(),'published_at':datetime.now(timezone.utc).isoformat()}]).to_sql('pipeline_metadata',conn,index=False)
    tmp.replace(DB)
