import requests
import pandas as pd
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry
BASE_URL = "https://api.worldbank.org/v2"
session = requests.Session()
retry = Retry(total=3, backoff_factor=1,
              status_forcelist=[429, 500, 502, 503, 504],
              allowed_methods=['GET'])
session.mount('https://', HTTPAdapter(max_retries=retry))

def wb_get(endpoint, params=None, per_page=1000):
    query = {**(params or {}), 'format': 'json', 'per_page': per_page}
    records = []
    page = 1
    while True:
        query['page'] = page
        r = session.get(f'{BASE_URL}/{endpoint.lstrip("/")}', params=query, timeout=60)
        r.raise_for_status()
        data = r.json()
        if not (isinstance(data, list) and len(data) == 2
                and isinstance(data[0], dict) and 'pages' in data[0]
                and (data[1] is None or isinstance(data[1], list))):
            raise ValueError(f'Unexpected API response: {data}')
        records.extend(data[1] or [])
        if page >= int(data[0]['pages']):
            return records
        page += 1
def get_countries():
    df = pd.json_normalize(wb_get('country'))
    df = df.loc[df['region.value'] != 'Aggregates',
                ['id', 'iso2Code', 'name', 'region.value', 'incomeLevel.value']]
    return df.rename(columns={'id':'country_code', 'iso2Code':'iso2',
                              'name':'country', 'region.value':'region',
                              'incomeLevel.value':'income_level'}).reset_index(drop=True)

def get_indicators():
    df = pd.json_normalize(wb_get('source/2/indicator'))
    return df.reindex(columns=['id','name','unit','sourceNote','sourceOrganization'])

def load_series(indicator, countries, indicators, country_codes='all', start_year=2000, end_year=2023):
    if not (isinstance(start_year, int) and isinstance(end_year, int)
            and 1900 <= start_year <= end_year <= 2100):
        raise ValueError('Некоректний діапазон років')
    codes = [country_codes] if isinstance(country_codes, str) else list(country_codes)
    codes = list(dict.fromkeys(c.strip().upper() for c in codes))
    valid = set(countries['country_code'])
    all_countries = codes == ['ALL']
    if not codes or (not all_countries and not set(codes) <= valid):
        raise ValueError(f'Некоректні коди країн: {codes}')
    if indicator not in set(indicators['id']):
        raise ValueError(f'Індикатор відсутній у каталозі WDI: {indicator}')
    path = 'all' if all_countries else ';'.join(codes)
    records = wb_get(f'country/{path}/indicator/{indicator}',
                     {'source': 2, 'date': f'{start_year}:{end_year}'})
    columns = ['country_code','country','indicator_code','indicator','year','value']
    if not records:
        return pd.DataFrame(columns=columns)
    df = pd.json_normalize(records).rename(columns={
        'countryiso3code':'country_code', 'country.value':'country',
        'indicator.id':'indicator_code', 'indicator.value':'indicator', 'date':'year'})
    df = df[columns].copy()
    df = df[df['country_code'].isin(valid if all_countries else codes)].copy()
    df['year'] = pd.to_numeric(df['year'], errors='raise').astype(int)
    df['value'] = pd.to_numeric(df['value'], errors='raise')
    return df.sort_values(['country_code','year']).reset_index(drop=True)
