from pathlib import Path
import os
ROOT = Path(__file__).resolve().parents[1]
DATA = Path(os.environ.get("WDI_DATA_DIR", str(ROOT / "data"))).resolve()
DB = DATA / "wdi.sqlite3"
REGIONAL_GROUPS = {
    'Європа': ['UKR', 'POL', 'DEU'],
    'Північна Америка': ['USA', 'CAN', 'MEX'],
    'Центральна Америка': ['GTM', 'CRI', 'PAN'],
    'Південна Америка': ['BRA', 'ARG', 'CHL'],
    'Азія': ['CHN', 'IND', 'JPN'],
    'Африка': ['ZAF', 'KEN', 'EGY']
}
REGIONAL_METRICS = {
    'Економіка': {
        'NY.GDP.PCAP.KD': 'gdp_per_capita_constant',
        'NY.GDP.MKTP.KD.ZG': 'gdp_growth',
        'SL.GDP.PCAP.EM.KD': 'gdp_per_worker',
        'EG.GDP.PUSE.KO.PP.KD': 'energy_productivity'},
    'Соціальна сфера': {
        'SP.DYN.LE00.IN': 'life_expectancy',
        'SH.DYN.MORT': 'under5_mortality',
        'SL.UEM.TOTL.ZS': 'unemployment',
        'SH.H2O.BASW.ZS': 'drinking_water_access'},
    'Екологія': {
        'EG.FEC.RNEW.ZS': 'renewable_energy',
        'AG.LND.FRST.ZS': 'forest_area',
        'EN.ATM.PM25.MC.M3': 'pm25_exposure'}
}
regional_codes = [code for codes in REGIONAL_GROUPS.values() for code in codes]
regional_map = {code: name for metrics in REGIONAL_METRICS.values() for code, name in metrics.items()}
region_lookup = {code: group for group, codes in REGIONAL_GROUPS.items() for code in codes}
sector_lookup = {code: sector for sector, metrics in REGIONAL_METRICS.items() for code in metrics}
START_YEAR, END_YEAR = 2000, 2023

