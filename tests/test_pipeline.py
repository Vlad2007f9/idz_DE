import pandas as pd
import pytest
from wdi.pipeline import build_panel
from wdi.config import regional_codes, regional_map

@pytest.fixture
def inputs():
    countries=pd.DataFrame({'country_code':regional_codes,'country':regional_codes})
    long=pd.DataFrame([{'country_code':'UKR','year':2000,'metric':'life_expectancy','value':67.0}])
    return long,countries

def test_grid(inputs):
    panel,quality=build_panel(*inputs)
    assert panel.shape==(432,15)
    assert quality.total.sum()==4752
    assert quality.available.sum()==1
    assert panel.life_expectancy.isna().sum()==431

def test_duplicate(inputs):
    long,countries=inputs
    with pytest.raises(ValueError,match='Duplicate'):
        build_panel(pd.concat([long,long]),countries)

def test_unexpected(inputs):
    long,countries=inputs
    long.loc[0,'year']=1999
    with pytest.raises(ValueError,match='Unexpected'):
        build_panel(long,countries)
