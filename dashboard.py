import sqlite3
from contextlib import closing
import pandas as pd
import plotly.express as px
import streamlit as st
from wdi.config import DB, START_YEAR, END_YEAR

st.set_page_config(page_title='WDI Dashboard', layout='wide')
st.title('Показники сталого розвитку — WDI')
if not DB.exists():
    st.info('Дані ще не опубліковані. Запустіть DAG wdi_etl в Airflow та оновіть сторінку.')
    st.stop()
if st.sidebar.button('Оновити дані'):
    st.rerun()
with closing(sqlite3.connect(DB.as_uri()+'?mode=ro',uri=True)) as conn:
    panel, quality, metadata, world, info = [pd.read_sql_query(f'SELECT * FROM {name}',conn) for name in ['regional_panel','regional_quality','regional_indicator_metadata','world_life_expectancy','pipeline_metadata']]
st.caption('Отримано (UTC): '+info.retrieved_at.iloc[0])
groups = st.sidebar.multiselect('Географічні групи', sorted(panel.geographic_group.unique()), default=sorted(panel.geographic_group.unique()))
subset = panel[panel.geographic_group.isin(groups)]
countries = st.sidebar.multiselect('Країни', sorted(subset.country.unique()), default=sorted(subset.country.unique()))
years = st.sidebar.slider('Період',START_YEAR,END_YEAR,(START_YEAR,END_YEAR))
sector = st.sidebar.selectbox('Сфера',metadata.sector.unique())
choices = metadata[metadata.sector==sector].set_index('metric').name.to_dict()
metric = st.sidebar.selectbox('Показник',list(choices),format_func=choices.get)
filtered = subset[subset.country.isin(countries)&subset.year.between(*years)]
a,b,c=st.columns(3)
a.metric('Країн',filtered.country_code.nunique()); b.metric('Рядків',len(filtered)); c.metric('Доступних значень',int(filtered[metric].count()))
t1,t2,t3,t4=st.tabs(['Динаміка','Зріз і таблиця','Якість і метадані','Світовий рейтинг'])
with t1:
    if filtered.empty: st.info('Оберіть країни та групи.')
    else: st.plotly_chart(px.line(filtered.sort_values('year'),x='year',y=metric,color='country',facet_col='geographic_group',facet_col_wrap=3,markers=True,labels={metric:choices[metric]},height=650),use_container_width=True)
with t2:
    year=st.selectbox('Рік зрізу',list(range(years[0],years[1]+1)),index=years[1]-years[0])
    snapshot=filtered[filtered.year==year]
    st.plotly_chart(px.bar(snapshot.dropna(subset=[metric]).sort_values(metric),x=metric,y='country',color='geographic_group',orientation='h',labels={metric:choices[metric]}),use_container_width=True)
    st.dataframe(filtered,use_container_width=True)
    st.download_button('Завантажити CSV',filtered.to_csv(index=False).encode('utf-8-sig'),'wdi_filtered.csv','text/csv')
with t3:
    st.caption('Повнота всієї завантаженої панелі, незалежно від фільтрів')
    st.dataframe(quality); st.plotly_chart(px.bar(quality,x='metric',y='missing_percent'),use_container_width=True)
    st.dataframe(metadata)
with t4:
    st.caption('Усі окремі економіки WDI, 2022 рік; без регіональних агрегатів')
    top=world.dropna(subset=['value']).nlargest(15,'value').sort_values('value')
    st.plotly_chart(px.bar(top,x='value',y='country',orientation='h'),use_container_width=True)
