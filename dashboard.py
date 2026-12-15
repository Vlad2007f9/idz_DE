from pathlib import Path
import sqlite3
from contextlib import closing
import pandas as pd
import plotly.express as px
import streamlit as st

st.set_page_config(page_title="Metals Dashboard", layout="wide")

BASE_DIR = Path(__file__).resolve().parent
DB_PATH = BASE_DIR / "data" / "metals.sqlite3"

st.title("Фінансова інформаційна панель (Metals Dashboard)")

if not DB_PATH.exists():
    st.info(
        "База даних `data/metals.sqlite3` ще не створена. "
        "Запустіть DAG `metal_etl` в Airflow та оновіть сторінку."
    )
    st.stop()


@st.cache_data
def load_data(db_mtime: float):
    _ = db_mtime
    uri = f"{DB_PATH.as_uri()}?mode=ro"
    with closing(sqlite3.connect(uri, uri=True)) as conn:
        df = pd.read_sql_query("SELECT * FROM metals_prices", conn)
        meta = pd.read_sql_query("SELECT * FROM pipeline_metadata", conn)

    if df.empty:
        return pd.DataFrame(), meta

    df["Date"] = pd.to_datetime(df["Date"], errors="coerce")
    df = df.dropna(subset=["Date"]).sort_values("Date").reset_index(drop=True)

    for col in df.columns:
        if col != "Date":
            df[col] = pd.to_numeric(df[col], errors="coerce")

    return df, meta


def normalize_series(df_sub: pd.DataFrame, cols: list[str], mode: str) -> pd.DataFrame:
    out = df_sub[["Date"] + cols].copy()
    if mode == "Реальні ціни (USD)":
        return out

    for col in cols:
        s = out[col]
        if mode == "Індекс (перша точка = 100)":
            valid = s.dropna()
            first_val = valid.iloc[0] if not valid.empty else None
            out[col] = (s / first_val) * 100 if first_val else s
        elif mode == "Min-Max (0..1)":
            s_min, s_max = s.min(), s.max()
            if pd.notna(s_min) and pd.notna(s_max) and s_max != s_min:
                out[col] = (s - s_min) / (s_max - s_min)
            else:
                out[col] = 0.0 if pd.notna(s_min) else s
    return out


df, meta = load_data(DB_PATH.stat().st_mtime)

if df.empty:
    st.error("Таблиця `metals_prices` порожня.")
    st.stop()

if not meta.empty and "published_at" in meta.columns:
    st.caption(f"Опубліковано (UTC): {meta['published_at'].iloc[0]}")

st.sidebar.header("Панель керування")
if st.sidebar.button("Оновити дані"):
    st.cache_data.clear()
    st.rerun()

metals = [col for col in df.columns if col != "Date"]
selected_metals = st.sidebar.multiselect(
    "Оберіть метали:",
    options=metals,
    default=metals[:2] if len(metals) >= 2 else metals,
)

min_date = df["Date"].min().date()
max_date = df["Date"].max().date()

start_date = st.sidebar.date_input(
    "Дата початку:", value=min_date, min_value=min_date, max_value=max_date
)
end_date = st.sidebar.date_input(
    "Дата кінця:", value=max_date, min_value=min_date, max_value=max_date
)

if start_date > end_date:
    st.sidebar.error("Помилка: Дата початку не може бути більшою за дату кінця.")
    st.stop()

scale_mode = st.sidebar.selectbox(
    "Масштаб на графіку:",
    options=["Реальні ціни (USD)", "Індекс (перша точка = 100)","Min-Max (0..1)",]
)

days_count = st.sidebar.slider(
    "Кількість попередніх днів для перегляду в таблиці:",
    min_value=1,
    max_value=30,
    value=5,
)

mask = (df["Date"].dt.date >= start_date) & (df["Date"].dt.date <= end_date)
df_filtered = df.loc[mask]

if not selected_metals:
    st.warning("Будь ласка, оберіть хоча б один метал у бічній панелі")
    st.stop()

if df_filtered.empty:
    st.info("Немає даних для відображення за обраний період")
    st.stop()

st.subheader("Динаміка для обраних активів")

df_plot = normalize_series(df_filtered, selected_metals, scale_mode)
y_label = {
    "Реальні ціни (USD)": "Ціна (USD)",
    "Індекс (перша точка = 100)": "Індекс (база = 100)",
    "Min-Max (0..1)": "Нормалізоване значення (0..1)",
}[scale_mode]

df_melted = df_plot.melt(
    id_vars=["Date"],
    value_vars=selected_metals,
    var_name="Asset",
    value_name="Value",
)

fig = px.line(df_melted, x="Date", y="Value", color="Asset", labels={"Value": y_label, "Date": "Дата", "Asset": "Актив"})
fig.update_layout(hovermode="x unified", height=500)
st.plotly_chart(fig, use_container_width=True)

df_recent = (
    df_filtered[["Date"] + selected_metals]
    .tail(days_count)
    .sort_values("Date", ascending=False)
    .copy()
)
df_recent["Date"] = df_recent["Date"].dt.strftime("%Y-%m-%d")

st.dataframe(df_recent, use_container_width=True, hide_index=True)
