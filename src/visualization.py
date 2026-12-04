import os
import re
import sys
from pathlib import Path
import matplotlib.pyplot as plt
import numpy as np
import pandas as pd
import plotly.express as px
import seaborn as sns
import streamlit as st
import pycountry
from dotenv import load_dotenv
parent_dir = Path(__file__).resolve().parent.parent
sys.path.append(str(parent_dir))
from src.utils.utilities import get_dremio_connection, query_table

load_dotenv(override=True)
st.set_page_config(layout="wide")

dremio_conn = get_dremio_connection(
    os.getenv("DREMIO_USER"),
    os.getenv("DREMIO_PASSWORD"),
    os.getenv("DREMIO_HOST"),
    int(os.getenv("DREMIO_PORT", "32010")),
)

st.title("Visualizing Trends in US International Trade")

def get_iso3(country_name):
    try:
        return pycountry.countries.lookup(country_name).alpha_3
    except LookupError:
        return None

def classify_code(code):
    if re.match(r"^\d{2}-\d{2}_", code):
        return "HS"
    if re.match(r"^UNCTAD-SoP\d$", code):
        return "SoP"
    return "Broad"

def rename_codes(code):
    return code.split("_")[1] if re.match(r"^\d{2}-\d{2}_", code) else code

@st.cache_data(ttl=3600)
def get_trade_data(trade, year, classification, threshold):
    indicator = "MPRT-TRD-VL" if trade == "import" else "XPRT-TRD-VL"
    query = f"""
        SELECT PRODUCTCODE, OBS_VALUE
        FROM nessie.staged.staged_wits_trade
        WHERE PARTNER_CTY = 'WLD'
          AND TRADE_INDICATOR = '{indicator}'
          AND TIME_PERIOD = {year}
    """
    df = query_table(dremio_conn, query)
    df["group"] = df["PRODUCTCODE"].apply(classify_code)
    df["PRODUCTCODE"] = df["PRODUCTCODE"].apply(rename_codes)
    df = df[df["group"] == classification]
    df = df[df["PRODUCTCODE"] != "Total"]
    total_value = df["OBS_VALUE"].sum()
    main = df[df["OBS_VALUE"] / total_value * 100 >= threshold]
    others = df[df["OBS_VALUE"] / total_value * 100 < threshold]
    if not others.empty:
        main = pd.concat(
            [
                main,
                pd.DataFrame(
                    {
                        "PRODUCTCODE": ["Others"],
                        "OBS_VALUE": [others["OBS_VALUE"].sum()],
                    }
                ),
            ],
            ignore_index=True,
        )
    return main, total_value

def display_summary(import_total, export_total):
    c1, c2 = st.columns(2)
    with c1:
        st.metric("Total Import (Trillion USD)", f"${import_total/1e9:.2f}T")
    with c2:
        st.metric("Total Export (Trillion USD)", f"${export_total/1e9:.2f}T")

def get_volume_query(data_type, year, month):
    year_col = "EXPORT_YEAR" if data_type == "export" else "IMPORT_YEAR"
    month_col = "EXPORT_MONTH" if data_type == "export" else "IMPORT_MONTH"
    table = f"staged_{data_type}_hs"
    value_col = "ALL_VAL_MO" if data_type == "export" else "GEN_VAL_MO"
    return f"""
        SELECT
            CTY_NAME,
            SUM({value_col}) AS total_value
        FROM "nessie.staged".{table}
        WHERE DIST_NAME != 'TOTAL FOR ALL DISTRICTS'
          AND SUMMARY_LVL = 'DET'
          AND {year_col} = {year}
          AND {month_col} = {month}
          AND CTY_CODE IS NOT NULL
        GROUP BY CTY_NAME
    """

def get_volume_over_time(data_type, country, start_year, end_year):
    year_col = "EXPORT_YEAR" if data_type == "export" else "IMPORT_YEAR"
    month_col = "EXPORT_MONTH" if data_type == "export" else "IMPORT_MONTH"
    table = f"staged_{data_type}_hs"
    value_col = "ALL_VAL_MO" if data_type == "export" else "GEN_VAL_MO"
    return f"""
        SELECT
            {year_col} as trade_year,
            {month_col} as trade_month,
            SUM({value_col})/1e9 AS total_value,
            SUM(AIR_VAL_MO)/1e9 AS air_val, 
            SUM(VES_VAL_MO)/1e9 AS vessel_val, 
            SUM(CNT_VAL_MO)/1e9 AS container_val
        FROM "nessie.staged".{table}
        WHERE DIST_NAME != 'TOTAL FOR ALL DISTRICTS'
          AND SUMMARY_LVL = 'DET'
          AND {year_col} BETWEEN {start_year} AND {end_year}
          AND CTY_NAME = '{country.upper()}'
          AND CTY_CODE IS NOT NULL
        GROUP BY {year_col}, {month_col}
        ORDER BY {year_col}, {month_col}
    """

import_dict = {
    "wheat": "100810",
    "furniture": "940350",
    "metal furniture": "940320",
    "processors": "854231",
    "clothing(cotton)": "620342",
    "television sets": "852872",
    "refrigerators": "841810",
    "air conditioners": "841510",
    "footwear": "640399",
    "plastic articles": "392690",
    "cars": "870323",
    "Head phones, earphones and combined microphone/speaker sets": "851830",
    "CHRISTMAS FESTIVITIES AND ACCESSORIEs": "950510",
    "motorcycles": "871120",
    "bicycles": "871200",
    "paper products": "481910",
    "adp parts & accessories": "847330",
}

with st.sidebar:
    st.header("Controls")
    with st.expander("Annual Summary"):
        year = st.selectbox("Year", [2017, 2018, 2019, 2020, 2021, 2022])
        threshold = st.slider("Share (%)", 0.5, 5.0, 1.3)
    with st.expander("Trends by Country"):
        trend_type = st.selectbox("Type", ["import", "export"], key="trend_type")
        country = st.text_input("Country", "CHINA", key="trend_country")
        start_year, end_year = st.select_slider(
            "Years",
            options=list(range(2017, 2026)),
            value=(2017, 2025),
            key="trend_range"
        )
    with st.expander("Monthly Volume"):
        vol_year = st.selectbox("Year", list(range(2017, 2026)), index=8, key="vol_year")
        vol_month = st.selectbox("Month", list(range(1, 13)), index=0, key="vol_month")
        vol_type = st.selectbox("Type", ["import", "export"], key="vol_type")
    with st.expander("Commodity Tariffs"):
        selected = st.selectbox("Commodity", list(import_dict.keys()), index=1)

st.subheader("Annual aggregate import/export")
try:
    imports, import_total = get_trade_data("import", year, "HS", threshold)
    exports, export_total = get_trade_data("export", year, "HS", threshold)
    merged = pd.merge(
        imports[["PRODUCTCODE", "OBS_VALUE"]].rename(columns={"OBS_VALUE": "Import"}),
        exports[["PRODUCTCODE", "OBS_VALUE"]].rename(columns={"OBS_VALUE": "Export"}),
        on="PRODUCTCODE",
        how="outer",
    ).fillna(0)
    merged["Import"] = merged["Import"].astype(float)/1e7
    merged["Export"] = merged["Export"].astype(float)/1e7
    melted = merged.melt(id_vars="PRODUCTCODE", value_vars=["Import", "Export"], var_name="Type", value_name="Value")
    display_summary(import_total, export_total)
    
    fig, ax = plt.subplots(figsize=(12, 6))
    sns.barplot(
        data=melted,
        x="PRODUCTCODE",
        y="Value",
        hue="Type",
        ax=ax
    )
    ax.set_title(f"Import vs Export Distribution in {year}")
    ax.set_xlabel("Commodity Code")
    ax.set_ylabel("Trade Value (Billion $)")
    plt.xticks(rotation=45)
    fig.tight_layout()
    st.pyplot(fig)
except Exception as e:
    st.error(f"Error reading WITS annual trade data: {e}")

st.subheader("Import/Export trends by country over time")
trend_df = query_table(dremio_conn, get_volume_over_time(trend_type, country, start_year, end_year))
if trend_df.empty:
    st.warning(f"No {trend_type} data found for {country} between {start_year} and {end_year}.")
else:
    for col in ["total_value", "air_val", "vessel_val", "container_val"]:
        if col in trend_df.columns:
            trend_df[col] = trend_df[col].astype(float)
    fig, ax = plt.subplots(figsize=(14, 6))
    dates = pd.to_datetime(trend_df["trade_year"].astype(str) + "-" + trend_df["trade_month"].astype(str).str.zfill(2) + "-01")
    sns.lineplot(data=trend_df, x=dates, y="total_value", marker="o", ax=ax, label="Total", color="green")
    sns.lineplot(data=trend_df, x=dates, y="air_val", marker="o", ax=ax, label="Air", color="blue")
    sns.lineplot(data=trend_df, x=dates, y="vessel_val", marker="o", ax=ax, label="Vessel", color="orange")
    sns.lineplot(data=trend_df, x=dates, y="container_val", marker="o", ax=ax, label="Container", color="purple")
    ax.set_ylabel("Value (Billions USD)")
    ax.set_xlabel("Date")
    ax.set_title(f"{trend_type.title()} Trends for {country.title()} ({start_year}-{end_year})")
    ax.legend()
    fig.tight_layout()
    st.pyplot(fig)

st.subheader("Monthly trade volume by country")
vol_df = query_table(dremio_conn, get_volume_query(vol_type, vol_year, vol_month))
vol_df["iso3"] = vol_df["CTY_NAME"].apply(get_iso3)
vol_df["log_total_value"] = vol_df["total_value"].apply(lambda x: None if x <= 0 else np.log10(float(x)))
tick_values = [1e4,1e5,1e6,1e7,1e8,1e9,1e10,1e11]
tickvals = [np.log10(v) for v in tick_values]
ticktext = ["$10K", "$100K", "$1M", "$10M", "$100M", "$1B", "$10B", "$100B"]
fig = px.choropleth(
    vol_df,
    locations="iso3",
    color="log_total_value",
    hover_name="CTY_NAME",
    color_continuous_scale=px.colors.sequential.Viridis[::-1],
    title=f"Global {vol_type.title()} Value by Country in {vol_year}-{vol_month}",
    labels={"total_value": "Trade Value ($)"},
    width=1200,
    height=1200,
)
fig.update_coloraxes(colorbar_tickvals=tickvals, colorbar_ticktext=ticktext, colorbar_title="Trade Value")
fig.update_layout(geo=dict(showframe=False, showcoastlines=True))
st.plotly_chart(fig)

st.subheader("Import vs Tariff trend by Commodity from China")
code = import_dict[selected]
trade_query = f"""
    SELECT IMPORT_YEAR, IMPORT_MONTH, SUM(GEN_VAL_MO) AS TOTAL_VAL_MO
    FROM nessie.staged.staged_import_hs
    WHERE CTY_NAME='CHINA' AND I_COMMODITY='{code}' AND DIST_NAME != 'TOTAL FOR ALL DISTRICTS'
    GROUP BY IMPORT_YEAR, IMPORT_MONTH
    ORDER BY IMPORT_YEAR, IMPORT_MONTH
"""
trade_df = query_table(dremio_conn, trade_query)
trade_df["date"] = pd.to_datetime(trade_df["IMPORT_YEAR"].astype(str) + "-" + trade_df["IMPORT_MONTH"].astype(str).str.zfill(2) + "-01")
tariff_query = f"""
    SELECT date_tariff, base_mfn_rate, effective_ad_val_rate
    FROM nessie.staged.staged_tariff_timeline
    WHERE hts6='{code}'
    ORDER BY date_tariff
"""
tariff_df = query_table(dremio_conn, tariff_query)
tariff_df["date_tariff"] = pd.to_datetime(tariff_df["date_tariff"])
tariff_df = tariff_df[tariff_df["date_tariff"] >= trade_df["date"].min()]
tariff_df["percent_ad_val_rate"] = tariff_df["effective_ad_val_rate"] * 100
fig, ax1 = plt.subplots(figsize=(12, 6))
sns.lineplot(x=trade_df["date"], y=trade_df["TOTAL_VAL_MO"]/1000000, marker="o", ax=ax1, label="Import Value", color="blue")
ax1.set_ylabel("Import Value (Million USD)")
ax1.set_xlabel("Date")
ax2 = ax1.twinx()
sns.lineplot(x=tariff_df["date_tariff"], y=tariff_df["percent_ad_val_rate"], marker="o", ax=ax2, label="Tariff Rate", color="red")
ax2.set_ylabel("Tariff Rate (%)")
ax2.set_ylim(0, max(tariff_df["percent_ad_val_rate"].max(), 2))
fig.suptitle(f"Monthly Import Value and Tariff Rate for {selected.title()}")
fig.tight_layout()
st.pyplot(fig)
