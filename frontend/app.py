
import os
import sys

import pandas as pd
import streamlit as st

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), ".."))
from common import (WMO_CODES, hdfs_client, hdfs_find, 
                    hdfs_read_json_lines, json_consumer)

st.set_page_config(page_title="Météo temps réel – TP Kafka", layout="wide")
st.title("Météo : temps réel, historique et anomalies")


@st.cache_data(ttl=30)          
def load_hdfs(filename, contains=None):
    client = hdfs_client()
    rows = []
    for path in hdfs_find(client, filename):
        if contains and contains not in path:
            continue
        rows += hdfs_read_json_lines(client, path)
    return pd.DataFrame(rows)


@st.cache_data(ttl=10)
def last_kafka_messages(topic, n=200):
   
    consumer = json_consumer(topic, from_beginning=True, timeout_ms=3000)
    msgs = [m.value for m in consumer]
    consumer.close()
    return pd.DataFrame(msgs[-n:])


def load_records():
    client = hdfs_client()
    rows = []
    for path in hdfs_find(client, "records.json"):
        with client.read(path, encoding="utf-8") as f:
            rows.append(pd.read_json(f, typ="series"))
    return pd.DataFrame(rows)


tab_rt, tab_hist, tab_ano = st.tabs(["Temps réel", "Historique", "Anomalies"])


with tab_rt:
    live = last_kafka_messages("weather_transformed")
    logs = load_hdfs("alerts.json")
    if live.empty and logs.empty:
        st.info("Pas encore de données : lance les producteurs (ex 6) et Spark (ex 4).")
    else:
        if not live.empty:
            st.subheader("Dernière mesure par ville (Kafka weather_transformed)")
            last = live.sort_values("event_time").groupby("city").tail(1)
            cols = st.columns(max(1, len(last)))
            for col, (_, r) in zip(cols, last.iterrows()):
                col.metric(f"{r['city']} ({r['country']})", f"{r['temperature']} °C",
                           f"vent {r['windspeed']} m/s")
                col.caption(f"{WMO_CODES.get(r['weathercode'], r['weathercode'])} · "
                            f"vent {r['wind_alert_level']} · chaleur {r['heat_alert_level']}")
        df = logs if not logs.empty else live
        df["event_time"] = pd.to_datetime(df["event_time"])
        c1, c2 = st.columns(2)
        c1.subheader("Température (°C)")
        c1.line_chart(df.pivot_table(index="event_time", columns="city", values="temperature"))
        c2.subheader("Vent (m/s)")
        c2.line_chart(df.pivot_table(index="event_time", columns="city", values="windspeed"))
        c3, c4 = st.columns(2)
        c3.subheader("Alertes par niveau")
        c3.bar_chart(pd.DataFrame({"vent": df["wind_alert_level"].value_counts(),
                                   "chaleur": df["heat_alert_level"].value_counts()}).fillna(0))
        c4.subheader("Code météo le plus fréquent par pays")
        top = (df.groupby(["country", "weathercode"]).size().rename("nb").reset_index()
                 .sort_values("nb", ascending=False).drop_duplicates("country"))
        top["description"] = top["weathercode"].map(WMO_CODES)
        c4.dataframe(top, hide_index=True)

with tab_hist:
    rec = load_records()
    if rec.empty:
        st.info("Lance les exercices 9 à 12 pour remplir cet onglet.")
    else:
        st.subheader("Records de la décennie (ex 10)")
        st.dataframe(rec, hide_index=True)
        prof = load_hdfs("profile.json", contains="/seasonal_profile/")
        if not prof.empty:
            city = st.selectbox("Ville", sorted(prof["city"].unique()))
            p = prof[prof["city"] == city].set_index("month").sort_index()
            c1, c2, c3 = st.columns(3)
            c1.subheader("Température moyenne / mois")
            c1.line_chart(p["temp_mean"])
            c2.subheader("Vent moyen / mois")
            c2.bar_chart(p["wind_mean"])
            c3.subheader("Probabilité d'alerte / mois")
            c3.bar_chart(p["alert_probability"])
            enr = load_hdfs("profile.json", contains=f"/{city}/seasonal_profile_enriched/all_years")
            if not enr.empty:
                st.subheader("Profil enrichi (ex 12) : dispersion et quartiles")
                e = enr.set_index("month").sort_index()
                st.line_chart(e[["temp_min", "temp_q25", "temp_median", "temp_q75", "temp_max"]])
                st.dataframe(enr.drop(columns=["issues"], errors="ignore"), hide_index=True)

with tab_ano:
    an = load_hdfs("anomalies.json")
    if an.empty:
        st.info("Aucune anomalie enregistrée pour l'instant (ex 13).")
    else:
        an["event_time"] = pd.to_datetime(an["event_time"])
        c1, c2 = st.columns(2)
        c1.subheader("Nombre d'anomalies par type")
        c1.bar_chart(an["anomaly_type"].value_counts())
        c2.subheader("Par ville")
        c2.bar_chart(an.groupby(["city", "anomaly_type"]).size().unstack(fill_value=0))
        st.subheader("Observé vs attendu")
        var = st.radio("Variable", sorted(an["variable"].unique()), horizontal=True)
        sub = an[an["variable"] == var].sort_values("event_time")
        st.scatter_chart(sub, x="event_time", y="observed_value", color="city")
        st.dataframe(sub.sort_values("event_time", ascending=False), hide_index=True)
