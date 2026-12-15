
import os

import matplotlib
matplotlib.use("Agg")            
import matplotlib.pyplot as plt
import pandas as pd

from common import WMO_CODES, hdfs_client, hdfs_find, hdfs_read_json_lines

OUT_DIR = os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "figures")


def load_logs():
    
    client = hdfs_client()
    rows = []
    for path in hdfs_find(client, "alerts.json"):
        rows += hdfs_read_json_lines(client, path)
    df = pd.DataFrame(rows)
    if df.empty:
        raise SystemExit("Aucune donnée dans HDFS : lance d'abord les exercices 4, 6 et 7.")
    df["event_time"] = pd.to_datetime(df["event_time"])
    return df.sort_values("event_time")


def plot_lines(df, column, ylabel, title, filename):
    fig, ax = plt.subplots(figsize=(10, 4))

    series = df.groupby(["city", "event_time"])[column].mean()
    for city in series.index.get_level_values("city").unique():
        s = series.loc[city]
        ax.plot(s.index, s.values, marker="o", markersize=3, label=city)
    ax.set_title(title)
    ax.set_xlabel("Heure (UTC)")
    ax.set_ylabel(ylabel)
    ax.legend()
    ax.grid(alpha=0.3)
    fig.autofmt_xdate()
    fig.tight_layout()
    fig.savefig(os.path.join(OUT_DIR, filename), dpi=110)
    plt.close(fig)


def alert_counts(df):
    
    counts = pd.DataFrame({
        "vent": df["wind_alert_level"].value_counts(),
        "chaleur": df["heat_alert_level"].value_counts(),
    }).reindex(["level_0", "level_1", "level_2"]).fillna(0).astype(int)
    return counts


def most_frequent_code(df):
   
    res = (df.groupby(["country", "weathercode"]).size().rename("nb").reset_index()
             .sort_values(["country", "nb"], ascending=[True, False])
             .drop_duplicates("country"))
    res["description"] = res["weathercode"].map(WMO_CODES)
    return res


def main():
    os.makedirs(OUT_DIR, exist_ok=True)
    df = load_logs()
    print(f"{len(df)} mesures lues dans HDFS, villes : {sorted(df['city'].unique())}")

    plot_lines(df, "temperature", "°C", "Évolution de la température", "ex08_temperature.png")
    plot_lines(df, "windspeed", "m/s", "Évolution de la vitesse du vent", "ex08_vent.png")

    counts = alert_counts(df)
    print("\nNombre de mesures par niveau d'alerte :\n", counts)
    ax = counts.plot.bar(figsize=(7, 4), rot=0, color=["#4C78A8", "#E45756"])
    ax.set_title("Alertes vent et chaleur par niveau")
    ax.set_ylabel("Nombre de mesures")
    plt.tight_layout()
    plt.savefig(os.path.join(OUT_DIR, "ex08_alertes.png"), dpi=110)
    plt.close()

    codes = most_frequent_code(df)
    print("\nCode météo le plus fréquent par pays :\n", codes.to_string(index=False))
    fig, ax = plt.subplots(figsize=(7, 0.6 + 0.5 * len(codes)))
    ax.barh(codes["country"], codes["nb"], color="#72B7B2")
    for y, (n, d, c) in enumerate(zip(codes["nb"], codes["description"], codes["weathercode"])):
        ax.text(n, y, f"  code {c} – {d}", va="center")
    ax.set_title("Code météo le plus fréquent par pays")
    ax.set_xlabel("Nombre de mesures")
    ax.set_xlim(0, codes["nb"].max() * 1.8)
    fig.tight_layout()
    fig.savefig(os.path.join(OUT_DIR, "ex08_code_meteo.png"), dpi=110)
    plt.close(fig)
    print(f"\nGraphiques enregistrés dans {os.path.abspath(OUT_DIR)}")


if __name__ == "__main__":
    main()
