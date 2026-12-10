from pathlib import Path

import pandas as pd
import streamlit as st

PREDICTIONS_DIR = Path(__file__).parent / "output" / "predictions"

st.set_page_config(page_title="Oda Doluluğu", layout="wide")
st.title("Canlı Oda Doluluğu")


@st.fragment(run_every=2)
def show_predictions():
    tables = []

    for path in PREDICTIONS_DIR.glob("part-*.csv"):
        try:
            tables.append(pd.read_csv(path))
        except pd.errors.EmptyDataError:
            continue

    if not tables:
        st.info("Spark'tan ilk tahmin bekleniyor.")
        return

    predictions = pd.concat(tables, ignore_index=True).sort_values("offset")

    if predictions.empty:
        st.info("Spark'tan ilk tahmin bekleniyor.")
        return

    latest = predictions.iloc[-1]
    status = "Dolu" if latest["occupancy_prediction"] == 1 else "Boş"

    left, middle, right = st.columns(3)
    left.metric("Son tahmin", status)
    middle.metric("Dolu olasılığı", f"{latest['occupied_probability']:.1%}")
    right.metric("İşlenen ölçüm", len(predictions))

    st.subheader("Son 60 ölçümde dolu olasılığı")
    chart = predictions.tail(60).copy()
    chart["Dolu olasılığı (%)"] = chart["occupied_probability"] * 100
    st.line_chart(chart, x="offset", y="Dolu olasılığı (%)")

    st.subheader("Son tahminler")
    st.dataframe(predictions.tail(10).iloc[::-1], hide_index=True)


show_predictions()