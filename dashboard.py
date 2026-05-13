import streamlit as st
import pandas as pd
import numpy as np
import time

st.set_page_config(page_title="Real-time Movie Ratings", layout="wide")
st.title("🎬 Real-time Movie Rating Tracking Dashboard")

# Giả lập đọc dữ liệu liên tục từ output của Spark
placeholder = st.empty()

# Vòng lặp cập nhật UI liên tục
while True:
    # Trong thực tế: pd.read_sql() từ bảng mà Spark đẩy vào
    # Dưới đây là dữ liệu giả lập để minh họa UI
    mock_data = pd.DataFrame({
        'Movie ID': [1, 2, 3, 4, 5],
        'Avg Rating': np.random.uniform(3.0, 5.0, 5),
        'Total Ratings': np.random.randint(100, 1000, 5)
    })

    with placeholder.container():
        col1, col2 = st.columns(2)

        with col1:
            st.subheader("Latest Aggregated Ratings")
            st.dataframe(mock_data)

        with col2:
            st.subheader("Average Rating Trend")
            st.line_chart(mock_data.set_index('Movie ID')['Avg Rating'])

        st.write(f"Last updated: {time.strftime('%Y-%m-%d %H:%M:%S')}")

    time.sleep(3)  # Cập nhật UI mỗi 3 giây