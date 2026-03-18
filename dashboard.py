import streamlit as st
import json
import pandas as pd
from kafka import KafkaConsumer
import time

st.set_page_config(page_title="Real-Time Sentiment Dashboard", layout="wide")
st.title("📈 Real-Time Financial Sentiment Signals")

# Initialize state
if 'data' not in st.session_state:
    st.session_state['data'] = []

@st.cache_resource
def get_kafka_consumer():
    return KafkaConsumer(
        "processed-signals-v2",
        bootstrap_servers=["localhost:19092"],
        auto_offset_reset='earliest',
        enable_auto_commit=True,
        value_deserializer=lambda x: json.loads(x.decode('utf-8')) if x else None,
        consumer_timeout_ms=500  # Non-blocking poll
    )

consumer = get_kafka_consumer()

# Placeholders
metrics_placeholder = st.container()
chart_placeholder = st.container()
table_placeholder = st.container()

# Fetch latest messages
msg_pack = consumer.poll(timeout_ms=500)
for tp, messages in msg_pack.items():
    for message in messages:
        if getattr(message, 'value', None):
            st.session_state['data'].append(message.value)

if st.session_state['data']:
    df = pd.DataFrame(st.session_state['data'])
    
    # Generate Buy, Sell, Hold signal
    def get_signal(row):
        if row.get('positive_count', 0) > row.get('negative_count', 0):
            return 'BUY'
        elif row.get('negative_count', 0) > row.get('positive_count', 0):
            return 'SELL'
        else:
            return 'HOLD'
            
    df['signal'] = df.apply(get_signal, axis=1)
    
    # Get the latest row per ticker
    latest_df = df.sort_values("window_close").groupby("ticker").tail(1)
    
    # Calculate most volatile (highest sum of positive and negative, meaning highly debated)
    latest_df['volatility'] = latest_df['positive_count'] + latest_df['negative_count']
    most_volatile = latest_df.loc[latest_df['volatility'].idxmax()] if not latest_df.empty and latest_df['volatility'].max() > 0 else None
    
    with metrics_placeholder:
        st.subheader("Latest Sentiment Metrics")
        
        # Add the Most Volatile metric
        if most_volatile is not None:
            st.metric(
                label="🔥 Most Volatile Sentiment",
                value=most_volatile['ticker'],
                delta=f"{most_volatile['positive_count']} Pos / {most_volatile['negative_count']} Neg",
                delta_color="off"
            )
            st.divider()
            
        cols = st.columns(len(latest_df) if len(latest_df) > 0 else 1)
        for i, (idx, row) in enumerate(latest_df.iterrows()):
            col_idx = i % len(cols)
            with cols[col_idx]:
                st.metric(
                    label=f"{row['ticker']} Confidence (Latest)", 
                    value=f"{row['latest_score']:.2f}",
                    delta=f"{row['positive_count']} Pos / {row['negative_count']} Neg",
                    delta_color="normal" if row['latest_score'] >= 0.8 else "off"
                )

    with chart_placeholder:
        st.subheader("Sentiment Confidence Trend")
        if 'window_close' in df.columns:
            # Pivot to get tickers as columns
            chart_data = df.pivot_table(index='window_close', columns='ticker', values='latest_score')
            chart_data = chart_data.ffill()
            st.line_chart(chart_data)

    with table_placeholder:
        st.subheader("Processed Signals Stream")
        # Display the most recent 50 rows, putting signal first
        display_df = df.tail(50).copy()
        
        # Reorder columns to make signal prominent
        cols = display_df.columns.tolist()
        if 'signal' in cols:
            cols.insert(0, cols.pop(cols.index('signal')))
            display_df = display_df[cols]
            
        st.dataframe(display_df, use_container_width=True)

else:
    st.info("Waiting for stream data. Please ensure Redpanda, Bytewax dataflow, and Producer are running.")

st.divider()
if st.button("🔄 Refresh Stream"):
    # Streamlit natively handles reruns triggered by button clicks.
    pass
