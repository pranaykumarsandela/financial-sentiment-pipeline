import json
import logging
from datetime import datetime, timedelta, timezone

from bytewax.dataflow import Dataflow
from bytewax.connectors.kafka import KafkaSource, KafkaSink, KafkaSinkMessage
import bytewax.operators as op
import bytewax.operators.windowing as wop
from bytewax.operators.windowing import EventClock, SlidingWindower

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

from transformers import pipeline

sentiment_pipeline = pipeline("sentiment-analysis", model="ProsusAI/finbert")

def extract_payload(msg):
    try:
        val = msg.value if hasattr(msg, 'value') else msg[1]
        print(f"DEBUG PAYLOAD: {val}")
        return json.loads(val.decode("utf-8"))
    except Exception as e:
        logger.error(f"Failed to parse json: {e}")
        return None

def analyze_sentiment(event):
    if not event:
        return None
    text = event.get("text", "")
    if not text:
        return None
    
    results = sentiment_pipeline(text)
    result = results[0]
    
    event["sentiment_label"] = result["label"]
    event["sentiment_score"] = float(result["score"])
    return event

def filter_confidence(event):
    if not event:
        return False
    return event.get("sentiment_score", 0.0) > 0.8

def extract_key_and_time(event):
    ticker = event["ticker"]
    return ticker, event

def get_event_time(event):
    dt_str = event["timestamp"]
    dt = datetime.fromisoformat(dt_str)
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=timezone.utc)
    return dt

def build_accumulator():
    return {
        "ticker": None,
        "positive_count": 0,
        "negative_count": 0,
        "neutral_count": 0,
        "total_events": 0,
        "latest_score": 0.0
    }

def reduce_sentiment(acc, event):
    if acc["ticker"] is None:
        acc["ticker"] = event["ticker"]
        
    label = event["sentiment_label"]
    if label == "positive":
        acc["positive_count"] += 1
    elif label == "negative":
        acc["negative_count"] += 1
    else:
        acc["neutral_count"] += 1
        
    acc["total_events"] += 1
    acc["latest_score"] = event["sentiment_score"]
    return acc

def merge_sentiment(acc1, acc2):
    return {
        "ticker": acc1["ticker"] or acc2["ticker"],
        "positive_count": acc1["positive_count"] + acc2["positive_count"],
        "negative_count": acc1["negative_count"] + acc2["negative_count"],
        "neutral_count": acc1["neutral_count"] + acc2["neutral_count"],
        "total_events": acc1["total_events"] + acc2["total_events"],
        "latest_score": acc2["latest_score"]
    }

def format_output(stream_item):
    key, window_out = stream_item
    win_md, acc = window_out
    
    # In Bytewax 0.21, win_md might be a simple int/id or lack open_time
    acc["window_open"] = str(win_md)
    acc["window_close"] = str(win_md)
    logger.info(f"Emitting aggregated window for {key}: {acc}")
    yield KafkaSinkMessage(key.encode('utf-8'), json.dumps(acc).encode('utf-8'))

flow = Dataflow("sentiment_analysis")
stream = op.input("kafka_in", flow, KafkaSource(brokers=["localhost:19092"], topics=["market-news-v2"]))
stream = op.map("extract_payload", stream, extract_payload)
stream = op.map("analyze_sentiment", stream, analyze_sentiment)
stream = op.filter("filter_conf", stream, filter_confidence)
keyed_stream = op.map("key_event", stream, extract_key_and_time)

clock = EventClock(
    ts_getter=get_event_time,
    wait_for_system_duration=timedelta(seconds=5)
)
window = SlidingWindower(
    length=timedelta(minutes=5),
    offset=timedelta(minutes=1),
    align_to=datetime(2023, 1, 1, tzinfo=timezone.utc)
)

windowed_stream = wop.fold_window(
    "agg_sentiment", 
    keyed_stream, 
    clock, 
    window, 
    build_accumulator, 
    reduce_sentiment,
    merge_sentiment
)

output_stream = op.flat_map("format_out", windowed_stream.down, format_output)
op.output("kafka_out", output_stream, KafkaSink(brokers=["localhost:19092"], topic="processed-signals-v2"))
