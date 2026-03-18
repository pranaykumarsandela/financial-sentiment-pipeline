from dataflow import analyze_sentiment

def test_analyze_sentiment_earnings_beat():
    event = {
        "ticker": "AAPL",
        "timestamp": "2023-10-01T12:00:00Z",
        "text": "Earnings beat estimates for the quarter.",
        "sentiment_label": None,
        "sentiment_score": 0.0
    }
    
    result = analyze_sentiment(event)
    
    assert result is not None
    assert result["sentiment_label"] == "positive"
    # FinBERT should score this very high for positive sentiment
    assert result["sentiment_score"] > 0.8
