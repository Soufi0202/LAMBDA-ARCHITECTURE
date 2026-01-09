import streamlit as st
import pandas as pd
import plotly.express as px
import plotly.graph_objects as go
from datetime import datetime, timedelta
import json
from kafka import KafkaConsumer
from collections import deque
import time

# Page configuration
st.set_page_config(
    page_title="Lambda Architecture - Real-Time Sentiment Analysis",
    page_icon="🚀",
    layout="wide",
    initial_sidebar_state="expanded"
)

# Custom CSS for professional look
st.markdown("""
<style>
    .main-header {
        font-size: 3rem;
        font-weight: bold;
        background: linear-gradient(90deg, #667eea 0%, #764ba2 100%);
        -webkit-background-clip: text;
        -webkit-text-fill-color: transparent;
        margin-bottom: 0;
    }
    .gradient-title {
        font-size: 3.5rem;
        margin: 0;
        font-weight: bold;
        color: #667eea;
    }
    .sub-header {
        color: #666;
        font-size: 1.2rem;
        margin-top: -10px;
        margin-bottom: 30px;
    }
    .project-banner {
        background: linear-gradient(135deg, #667eea 0%, #764ba2 100%);
        color: white;
        padding: 15px 30px;
        border-radius: 10px;
        margin-bottom: 20px;
        box-shadow: 0 4px 6px rgba(0,0,0,0.1);
    }
    .metric-card {
        background: linear-gradient(135deg, #667eea 0%, #764ba2 100%);
        padding: 20px;
        border-radius: 10px;
        color: white;
        box-shadow: 0 4px 6px rgba(0,0,0,0.1);
    }
    .metric-value {
        font-size: 2.5rem;
        font-weight: bold;
    }
    .metric-label {
        font-size: 0.9rem;
        opacity: 0.9;
    }
    .stTabs [data-baseweb="tab-list"] {
        gap: 24px;
    }
    .stTabs [data-baseweb="tab"] {
        height: 50px;
        padding: 0 24px;
    }
    .success-metric {
        background: linear-gradient(135deg, #11998e 0%, #38ef7d 100%);
    }
    .warning-metric {
        background: linear-gradient(135deg, #f093fb 0%, #f5576c 100%);
    }
    .info-metric {
        background: linear-gradient(135deg, #4facfe 0%, #00f2fe 100%);
    }
</style>
""", unsafe_allow_html=True)

# Project Banner
st.markdown("""
<div class="project-banner">
    <h3 style="margin: 0; font-size: 1.3rem;">📚 Big Data Project</h3>
    <p style="margin: 5px 0 0 0; font-size: 0.95rem; opacity: 0.95;">Lambda Architecture Implementation | Real-Time Stream Processing </p>
</div>
""", unsafe_allow_html=True)

# Initialize session state
if 'predictions' not in st.session_state:
    st.session_state.predictions = deque(maxlen=1000)
    st.session_state.sentiment_counts = {'positive': 0, 'negative': 0, 'neutral': 0}
    st.session_state.source_counts = {'youtube': 0, 'nyt': 0}
    st.session_state.total_processed = 0
    st.session_state.start_time = datetime.now()
    st.session_state.hourly_data = []
    st.session_state.processing_times = []

# Kafka configuration
KAFKA_BOOTSTRAP_SERVERS = 'kafka:9092'
TOPICS = ['youtube-data', 'nyt-data']

def simple_sentiment_analysis(text):
    """Simple rule-based sentiment analysis"""
    text = text.lower()
    positive_words = ['good', 'great', 'excellent', 'amazing', 'wonderful', 'fantastic', 
                     'breakthrough', 'success', 'innovation', 'growth', 'profit', 'surge',
                     'win', 'best', 'improved', 'positive', 'gains', 'up']
    negative_words = ['bad', 'terrible', 'awful', 'crisis', 'concern', 'fail', 'threat',
                     'risk', 'decline', 'loss', 'crash', 'worse', 'negative', 'down',
                     'problem', 'issue', 'warning', 'fear']
    
    pos_count = sum(1 for word in positive_words if word in text)
    neg_count = sum(1 for word in negative_words if word in text)
    
    if pos_count > neg_count:
        sentiment = 'positive'
        confidence = min(0.6 + (pos_count * 0.1), 0.95)
    elif neg_count > pos_count:
        sentiment = 'negative'
        confidence = min(0.6 + (neg_count * 0.1), 0.95)
    else:
        sentiment = 'neutral'
        confidence = 0.5
    
    return sentiment, confidence

def fetch_kafka_data():
    """Fetch data from Kafka topics"""
    try:
        consumer = KafkaConsumer(
            *TOPICS,
            bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
            auto_offset_reset='latest',
            enable_auto_commit=True,
            group_id='streamlit-dashboard',
            value_deserializer=lambda x: json.loads(x.decode('utf-8')),
            consumer_timeout_ms=1000
        )
        
        messages_processed = 0
        for message in consumer:
            process_message(message)
            messages_processed += 1
            if messages_processed >= 50:
                break
        
        consumer.close()
        return messages_processed
    except Exception as e:
        st.sidebar.error(f"Kafka connection error: {str(e)}")
        return 0

def process_message(message):
    """Process a single Kafka message"""
    try:
        data = message.value
        source = 'youtube' if message.topic == 'youtube-data' else 'nyt'
        
        if source == 'youtube':
            items = data.get('items', [])
            for item in items[:5]:
                video_id = item.get('id', {}).get('videoId', 'unknown')
                title = item.get('snippet', {}).get('title', 'No title')
                channel = item.get('snippet', {}).get('channelTitle', 'Unknown')
                
                sentiment, confidence = simple_sentiment_analysis(title)
                
                prediction = {
                    'id': video_id,
                    'title': title,
                    'source': source,
                    'channel': channel,
                    'sentiment': sentiment,
                    'confidence': round(confidence, 2),
                    'timestamp': datetime.now()
                }
                
                st.session_state.predictions.append(prediction)
                st.session_state.sentiment_counts[sentiment] += 1
                st.session_state.source_counts[source] += 1
                st.session_state.total_processed += 1
        
        else:  # NYT
            title = data.get('title', data.get('headline', {}).get('main', 'No title'))
            section = data.get('section', 'General')
            
            sentiment, confidence = simple_sentiment_analysis(title)
            
            prediction = {
                'id': data.get('uri', 'unknown'),
                'title': title,
                'source': source,
                'channel': section,
                'sentiment': sentiment,
                'confidence': round(confidence, 2),
                'timestamp': datetime.now()
            }
            
            st.session_state.predictions.append(prediction)
            st.session_state.sentiment_counts[sentiment] += 1
            st.session_state.source_counts[source] += 1
            st.session_state.total_processed += 1
            
    except Exception as e:
        pass

# Sidebar
with st.sidebar:
    st.markdown("## ⚙️ Controls")
    
    auto_refresh = st.checkbox("🔄 Auto-refresh", value=True)
    refresh_interval = st.slider("Refresh interval (sec)", 2, 30, 5)
    
    st.markdown("---")
    
    # System status
    st.markdown("### 📡 System Status")
    uptime = datetime.now() - st.session_state.start_time
    hours = uptime.total_seconds() // 3600
    minutes = (uptime.total_seconds() % 3600) // 60
    
    st.metric("Uptime", f"{int(hours)}h {int(minutes)}m")
    st.metric("Total Processed", f"{st.session_state.total_processed:,}")
    
    if st.session_state.total_processed > 0:
        avg_per_min = st.session_state.total_processed / (uptime.total_seconds() / 60)
        st.metric("Avg Rate", f"{avg_per_min:.1f}/min")
    
    st.markdown("---")
    
    if st.button("🔄 Manual Refresh"):
        fetch_kafka_data()
        st.rerun()
    
    if st.button("🗑️ Clear Data"):
        st.session_state.predictions.clear()
        st.session_state.sentiment_counts = {'positive': 0, 'negative': 0, 'neutral': 0}
        st.session_state.source_counts = {'youtube': 0, 'nyt': 0}
        st.session_state.total_processed = 0
        st.rerun()

# Header Section
col1, col2, col3 = st.columns([1, 3, 1])

with col2:
    st.markdown("""
    <div style="text-align: center; padding: 20px 0;">
        <h1 class="gradient-title">🚀 Lambda Architecture</h1>
        <h2 style="font-size: 2rem; margin: 10px 0; color: #333;">
            Real-Time Sentiment Analysis Dashboard
        </h2>

    </div>
    """, unsafe_allow_html=True)

st.markdown("<hr style='margin: 30px 0; border: 1px solid #e0e0e0;'>", unsafe_allow_html=True)

# Create tabs
tab1, tab2, tab3, tab4 = st.tabs(["📊 Overview", "📈 Analytics", "⏱️ Trends", "⚙️ System"])

with tab1:
    # Key Metrics Row
    col1, col2, col3, col4 = st.columns(4)
    
    with col1:
        st.markdown("""
        <div class="metric-card">
            <div class="metric-label">Total Messages</div>
            <div class="metric-value">{:,}</div>
        </div>
        """.format(st.session_state.total_processed), unsafe_allow_html=True)
    
    with col2:
        positive_pct = (st.session_state.sentiment_counts['positive'] / max(st.session_state.total_processed, 1)) * 100
        st.markdown("""
        <div class="metric-card success-metric">
            <div class="metric-label">😊 Positive</div>
            <div class="metric-value">{:.1f}%</div>
        </div>
        """.format(positive_pct), unsafe_allow_html=True)
    
    with col3:
        negative_pct = (st.session_state.sentiment_counts['negative'] / max(st.session_state.total_processed, 1)) * 100
        st.markdown("""
        <div class="metric-card warning-metric">
            <div class="metric-label">😞 Negative</div>
            <div class="metric-value">{:.1f}%</div>
        </div>
        """.format(negative_pct), unsafe_allow_html=True)
    
    with col4:
        neutral_pct = (st.session_state.sentiment_counts['neutral'] / max(st.session_state.total_processed, 1)) * 100
        st.markdown("""
        <div class="metric-card info-metric">
            <div class="metric-label">😐 Neutral</div>
            <div class="metric-value">{:.1f}%</div>
        </div>
        """.format(neutral_pct), unsafe_allow_html=True)
    
    st.markdown("---")
    
    # Charts Row
    col1, col2 = st.columns(2)
    
    with col1:
        st.markdown("### 🎯 Sentiment Distribution")
        if st.session_state.total_processed > 0:
            fig = go.Figure(data=[go.Pie(
                labels=['Positive', 'Negative', 'Neutral'],
                values=[
                    st.session_state.sentiment_counts['positive'],
                    st.session_state.sentiment_counts['negative'],
                    st.session_state.sentiment_counts['neutral']
                ],
                hole=0.4,
                marker=dict(colors=['#38ef7d', '#f5576c', '#00f2fe']),
                textinfo='label+percent',
                textfont_size=14
            )])
            fig.update_layout(
                showlegend=False,
                height=350,
                margin=dict(t=0, b=0, l=0, r=0)
            )
            st.plotly_chart(fig, use_container_width=True)
        else:
            st.info("Waiting for data...")
    
    with col2:
        st.markdown("### 📡 Data Sources")
        if st.session_state.total_processed > 0:
            fig = go.Figure(data=[go.Bar(
                x=['YouTube', 'NYT'],
                y=[st.session_state.source_counts['youtube'], st.session_state.source_counts['nyt']],
                marker=dict(color=['#FF0000', '#000000']),
                text=[st.session_state.source_counts['youtube'], st.session_state.source_counts['nyt']],
                textposition='auto',
            )])
            fig.update_layout(
                showlegend=False,
                height=350,
                yaxis_title="Messages",
                margin=dict(t=0, b=0, l=0, r=40)
            )
            st.plotly_chart(fig, use_container_width=True)
        else:
            st.info("Waiting for data...")
    
    # Recent Predictions
    st.markdown("---")
    st.markdown("### 📝 Recent Predictions")
    
    if len(st.session_state.predictions) > 0:
        recent = list(st.session_state.predictions)[-15:]
        recent.reverse()
        
        for pred in recent:
            emoji = "😊" if pred['sentiment'] == 'positive' else ("😞" if pred['sentiment'] == 'negative' else "😐")
            color = "#d4edda" if pred['sentiment'] == 'positive' else ("#f8d7da" if pred['sentiment'] == 'negative' else "#d1ecf1")
            
            st.markdown(f"""
            <div style="background: {color}; padding: 15px; border-radius: 10px; margin-bottom: 10px; border-left: 4px solid {'#28a745' if pred['sentiment'] == 'positive' else ('#dc3545' if pred['sentiment'] == 'negative' else '#17a2b8')}">
                <strong>{emoji} {pred['title'][:100]}...</strong><br>
                <small>
                    📺 {pred['channel']} | 
                    📊 {pred['sentiment'].upper()} ({pred['confidence']:.2f}) | 
                    🕐 {pred['timestamp'].strftime('%H:%M:%S')} |
                    🏷️ {pred['source'].upper()}
                </small>
            </div>
            """, unsafe_allow_html=True)
    else:
        st.info("⏳ Waiting for predictions...")

with tab2:
    st.markdown("## 📈 Detailed Analytics")
    
    if len(st.session_state.predictions) > 0:
        df = pd.DataFrame(list(st.session_state.predictions))
        
        col1, col2 = st.columns(2)
        
        with col1:
            st.markdown("### Confidence Distribution")
            fig = px.histogram(
                df, 
                x='confidence', 
                nbins=20,
                color='sentiment',
                color_discrete_map={'positive': '#38ef7d', 'negative': '#f5576c', 'neutral': '#00f2fe'}
            )
            fig.update_layout(height=400)
            st.plotly_chart(fig, use_container_width=True)
        
        with col2:
            st.markdown("### Sentiment by Source")
            source_sentiment = df.groupby(['source', 'sentiment']).size().reset_index(name='count')
            fig = px.bar(
                source_sentiment,
                x='source',
                y='count',
                color='sentiment',
                barmode='group',
                color_discrete_map={'positive': '#38ef7d', 'negative': '#f5576c', 'neutral': '#00f2fe'}
            )
            fig.update_layout(height=400)
            st.plotly_chart(fig, use_container_width=True)
        
        # Data table
        st.markdown("### 📊 Data Table")
        display_df = df[['timestamp', 'title', 'source', 'sentiment', 'confidence']].copy()
        display_df['timestamp'] = display_df['timestamp'].dt.strftime('%Y-%m-%d %H:%M:%S')
        st.dataframe(display_df, use_container_width=True, height=400)
        
    else:
        st.info("Waiting for data to display analytics...")

with tab3:
    st.markdown("## ⏱️ Temporal Trends")
    
    if len(st.session_state.predictions) >= 10:
        df = pd.DataFrame(list(st.session_state.predictions))
        df['sentiment_numeric'] = df['sentiment'].map({'positive': 1, 'negative': -1, 'neutral': 0})
        
        # Trend over time
        st.markdown("### 📈 Sentiment Trend")
        fig = px.line(
            df.tail(100),
            x='timestamp',
            y='sentiment_numeric',
            color='source',
            markers=True
        )
        fig.update_layout(
            yaxis_title="Sentiment Score",
            yaxis=dict(tickvals=[-1, 0, 1], ticktext=['Negative', 'Neutral', 'Positive']),
            height=400
        )
        st.plotly_chart(fig, use_container_width=True)
        
        # Sentiment over time (categorical)
        st.markdown("### 🕐 Sentiment Timeline")
        fig = px.scatter(
            df.tail(100),
            x='timestamp',
            y='sentiment',
            color='sentiment',
            size='confidence',
            hover_data=['title', 'source'],
            color_discrete_map={'positive': '#38ef7d', 'negative': '#f5576c', 'neutral': '#00f2fe'}
        )
        fig.update_layout(height=400)
        st.plotly_chart(fig, use_container_width=True)
        
    else:
        st.info("Need at least 10 predictions to show trends...")

with tab4:
    st.markdown("## ⚙️ System Performance")
    
    col1, col2, col3 = st.columns(3)
    
    with col1:
        st.metric(
            "Messages Processed",
            f"{st.session_state.total_processed:,}",
            delta=f"+{len(st.session_state.predictions)} in buffer"
        )
    
    with col2:
        if st.session_state.total_processed > 0:
            uptime_seconds = (datetime.now() - st.session_state.start_time).total_seconds()
            rate = st.session_state.total_processed / uptime_seconds
            st.metric(
                "Processing Rate",
                f"{rate:.2f} msg/sec",
                delta="Real-time"
            )
        else:
            st.metric("Processing Rate", "0 msg/sec")
    
    with col3:
        buffer_usage = (len(st.session_state.predictions) / 1000) * 100
        st.metric(
            "Buffer Usage",
            f"{buffer_usage:.1f}%",
            delta=f"{len(st.session_state.predictions)}/1000"
        )
    
    st.markdown("---")
    
    # System info
    col1, col2 = st.columns(2)
    
    with col1:
        st.markdown("### 🔧 Configuration")
        st.code(f"""
Kafka Servers: {KAFKA_BOOTSTRAP_SERVERS}
Topics: {', '.join(TOPICS)}
Refresh Rate: {refresh_interval}s
Buffer Size: 1000 messages
Auto-refresh: {'Enabled' if auto_refresh else 'Disabled'}
        """)
    
    with col2:
        st.markdown("### 📊 Statistics")
        if st.session_state.total_processed > 0:
            pos_pct = (st.session_state.sentiment_counts['positive'] / st.session_state.total_processed) * 100
            neg_pct = (st.session_state.sentiment_counts['negative'] / st.session_state.total_processed) * 100
            neu_pct = (st.session_state.sentiment_counts['neutral'] / st.session_state.total_processed) * 100
            
            st.code(f"""
Positive: {st.session_state.sentiment_counts['positive']:,} ({pos_pct:.1f}%)
Negative: {st.session_state.sentiment_counts['negative']:,} ({neg_pct:.1f}%)
Neutral: {st.session_state.sentiment_counts['neutral']:,} ({neu_pct:.1f}%)

YouTube: {st.session_state.source_counts['youtube']:,}
NYT: {st.session_state.source_counts['nyt']:,}
            """)

# Auto-refresh
if auto_refresh:
    time.sleep(refresh_interval)
    fetch_kafka_data()
    st.rerun()