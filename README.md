# Digital Footprint Profiler & Smart Content Advisor

An AI-powered analytics application that collects social-media content, streams it through a data pipeline and presents sentiment, trend, engagement and content insights through an interactive dashboard.

## Overview

The system collects public content from X, Reddit and Instagram, sends records through Apache Kafka, stores processed data in MongoDB and uses Google Gemini to analyse content and generate recommendations. Results are explored through a Streamlit dashboard.

## Key features

- Automated social-media data collection with Selenium
- Streaming ingestion with Apache Kafka producers and consumers
- Structured and unstructured data storage in MongoDB
- LLM-assisted sentiment, trend and engagement analysis
- Content recommendations based on analysed activity
- Interactive Streamlit visualisations
- Docker-based setup for supporting services

## Architecture

```text
X / Reddit / Instagram
          ↓
Selenium collectors
          ↓
Kafka producers
          ↓
Kafka topic
          ↓
Kafka consumer
          ↓
MongoDB
          ↓
Gemini-based analysis
          ↓
Streamlit dashboard
```

## Tech stack

| Area | Technology |
| --- | --- |
| Language | Python |
| Data collection | Selenium |
| Streaming | Apache Kafka |
| Database | MongoDB |
| AI analysis | Google Gemini |
| Dashboard | Streamlit, Plotly |
| Deployment support | Docker |

## Dashboard

The dashboard includes views for:

- Overview and activity patterns
- User activity analysis
- Sentiment analysis
- Smart content recommendations

Screenshots are available in the [`Results`](Results/) folder.

## Getting started

### Prerequisites

- Python 3.10 or later
- Docker and Docker Compose
- A Google Gemini API key

### Installation

```bash
git clone https://github.com/Kalpesh47d/Digital-Footprint-Profiler-and-Smart-Content-Advisor.git
cd Digital-Footprint-Profiler-and-Smart-Content-Advisor
pip install -r requirements.txt
```

Create a `.env` file in the project root:

```env
GEMINI_API_KEY=your_gemini_api_key_here
KAFKA_BOOTSTRAP_SERVERS=localhost:9092
KAFKA_TOPIC=social_media_stream
MONGODB_URI=mongodb://localhost:27017
MONGODB_DATABASE=digital_footprint_db
```

Never commit a real API key or your `.env` file to GitHub.

### Start supporting services

```bash
docker compose up -d
```

### Run the dashboard

```bash
streamlit run analysis.py
```

## My contribution

<!-- Add only verified details before publishing: which collectors, pipeline components, analysis features or dashboard pages Kalpesh personally built. -->

## Results and scale

<!-- Add verified figures before publishing, such as records processed, platforms covered, dashboard views or example insights. Do not publish estimates as measured results. -->

## Limitations and responsible use

- Social-media collection must comply with each platform's terms, applicable law and privacy expectations.
- Scrapers can break when platform layouts or access rules change.
- LLM-generated insights should be reviewed rather than treated as verified facts.
- Sentiment and engagement analysis can reflect sampling and model bias.

## Future improvements

- Add automated tests for collectors, consumers and analysis functions
- Add data-quality checks and deduplication metrics
- Add scheduled collection and monitoring
- Add an architecture diagram and sample dataset
- Add exportable insight reports
