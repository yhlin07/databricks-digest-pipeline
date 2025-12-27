# Databricks Digest Pipeline

> **Automated Documentation Digest: RSS → Delta Lake → AI Summary → Notion**

A complete end-to-end data pipeline that fetches Databricks documentation updates, stores them in Delta Lake, generates AI summaries with Claude, and publishes to Notion.

---

## 🎯 Project Overview

### Problem Statement

Keeping up with Databricks documentation updates is time-consuming. New features, API changes, and best practices are published daily, but manually checking and summarizing them is inefficient.

### Solution

Built an automated pipeline that:
1. **Fetches** RSS feed from Databricks docs
2. **Converts** HTML to Markdown for clean storage
3. **Stores** in Delta Lake with deduplication
4. **Summarizes** using Claude API (one call for all articles)
5. **Publishes** formatted digest to Notion

### Results

✅ **Zero manual effort** - fully automated daily digest
✅ **Cost-efficient** - single Claude API call for all articles
✅ **Searchable archive** - all articles stored in Delta Lake
✅ **Formatted output** - ready-to-read Notion page with summaries

---

## 🏗️ Architecture

### Pipeline Flow

```mermaid
flowchart LR
    A[RSS Feed<br/>docs.databricks.com] --> B[html2text<br/>Convert to Markdown]
    B --> C[Delta Lake<br/>Store Articles]
    C --> D[Claude API<br/>Generate Summary]
    D --> E[Notion API<br/>Publish Digest]

    style A fill:#ff6b6b,color:#fff
    style C fill:#ffd700,color:#000
    style D fill:#d4a574,color:#000
    style E fill:#4285f4,color:#fff
```

### System Components

```
┌─────────────────────────────────────────────────────────────────┐
│                    DATABRICKS DIGEST PIPELINE                    │
├─────────────────────────────────────────────────────────────────┤
│                                                                 │
│  INGEST              STORE               ENRICH       OUTPUT    │
│  ┌──────┐          ┌──────────┐        ┌───────┐    ┌───────┐  │
│  │ RSS  │──html2──▶│  Delta   │──batch─▶│Claude │───▶│Notion │  │
│  │ Feed │  text    │  Table   │  prompt │  API  │    │ Page  │  │
│  └──────┘          └──────────┘        └───────┘    └───────┘  │
│                         │                                       │
│                    Deduplication                                │
│                    (check existing IDs)                         │
│                                                                 │
└─────────────────────────────────────────────────────────────────┘
```

### Data Flow

| Stage | Technology | Purpose |
|-------|------------|---------|
| **Ingest** | feedparser + html2text | Fetch RSS, convert HTML to Markdown |
| **Store** | Delta Lake | Append new articles, skip duplicates |
| **Enrich** | Claude API | Generate summaries for all articles |
| **Output** | Notion API | Create formatted digest page |

---

## 📊 Implementation

### Tech Stack

- **Platform:** Databricks (Spark + Delta Lake)
- **Ingestion:** feedparser, html2text, requests
- **Storage:** Delta Lake with deduplication
- **AI:** Claude API (Anthropic)
- **Output:** Notion API
- **Secrets:** Databricks Secrets Manager

### Pipeline Code Structure

```python
# Main entry point
def main():
    # Step 1: Setup database (catalog, schema, table)
    setup_database()

    # Step 2: Fetch RSS feed
    articles = fetch_rss_articles(url, days=7)

    # Step 3: Filter already processed (deduplication)
    new_articles = [a for a in articles if a.id not in processed_ids]

    # Step 4: Convert HTML → Markdown, save to Delta
    processed = process_and_save_articles(new_articles)

    # Step 5: Generate AI summaries (ONE call for all)
    summaries = generate_digest_summary(processed)

    # Step 6: Publish to Notion
    create_notion_digest(processed, summaries)
```

### Delta Table Schema

```sql
CREATE TABLE main.databricks_digest.articles_v2 (
    id STRING,                    -- MD5 hash of URL
    title STRING,
    link STRING,
    pub_date TIMESTAMP,
    categories ARRAY<STRING>,
    description STRING,
    markdown_content STRING,      -- Full article in Markdown
    processed_at TIMESTAMP
) USING DELTA
```

### AI Summary Prompt

The pipeline generates structured summaries with:
- **Core Concept:** One-sentence takeaway
- **ASCII Diagram:** Visual representation
- **Feynman Explanation:** "Explain like I'm 5"

```json
{
  "title": "Article Title",
  "core_concept": "The most important takeaway",
  "ascii_diagram": "+--[ Component ]--+",
  "feynman_summary": "It's like..."
}
```

---

## 🔍 Key Features

### 1. Deduplication

Articles are tracked by MD5 hash of URL. Before processing:
```python
processed_ids = get_processed_ids()  # Query Delta table
new_articles = [a for a in articles if a.id not in processed_ids]
```

### 2. Cost-Efficient AI

Instead of calling Claude for each article separately:
```
❌ 10 articles × 1 API call = 10 calls
✅ 10 articles × 1 batch prompt = 1 call
```

Batch processing reduces API costs by 90%+.

### 3. Secrets Management

API keys stored securely in Databricks Secrets:
```python
api_key = dbutils.secrets.get(scope="digest-secrets", key="anthropic-api-key")
```

### 4. Structured Notion Output

Each article appears in Notion with:
- Heading (article title)
- Categories as tags
- Link to original
- Callout box for core concept
- Code block for ASCII diagram
- Quote block for Feynman explanation

---

## 💡 Technical Learnings

### 1. Delta Lake for Incremental Processing

**Pattern:** Append-only with deduplication

```python
# Check existing IDs before processing
existing = spark.sql("SELECT id FROM articles")
new = [a for a in articles if a.id not in existing]

# Append only new records
df.write.format("delta").mode("append").saveAsTable("articles")
```

**Benefit:** No duplicates, full history preserved.

### 2. Batch vs Individual API Calls

| Approach | Calls | Cost | Latency |
|----------|-------|------|---------|
| Individual | N | High | Slow (N × latency) |
| Batch | 1 | Low | Fast (1 × latency) |

**Lesson:** Batch when possible, especially for AI APIs.

### 3. External Integrations from Databricks

| Integration | Method | Notes |
|-------------|--------|-------|
| RSS Feed | feedparser | Standard Python library |
| Claude API | anthropic SDK | API key from Secrets |
| Notion API | requests | REST API with auth header |

**Pattern:** Use Python libraries + Databricks Secrets for credentials.

---

## 🎯 Solutions Architect Talking Points

### Pipeline Design Decisions

**Q: Why Delta Lake instead of just Notion?**

| Aspect | Notion Only | Delta Lake + Notion |
|--------|-------------|---------------------|
| **Archive** | Limited history | Full history preserved |
| **Query** | Manual search | SQL queries |
| **Scale** | API limits | Unlimited |
| **Reprocess** | Not possible | Re-run from Delta |

### Integration Patterns

**Q: How do you handle external APIs?**

1. **Secrets Management:** Never hardcode API keys
2. **Error Handling:** Graceful degradation if API fails
3. **Rate Limiting:** Batch calls to reduce API usage
4. **Logging:** Track success/failure for debugging

### Customer Value Proposition

- **Time Saved:** Hours of manual reading → 5-minute digest
- **Consistency:** Daily updates, never miss important changes
- **Searchable:** Delta Lake enables historical queries
- **Customizable:** Add more RSS feeds, change output format

---

## 🚀 Quick Start

### Prerequisites

- Databricks workspace
- Anthropic API key
- Notion API token + parent page ID
- Python packages: feedparser, html2text, anthropic

### Setup Steps

1. **Create Databricks Secrets**
   ```bash
   databricks secrets create-scope --scope digest-secrets
   databricks secrets put --scope digest-secrets --key anthropic-api-key
   databricks secrets put --scope digest-secrets --key notion-api-token
   ```

2. **Configure Settings**
   ```python
   CONFIG = {
       "catalog": "main",
       "schema": "databricks_digest",
       "table": "articles_v2",
       "rss_url": "https://docs.databricks.com/aws/en/feed.xml",
       "days_to_fetch": 7,
       "notion_parent_page_id": "your-page-id"
   }
   ```

3. **Run Pipeline**
   - Upload script to Databricks
   - Run as notebook or scheduled job

### Environment Variables (for local testing)

```bash
export ANTHROPIC_API_KEY="your-key"
export NOTION_API_TOKEN="your-token"
```

---

## 📊 Project Stats

| Metric | Value |
|--------|-------|
| **Pipeline Stages** | 6 |
| **External Integrations** | 3 (RSS, Claude, Notion) |
| **API Calls per Run** | 2 (1 Claude, 1 Notion) |
| **Delta Table Columns** | 8 |
| **Development Time** | ~6 hours |

---

## 🎯 What This Proves

### Solutions Architect Competencies Demonstrated

- ✅ **End-to-End Pipeline Design:** Ingest → Store → Enrich → Output
- ✅ **External Integrations:** Databricks + Claude API + Notion API
- ✅ **Data Engineering:** Delta Lake, deduplication, incremental processing
- ✅ **Cost Optimization:** Batch API calls, efficient processing
- ✅ **Security:** Secrets management, no hardcoded credentials

### Technical Skills

- Spark and Delta Lake operations
- Python data pipeline development
- REST API integration
- Prompt engineering for structured output
- Databricks workspace configuration

---

## 📚 Resources

- [Databricks Delta Lake Documentation](https://docs.databricks.com/aws/en/delta)
- [Anthropic Claude API](https://docs.anthropic.com/en/docs)
- [Notion API Documentation](https://developers.notion.com/)
- [feedparser Documentation](https://feedparser.readthedocs.io/)

---

**Status:** ✅ Fully Functional
**Last Updated:** December 27, 2025
**Author:** yhlin07
