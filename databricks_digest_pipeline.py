"""
Databricks Digest Pipeline v2
Daily pipeline to fetch Databricks documentation updates and store to Notion.

Architecture: RSS Feed -> html2text -> Delta Table -> Claude Summary -> Notion
"""

from pyspark.sql import SparkSession
import feedparser
from datetime import datetime, timedelta
from dataclasses import dataclass
from typing import List, Optional
import hashlib
import requests
import json

# ============================================================
# 1. Configuration
# ============================================================

CONFIG = {
    "catalog": "main",
    "schema": "databricks_digest",
    "table": "articles_v2",
    "rss_url": "https://docs.databricks.com/aws/en/feed.xml",
    "days_to_fetch": 7,
    "notion_parent_page_id": "YOUR_NOTION_PAGE_ID",  # Replace with your Notion page ID
}

# ============================================================
# 2. Initialize Spark
# ============================================================

spark = SparkSession.builder.getOrCreate()

# ============================================================
# 3. Create Schema and Table
# ============================================================

def setup_database():
    """Create catalog, schema, and table if not exists"""
    spark.sql(f"CREATE CATALOG IF NOT EXISTS {CONFIG['catalog']}")
    spark.sql(f"CREATE SCHEMA IF NOT EXISTS {CONFIG['catalog']}.{CONFIG['schema']}")

    spark.sql(f"""
    CREATE TABLE IF NOT EXISTS {CONFIG['catalog']}.{CONFIG['schema']}.{CONFIG['table']} (
        id STRING,
        title STRING,
        link STRING,
        pub_date TIMESTAMP,
        categories ARRAY<STRING>,
        description STRING,
        markdown_content STRING,
        processed_at TIMESTAMP
    )
    USING DELTA
    """)

    print(f"Table ready: {CONFIG['catalog']}.{CONFIG['schema']}.{CONFIG['table']}")

# ============================================================
# 4. Article Data Class
# ============================================================

@dataclass
class Article:
    """Represents a Databricks documentation article"""
    id: str
    title: str
    link: str
    pub_date: datetime
    categories: List[str]
    description: str
    markdown_content: Optional[str] = None

    @classmethod
    def from_feed_entry(cls, entry) -> 'Article':
        """Create Article from feedparser entry"""
        pub_date = datetime(*entry.published_parsed[:6])
        categories = [cat.term for cat in entry.get('tags', [])]
        article_id = hashlib.md5(entry.link.encode()).hexdigest()[:12]

        return cls(
            id=article_id,
            title=entry.title,
            link=entry.link,
            pub_date=pub_date,
            categories=categories,
            description=entry.get('description', '')
        )

# ============================================================
# 5. RSS Parser
# ============================================================

def fetch_rss_articles(url: str, days: int = 1) -> List[Article]:
    """Fetch articles from RSS feed"""
    feed = feedparser.parse(url)
    since = datetime.now() - timedelta(days=days)

    articles = []
    for entry in feed.entries:
        article = Article.from_feed_entry(entry)
        if article.pub_date >= since:
            articles.append(article)

    return articles

# ============================================================
# 6. Check for Already Processed Articles
# ============================================================

def get_processed_ids() -> set:
    """Get IDs of already processed articles"""
    table_name = f"{CONFIG['catalog']}.{CONFIG['schema']}.{CONFIG['table']}"

    try:
        df = spark.sql(f"SELECT id FROM {table_name}")
        return set(row.id for row in df.collect())
    except:
        return set()

# ============================================================
# 7. Fetch Article Content with html2text
# ============================================================

import html2text

def fetch_article_markdown(url: str) -> str:
    """Convert article URL to Markdown using html2text"""
    try:
        headers = {'User-Agent': 'DatabricksDigest/2.0'}
        response = requests.get(url, headers=headers, timeout=30)
        response.raise_for_status()

        h = html2text.HTML2Text()
        h.ignore_links = False
        h.ignore_images = True
        h.body_width = 0

        markdown = h.handle(response.text)
        return markdown
    except Exception as e:
        print(f"Error converting {url}: {e}")
        return f"Error: {str(e)}"

# ============================================================
# 8. Process Articles and Save to Delta
# ============================================================

def process_and_save_articles(articles: List[Article]) -> List[Article]:
    """Process articles and save to Delta table. Returns processed articles."""

    if not articles:
        print("No new articles to process")
        return []

    processed_records = []
    processed_articles = []

    for article in articles:
        print(f"Processing: {article.title}")

        markdown = fetch_article_markdown(article.link)
        article.markdown_content = markdown

        record = {
            "id": article.id,
            "title": article.title,
            "link": article.link,
            "pub_date": article.pub_date,
            "categories": article.categories,
            "description": article.description,
            "markdown_content": markdown[:50000],
            "processed_at": datetime.now(),
        }
        processed_records.append(record)
        processed_articles.append(article)
        print(f"  Done ({len(markdown)} chars)")

    df = spark.createDataFrame(processed_records)
    table_name = f"{CONFIG['catalog']}.{CONFIG['schema']}.{CONFIG['table']}"
    df.write.format("delta").mode("append").saveAsTable(table_name)
    print(f"\nSaved {len(processed_records)} articles to {table_name}")

    return processed_articles

# ============================================================
# 9. Generate AI Summary (ONE call for ALL articles!)
# ============================================================

import anthropic

def get_secret(key_name: str) -> str:
    """Get secret from Databricks secrets"""
    try:
        from pyspark.dbutils import DBUtils
        dbutils = DBUtils(spark)
        return dbutils.secrets.get(scope="digest-secrets", key=key_name)
    except Exception as e:
        print(f"Warning: Could not get {key_name} from secrets: {e}")
        return None

def generate_digest_summary(articles: List[Article]) -> list:
    """Generate summary for ALL articles in ONE API call"""

    api_key = get_secret("anthropic-api-key")
    if not api_key:
        return []

    if not articles:
        return []

    # Build prompt with all articles
    articles_text = ""
    for i, article in enumerate(articles, 1):
        content_preview = article.markdown_content[:2000] if article.markdown_content else ""
        articles_text += f"""
---
Article {i}: {article.title}
Categories: {', '.join(article.categories)}
Link: {article.link}

Content:
{content_preview}
---
"""

    prompt = f"""You are a Databricks expert creating a daily digest.

Here are today's new documentation articles:

{articles_text}

For each article, provide:
1. **Core Concept** (1 sentence): The most important takeaway
2. **ASCII Diagram**: A simple visual representation using box characters (+, -, |)
3. **Feynman Explanation** (1-2 sentences): Explain like I'm 5

Return as JSON array:
[
  {{
    "title": "...",
    "core_concept": "...",
    "ascii_diagram": "...",
    "feynman_summary": "..."
  }},
  ...
]
"""

    try:
        client = anthropic.Anthropic(api_key=api_key)
        response = client.messages.create(
            model="claude-sonnet-4-20250514",
            max_tokens=4000,
            messages=[{"role": "user", "content": prompt}]
        )

        result_text = response.content[0].text

        if "[" in result_text:
            json_start = result_text.index("[")
            json_end = result_text.rindex("]") + 1
            summaries = json.loads(result_text[json_start:json_end])
            return summaries

    except Exception as e:
        print(f"Error generating summary: {e}")

    return []

# ============================================================
# 10. Create Notion Page
# ============================================================

def create_notion_digest(articles: List[Article], summaries: list) -> bool:
    """Create a Notion page with the digest"""

    notion_token = get_secret("notion-api-token")
    if not notion_token:
        print("Notion API token not found")
        return False

    date_str = datetime.now().strftime("%Y-%m-%d")

    # Build Notion blocks for each article
    children_blocks = []

    for i, article in enumerate(articles):
        summary = summaries[i] if i < len(summaries) else {}

        core = summary.get("core_concept", "Summary not available")
        diagram = summary.get("ascii_diagram", "")
        feynman = summary.get("feynman_summary", "")
        categories_str = ", ".join(article.categories)

        # Article title as heading
        children_blocks.append({
            "object": "block",
            "type": "heading_2",
            "heading_2": {
                "rich_text": [{"type": "text", "text": {"content": article.title}}]
            }
        })

        # Categories
        children_blocks.append({
            "object": "block",
            "type": "paragraph",
            "paragraph": {
                "rich_text": [{"type": "text", "text": {"content": f"Categories: {categories_str}"}}]
            }
        })

        # Link
        children_blocks.append({
            "object": "block",
            "type": "paragraph",
            "paragraph": {
                "rich_text": [{
                    "type": "text",
                    "text": {"content": "Read original", "link": {"url": article.link}}
                }]
            }
        })

        # Core concept as callout
        children_blocks.append({
            "object": "block",
            "type": "callout",
            "callout": {
                "rich_text": [{"type": "text", "text": {"content": f"Core Concept: {core}"}}],
                "icon": {"emoji": "💡"}
            }
        })

        # ASCII diagram as code block
        if diagram:
            children_blocks.append({
                "object": "block",
                "type": "code",
                "code": {
                    "rich_text": [{"type": "text", "text": {"content": diagram}}],
                    "language": "plain text"
                }
            })

        # Feynman explanation
        if feynman:
            children_blocks.append({
                "object": "block",
                "type": "quote",
                "quote": {
                    "rich_text": [{"type": "text", "text": {"content": f"ELI5: {feynman}"}}]
                }
            })

        # Divider between articles
        children_blocks.append({
            "object": "block",
            "type": "divider",
            "divider": {}
        })

    # Create the page
    headers = {
        "Authorization": f"Bearer {notion_token}",
        "Content-Type": "application/json",
        "Notion-Version": "2022-06-28"
    }

    payload = {
        "parent": {"page_id": CONFIG["notion_parent_page_id"]},
        "properties": {
            "title": {
                "title": [{"text": {"content": f"Databricks Digest - {date_str}"}}]
            }
        },
        "children": children_blocks[:100]  # Notion API limit
    }

    try:
        response = requests.post(
            "https://api.notion.com/v1/pages",
            headers=headers,
            json=payload,
            timeout=30
        )

        if response.status_code == 200:
            page_data = response.json()
            page_id = page_data.get("id", "")
            print(f"Notion page created! ID: {page_id}")
            return True
        else:
            print(f"Notion API error: {response.status_code}")
            print(response.text)
            return False

    except Exception as e:
        print(f"Error creating Notion page: {e}")
        return False

# ============================================================
# 11. Main Entry Point
# ============================================================

def main():
    """Main pipeline execution"""
    print("=" * 60)
    print("Databricks Digest Pipeline v2")
    print("=" * 60)

    # Step 1: Setup
    print("\n[1/6] Setting up database...")
    setup_database()

    # Step 2: Fetch RSS
    print(f"\n[2/6] Fetching RSS feed...")
    articles = fetch_rss_articles(CONFIG['rss_url'], CONFIG['days_to_fetch'])
    print(f"Found {len(articles)} articles from last {CONFIG['days_to_fetch']} day(s)")

    # Step 3: Filter already processed
    print("\n[3/6] Checking for new articles...")
    processed_ids = get_processed_ids()
    new_articles = [a for a in articles if a.id not in processed_ids]
    print(f"New articles to process: {len(new_articles)}")

    if not new_articles:
        print("\nNo new articles. Done!")
        return

    # Step 4: Process and save to Delta
    print("\n[4/6] Converting to Markdown and saving...")
    processed_articles = process_and_save_articles(new_articles)

    # Step 5: Generate AI summary (ONE call for all articles)
    print("\n[5/6] Generating AI summaries...")
    summaries = generate_digest_summary(processed_articles)
    print(f"Generated {len(summaries)} summaries")

    # Step 6: Create Notion page
    print("\n[6/6] Creating Notion page...")
    create_notion_digest(processed_articles, summaries)

    # Done
    print("\n" + "=" * 60)
    print("Pipeline completed!")
    print("=" * 60)

if __name__ == "__main__":
    main()
