# Remote Tech & AI Jobs Aggregator (8+ Sources + Only New)

Fast, proxy-free, **cross-board deduplicated** feed of remote software engineering, data, and AI/ML jobs aggregated in parallel from **8+ official public APIs, RSS feeds, and direct ATS job boards**.

Every record preserves **full source attribution** and **direct canonical URLs** back to the originating platform.

## Included Official Sources

| Source | Type | Highlights |
| :--- | :--- | :--- |
| **Himalayas** | Public JSON API | 100k+ remote jobs with salary, currency, seniority & timezone limits |
| **Jobicy** | Public v3 JSON API | Curated remote tech & product roles with region & level tags |
| **Arbeitnow** | Public JSON API | Strong European & global remote engineering listings |
| **Remote OK** | Public JSON API | Classic global remote startup & developer roles |
| **We Work Remotely** | Public RSS Feed | High-signal remote engineering, DevOps & design jobs |
| **Hacker News Who's Hiring** | Algolia HN API | Latest monthly `Ask HN: Who is hiring?` direct founder/engineer posts |
| **Greenhouse ATS** | Direct Board JSON API | Customize any company slug (default: Anthropic, Stripe, Cloudflare, Figma, Databricks, Scale AI) |
| **Ashby ATS** | Direct Board JSON API | Customize any company slug (default: Linear, OpenAI, Notion, Ramp, Perplexity, Cohere) |
| **Remotive** *(opt-in)* | Public JSON API | Disabled by default; poll <=4x/day per Remotive API terms |

## Key Features

- **Cross-Board Deduplication**: Normalizes `company + title` into a deterministic `jobKey` so cross-posted listings appear only once (keeping the freshest record with salary info).
- **Only-New Delta Mode (`onlyNew: true`)**: Remembers previously returned jobs in an Apify named Key-Value Store — ideal for scheduled hourly/daily Slack, Telegram, Discord, Email, n8n, or Make alerts.
- **Unified Enrichment (Zero LLM Overhead)**:
  - Annualized `salaryMinUsd` / `salaryMaxUsd` normalization (supports USD, EUR, GBP, CAD, AUD, hourly/monthly conversions, and text extraction).
  - Normalized `remoteScope` (`worldwide`, `us`, `eu`, `uk`, `canada`, `apac`, `latam`, `regional`).
  - Normalized `seniority` (`intern`, `junior`, `mid`, `senior`, `staff_principal`, `lead_manager`, `executive`).
  - Automatic 45+ skill `techTags` extraction (`python`, `typescript`, `rust`, `go`, `pytorch`, `llm`, `rag`, `ai-agents`, `mcp`, `kubernetes`, `aws`, etc.).
  - `isAiMlRole` classifier for AI/ML/LLM/Agent-focused job pipelines.
- **MCP-Ready Compact Payloads**: HTML stripped to clean plain-text excerpts (<=1,200 chars) so AI agents don't blow their context window.

## Transparent Pay-Per-Event Pricing

| Event | Price (USD) | Notes |
| :--- | :--- | :--- |
| `apify-actor-start` | `$0.00005` | Official start event (per 128 MB unit) |
| `job-item` | `$0.0005` | `$0.50` per 1,000 deduplicated jobs returned |

Respects `maxTotalChargeUsd` budget limits automatically.

## Example Input: Scheduled Worldwide Senior AI/ML Alert (`$150k+`)

```json
{
  "aiMlOnly": true,
  "remoteOnly": true,
  "remoteScopes": ["worldwide", "us"],
  "seniorityLevels": ["senior", "staff_principal", "lead_manager"],
  "minSalaryUsd": 150000,
  "publishedWithinDays": 7,
  "onlyNew": true,
  "maxItems": 100
}
```

## Use as an MCP Server Tool (Claude, Cursor, Windsurf, n8n)

```json
{
  "mcpServers": {
    "apify": {
      "type": "http",
      "url": "https://mcp.apify.com/?tools=<YOUR_USERNAME>~remote-tech-ai-jobs-api"
    }
  }
}
```

## Attribution Notice

All job records include `source`, `sourceAttribution`, and a direct canonical `url` to the originating job board. If you display jobs publicly on a website or newsletter, link directly back to the original source URL in accordance with each provider's API terms (especially Remote OK, Jobicy, and Remotive).
