# Project Plan: A Radar for Rising Posts on Bluesky

## 1. Problem

> Among the thousands of posts published every hour, which ones has nobody noticed yet but are
> about to spread widely? Which community are they spreading in, and who is pushing them?

Every social network shows what is already popular. By then it is too late to act first. The
useful moment is earlier, while a post is still small.

Imagine an editor opening a dashboard and seeing the 20 posts most worth watching **right now**,
in a list that keeps updating. The same view helps:

- **Newsrooms** pick up a story before others do.
- **Brands** respond to a complaint before it becomes a crisis.
- **Moderators** check a doubtful claim before it reaches a large audience.

The radar answers three questions about each post:

| Question | Answer shown |
|---|---|
| What is rising? | A ranked list of small posts likely to spread, refreshed continuously |
| Where? | The community most of the people sharing it belong to |
| Because of whom? | The influential accounts that shared it, and those who brought in more shares |

### Terms

| Term | Meaning |
|---|---|
| Rising post | A recent post that is still small but expected to spread widely |
| Spreading widely | Being among the most reposted of all recent posts over the next few hours |
| Community | Group of accounts that interact with each other far more than with everyone else |
| Key opinion leader (KOL) | Account with the highest influence in its community, measured with PageRank |
| Spreader | Account whose reposts lead many other people to repost |
| Trend | Several rising posts in the same community at the same time |

## 2. Architecture

The system follows the Lambda architecture. Every event enters through Kafka, then goes to two
layers whose results meet in Elasticsearch.

```mermaid
flowchart TD
    J[Bluesky Jetstream] --> C[Crawler]
    C --> K[Kafka]
    K --> S1[Speed layer: track every recent post]
    S1 --> S2[Score and rank rising posts]
    K --> B1[Batch layer: store raw events, clean them]
    B1 --> B2[Measure influence, find communities]
    B1 --> B3[Train the ranking model, check past radar lists]
    B2 --> B3
    B3 -- model --> S2
    B2 -- account scores --> S2
    S2 --> E[Elasticsearch]
    B2 --> E
    B3 --> E
    E --> D[Kibana dashboard]
```

### Speed layer: what is about to spread?

It follows every recent post. Each new repost updates how fast the post is spreading and who is
sharing it. Every few minutes, the layer ranks the posts that are still small and publishes the
new list.

This needs streaming because the answer expires: a list from this morning is of no use this
afternoon.

### Batch layer: who has influence, and was the radar right?

It works on the full history, which the speed layer never sees. Every few hours it:

- recomputes clean data, without duplicates and deleted records;
- measures the influence of accounts and finds communities;
- trains the ranking model on what happened to past posts;
- checks whether the posts listed by the radar really spread.

### How the layers work together

The batch layer gives the speed layer its model and account scores. The speed layer gives the
batch layer its past lists to check. If the batch layer is late, the radar keeps running with the
last model and scores it received.

**Technology:** Kafka, Spark (Structured Streaming and batch), Delta Lake, Elasticsearch, Kibana.

## 3. A first look at the data

The data comes from Jetstream, Bluesky's public real-time stream. It needs no account and delivers
about 330 events per second: roughly 28 million events, or 5 GB compressed, per day.

Each event is one JSON object. This one is a repost, with long identifiers shortened:

```json
{
  "did": "did:plc:vmgm...",
  "time_us": 1798419600051376,
  "kind": "commit",
  "commit": {
    "operation": "create",
    "collection": "app.bsky.feed.repost",
    "rkey": "3n5owsqhu5w2g",
    "rev": "3n5owsqhy2w2g",
    "record": {
      "createdAt": "2026-12-28T00:59:59.705Z",
      "subject": { "uri": "at://did:plc:xnhv.../app.bsky.feed.post/3n5km6y7iek2h" },
      "via": { "uri": "at://did:plc:h4i2.../app.bsky.feed.repost/3n5ovr6j5672s" }
    }
  }
}
```

In plain words: account `vmgm...` reposted a post written by `xnhv...`, after seeing it through a
repost by `h4i2...`.

| Field | Meaning |
|---|---|
| `did` | Permanent ID of the account that acted |
| `time_us` | Event time, in microseconds (UTC) |
| `kind` | `commit` for user activity; `identity` and `account` for account changes |
| `commit.operation` | `create`, `update` or `delete` |
| `commit.collection` | Type of activity (see below) |
| `commit.rkey` | ID of the record; `at://<did>/<collection>/<rkey>` is its full address |
| `commit.record` | Content; absent for deletes |

| Collection | Share of events | Useful content in `record` |
|---|---|---|
| `app.bsky.feed.like` | about 70% | `subject.uri`: the liked post |
| `app.bsky.feed.post` | about 11% | `text`, `langs`, `reply`, `embed` (images, links, quotes), `facets` (hashtags, mentions) |
| `app.bsky.feed.repost` | about 9% | `subject.uri`: the reposted post; `via`: whose repost led there |
| `app.bsky.graph.follow` | about 8% | `subject`: the followed account |

Things to know before using it:

- **A post's author is inside its address.** No lookup is needed to know who was reposted.
- **`via` is present on only about 25% of reposts.** It is direct evidence of who passed a post to whom.
- **Prefer `time_us` to `createdAt`.** `createdAt` is set by the user's app and can be wrong.
- **Expect duplicates and deletes.** Both must be handled before counting anything.
- **Only new activity appears.** Older posts and existing follows are not in the stream.
- **Adult content is common** and only partly labelled, so filter it before showing results.

See [README.md](README.md) for how to run the crawler and where it stores files.

## 4. Main tasks

1. **Collect** the live stream reliably and make Kafka the single entry point.
2. **Store and clean** the full history: keep raw events unchanged, then remove duplicates and deleted records.
3. **Track recent posts live:** their age, repost speed and the accounts sharing them.
4. **Measure influence:** rank accounts with PageRank and count the reposts each one leads to.
5. **Find communities** in the interaction graph and give them readable names.
6. **Build the ranking model** that estimates how widely a small post will spread.
7. **Publish the radar:** score and rank the posts that are still small, every few minutes.
8. **Check the radar:** compare past lists with what really happened, and with simple rankings such as "most reposted" and "fastest growing".
9. **Detect suspicious groups** of accounts that repeatedly repost the same posts at almost the same moment, since they can make a post look like it is rising.
10. **Present** everything on a dashboard.

The dashboard has four parts:

| Part | Shows |
|---|---|
| Radar | Rising posts right now, with their growth and the accounts pushing them |
| Trends | Communities with the most rising posts |
| Influence | KOLs and spreaders of each community; suspicious groups |
| Reliability | How often the radar was right, processing delay, events per second |

## 5. Modules

The project is split into five modules of similar size. Each covers a complete piece of work with
its own output. Each can also start on its own, using the stand-in listed below until the real
input is ready.

### Module A: Ingestion and dashboard

- Run Kafka, Elasticsearch and Kibana with Docker Compose.
- Send crawler events to Kafka, and replay saved files through Kafka for offline demos.
- Build the four dashboard parts.
- **Output:** Kafka topic `bluesky.raw`, dashboard.
- **Stand-in:** a few made-up rows in each Elasticsearch index.

### Module B: Speed layer

- Read Kafka with Spark Structured Streaming and keep the current state of every recent post.
- Update that state with each repost, and drop posts that are too old.
- Score and rank the posts that are still small, then publish the list every few minutes.
- Measure the delay between an event and its effect on the list.
- **Output:** `radar_posts`, `radar_history`.
- **Stand-in:** a local Kafka filled from crawled files, and a simple score: reposts in the last 30 minutes.

### Module C: Batch layer and data lake

- Store raw events from Kafka in Delta Lake, then build clean tables of posts and reposts.
- Build training examples: the state of a post at a past moment, and how it spread afterwards.
- Add the real outcome to each past radar list.
- Schedule the batch jobs.
- **Output:** `posts`, `reposts`, `labels`; outcomes in `radar_history`.
- **Stand-in:** crawled files, which have the same format as the Kafka messages.

### Module D: Influence and communities

- Build the interaction graph from reposts, replies and quotes.
- Compute PageRank, the number of reposts each account leads to, and communities.
- Name the communities and list the KOLs of each one.
- **Output:** `accounts`.
- **Stand-in:** a sample of clean posts and reposts.

### Module E: Ranking model and anomaly detection

- Write the feature code shared by training and live scoring.
- Train the ranking model, always testing on later data than it was trained on.
- Compare it with the simple rankings.
- Detect suspicious repost groups.
- **Output:** trained model, `model_eval`, and the `suspicious_group` field of `accounts`.
- **Stand-in:** a sample of clean reposts, starting with repost speed features only. Account scores are added once module D provides them.

### Shared data

These names connect the modules, so changes should be agreed by everyone.

| Name | Written by | Fields |
|---|---|---|
| `bluesky.raw` | A | Original Jetstream JSON |
| `posts` | C | `post_uri`, `author_did`, `created_at`, `text`, `lang`, `reply_to_did`, `quote_of_did`, `is_adult` |
| `reposts` | C | `post_uri`, `author_did`, `did`, `ts`, `via_did` |
| `labels` | C | `snapshot_ts`, `post_uri`, `reposts_after`, `spread_widely` |
| `accounts` | D | `did`, `pagerank_pct`, `spread_count`, `community_id`, `community_name`, `computed_at` |
| | E | `suspicious_group` |
| `radar_posts` | B | `post_uri`, `text`, `author_did`, `created_at`, `updated_at`, `score`, `reposts_now`, `reposts_30m`, `community_name`, `top_spreaders` |
| `radar_history` | B | `snapshot_ts`, `post_uri`, `rank`, `score` |
| | C | `reposts_after`, `spread_widely` |
| `model_eval` | E | `date`, `model`, `precision`, `post_count` |

- `accounts`, `radar_posts`, `radar_history` and `model_eval` are also Elasticsearch indexes used by the dashboard.
- When two modules write to the same table, each one updates only its own fields.
- Account scores used in training must be computed from data older than the posts being scored. Otherwise the model learns from the future and looks better than it is.

### Settings to agree on

The modules share these starting values. They are choices to tune, not part of the problem.

| Setting | Starting value |
|---|---|
| A post is recent | Published in the last 3 hours |
| A post is still small | Fewer than 10 reposts |
| "The next few hours" | 6 hours |
| "Among the most reposted" | Top 1% of recent posts with at least one repost |
