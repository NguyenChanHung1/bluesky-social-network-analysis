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

The system follows the Lambda architecture. Every event enters through Kafka and is read
independently by two layers. A third layer combines their results.

```mermaid
flowchart TD
    J[Bluesky Jetstream] --> A[A: Crawler and Kafka]
    A -- bluesky.raw --> B1
    A -- bluesky.raw --> C
    subgraph SPEED[Speed layer]
        B1[B: Track recent posts]
    end
    subgraph BATCH[Batch layer]
        C[C: Store and clean the history]
        D[D: Influence and communities]
        E1[E: Train and test the model]
        C -- posts, reposts --> D
        C -- training_examples --> E1
        D -- accounts --> E1
    end
    subgraph SERVING[Serving layer]
        B2[B: Combine and score, every 5 minutes]
        ES[(Elasticsearch)]
        K[E: Kibana dashboard]
        B2 -- radar_posts --> ES
        ES --> K
    end
    B1 -- live_posts --> B2
    D -- accounts --> B2
    E1 -- post_ranker --> B2
    D -- accounts --> ES
    E1 -- model_eval --> ES
    A -- ingest_metrics --> ES
```

Letters are the modules of section 6. Labels on the arrows are the shared data they exchange. The
arrows show how data flows in the finished system, not the order in which modules are built.

| | Speed layer | Batch layer | Serving layer |
|---|---|---|---|
| Question | Which posts are being reposted right now? | Who usually has influence? What kind of post spreads? | Which small posts are most worth watching? |
| Reads | Kafka only | The full history, from Kafka | Results of the two other layers |
| Writes | `live_posts` | `accounts`, `post_ranker` | `radar_posts` |
| Runs | Continuously, new result every 5 minutes | Stores events continuously, computes results once a day | Every 5 minutes |

The speed and batch layers never read each other's results. The serving layer computes
`radar = f(real-time view, batch view)`: it takes the current state of each post, adds what is known
about the accounts sharing it, and scores it with the model.

### Why both layers are needed

- **Batch alone is too late.** Posts that spread widely often stop being small within minutes. A job
  that runs from time to time finds them when everyone else already has.
- **Speed alone sees only repost counts.** It cannot tell who has influence: PageRank and communities
  need the whole graph, and the model needs to know how past posts ended.
- **Each result is refreshed as often as it changes.** The state of a post changes every minute;
  the influence of an account changes over days.

If the batch layer is late, the radar keeps running with the last model and account scores. If no
model exists yet, it sorts posts by their reposts in the last 30 minutes.

**Technology**, in versions tested together: Kafka 3.9, Spark 4.0 (Structured Streaming, batch,
GraphFrames 0.12), Delta Lake 4.0, Elasticsearch and Kibana 9.6.

## 3. A first look at the data

The data comes from Jetstream, Bluesky's public real-time stream. It needs no account and delivers
about 350 events per second: roughly 31 million events, or 5 GB compressed, per day.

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

| Collection | Events per day | Useful content in `record` |
|---|---|---|
| `app.bsky.feed.like` | 19.9 million (65%) | `subject.uri`: the liked post |
| `app.bsky.feed.post` | 3.3 million (11%) | `text`, `langs`, `reply`, `embed` (images, links, quotes), `facets` (hashtags, mentions), `labels` |
| `app.bsky.feed.repost` | 2.9 million (9%) | `subject.uri`: the reposted post; `via`: whose repost led there |
| `app.bsky.graph.follow` | 2.5 million (8%) | `subject`: the followed account |
| none (`identity`, `account`) | 2.2 million (7%) | Account changes; not used in this project |

These counts include about 1.1 million deletes and 24,000 updates. All daily quantities in this
plan were measured on one full day, 27 December 2026 (UTC), unless marked as an estimate. Use them
to size the work, not as exact targets.

Things to know before using it:

- **A post's author is inside its address.** No lookup is needed to know who was reposted.
- **`via` is present on only about 25% of reposts.** It is direct evidence of who passed a post to whom.
- **Prefer `time_us` to `createdAt`.** `createdAt` is set by the user's app and can be wrong.
- **Expect duplicates and deletes.** Both must be handled before counting anything.
- **Only new activity appears.** Older posts and existing follows are not in the stream.
- **Adult content is only partly labelled.** Authors label about 1% of posts themselves, so the filter will miss some.

See [README.md](README.md) for how to run the crawler and where it stores files.

## 4. Main tasks

1. **Collect** the live stream reliably and make Kafka the single entry point.
2. **Store and clean** the full history: keep raw events unchanged, then remove duplicates and deleted records.
3. **Track recent posts live:** their age, how fast they are being reposted, and by whom.
4. **Measure influence:** rank accounts with PageRank and count the reposts each one leads to.
5. **Find communities** in the interaction graph and give them readable names.
6. **Build the ranking model** that estimates how widely a small post will spread.
7. **Publish the radar:** every 5 minutes, combine live posts with account influence and the model to rank the posts that are still small.
8. **Check the ranking:** compare it every day with what really happened, and with two simple rankings: most reposted, and most reposted in the last 30 minutes.
9. **Present** everything on a dashboard.

## 5. How to work in parallel

In the finished system, data flows from one module to the next. During development, nobody waits
for that flow, because the shape of every exchange is fixed in this document.

1. **Build against the input described** for your module, with your own data in that shape, not
   against another module.
2. **Produce exactly the output described** for your module: same names, types and meaning.
3. **Switch to the real input in `conf/settings.yaml`**, with no code change: each input has a path and a
   format there (for example `parquet` for test data, `delta` for the real table).
4. **Keep logic apart from reading and writing.** Logic lives in functions that take and return
   DataFrames with the columns of this document; only the file that starts a job reads and writes.
   Connecting the modules later then changes no logic.

Everyone runs their module on their own machine: a local Kafka, a local lake folder and their own
crawl. Keep the data under 20 GB per machine: about 40 hours of events fit, half as crawled files
and half in the lake.

### Who needs what

| Module | Real input | Comes from | Until then, use |
|---|---|---|---|
| A | Jetstream | Bluesky | Nothing to wait for |
| B | `bluesky.raw` | A | Own crawled files, loaded into a local Kafka |
| B | `accounts` | D | An empty table |
| B | `post_ranker` | E | `reposts_30m` as the score |
| C | `bluesky.raw` | A | Own crawled files, read directly or from a local Kafka |
| D | `posts`, `reposts` | C | Test data in the format of [Output of C](#output-of-c) |
| E | `training_examples` | C | Test data in the format of [Output of C](#output-of-c) |
| E | `accounts` | D | Test data in the format of [Output of D](#output-of-d) |
| E | `radar_posts`, `ingest_metrics` | B, A | A few test rows in the format of [Output of B](#output-of-b) and [Output of A](#output-of-a) |

To load a crawled file into a local Kafka:

```bash
docker run -d --name kafka -p 9092:9092 apache/kafka:3.9.1
sleep 15   # wait for Kafka to start
gzip -dc <crawled file>.jsonl.gz | docker exec -i kafka \
  /opt/kafka/bin/kafka-console-producer.sh --bootstrap-server localhost:9092 --topic bluesky.raw
```

### Rules for all shared data

- **One writer.** Each table, index or topic is written by a single module.
- **Layers stay separate.** The speed job reads only Kafka. Batch jobs never read `live_posts` or
  `radar_posts`.
- **Time** is always UTC. Spark tables use `timestamp`; JSON uses `2026-12-27T22:00:00Z`.
- **Event time is `time_us`.** Never use the computer's clock or Kafka's timestamp to decide how
  old something is, otherwise replaying saved data gives wrong results.
- **Identifiers** are full strings: `did:plc:...` for accounts, `at://...` for posts.
- **Empty values** are `null`, and only in fields marked "can be null".
- **Changing a format:** adding a field is free. Renaming, removing or changing the type of a field
  needs the agreement of every module that reads it, and an update of this document.

## 6. Modules

Each module below lists its input, work and output. Fields are described in full where they are
produced; each input links to that description and lists the fields its reader needs.

`LAKE` is the root folder of the data lake: a local folder, set in `conf/settings.yaml`.

### Module A: Ingestion and infrastructure

Brings every event into Kafka and runs the shared services.

#### Input of A

**Jetstream events**

| | |
|---|---|
| Format | WebSocket messages, one JSON object each (see section 3) |
| Fields | `did`, `time_us`, `kind`, `commit.*`, passed on unchanged |
| Quantity | 31 million events per day; 250 to 500 per second depending on the minute |
| Message size | 550 bytes on average, up to about 300 KB |

#### Work of A

- Run Kafka, Elasticsearch and Kibana with one Docker Compose file.
- Send crawler events to Kafka, and keep writing them to compressed files as a backup.
- Write a replay tool that sends saved files through Kafka at a chosen speed, for offline demos.
- Create the Elasticsearch indexes with the field types given in this document, before any module
  writes to them. Otherwise timestamps are stored as numbers.
- Count events every minute.

#### Output of A

**`bluesky.raw`**: Kafka topic, read by B and C

| | |
|---|---|
| Key | Author of the post concerned for posts, reposts and likes; `did` otherwise. A post and its reposts then stay in order. May be empty in test data |
| Value | The original Jetstream JSON as UTF-8 text, unchanged |
| Partitions | 6 |
| Compression | `zstd` |
| Kept for | 6 hours |
| Quantity | 31 million messages per day; 17 GB before compression, about 4.5 GB after |
| Guarantee | No event is lost after a restart, but some may arrive twice |

**`ingest_metrics`**: Elasticsearch index, read by the dashboard

| Field | Type | Meaning |
|---|---|---|
| `minute` | timestamp | Start of the minute; also the document ID |
| `events` | long | All events received in that minute |
| `posts`, `reposts`, `likes`, `follows` | long | Events of each collection, including deletes |
| `other` | long | `identity` and `account` events |

Quantity: 1 row per minute, 1,440 per day, each with about 21,000 events.

```json
{"minute": "2026-12-27T00:40:00Z", "events": 22699, "posts": 2258, "reposts": 2076,
 "likes": 15095, "follows": 1652, "other": 1618}
```

#### A is done when

- One command starts all services on a new computer.
- Stopping the crawler for a minute and restarting it leaves no gap in Kafka.
- The replay tool can feed B and C without an internet connection.

### Module B: Speed layer and radar

Two separate jobs: one follows recent posts, the other turns them into the radar list.

#### Input of B

**`bluesky.raw`**: Kafka topic, from A, read by the speed job only

| | |
|---|---|
| Format | JSON text in the message value |
| Fields used | `did`, `time_us`, `commit.operation`, `commit.collection`, `commit.rkey`; for posts `record.text`, `langs`, `labels`, `reply`, `embed`; for reposts `record.subject.uri`, `record.via.uri` |
| Quantity | 350 messages per second, of which only 70 are posts or reposts. Drop the rest first |

**`accounts`**: Delta table `LAKE/gold/accounts`, from D, read by the radar job only

| | |
|---|---|
| Format | Described in [Output of D](#output-of-d) |
| Fields used | `did`, `pagerank_pct`, `community_name`, `computed_at` |
| Quantity | One new version per day, several hundred thousand rows. Use the latest `computed_at` |
| If missing | Continue with an empty table; `community_name` is then null |

**`post_ranker`**: Python function and model files, from E, used by the radar job only

| | |
|---|---|
| Call | `score(posts, accounts, model_dir)` in `ml/ranker.py`, described in module E |
| Quantity | One new model per day; called once every 5 minutes |
| If missing | Use `reposts_30m` as the score |

#### Work of B

**Speed job** (Spark Structured Streaming)

1. Keep each post published in the last 3 hours, with its reposts. This is 290,000 to 440,000 posts
   at any time, most without a repost.
2. Ignore reposts of posts that are older or whose creation was not seen. This is more than half of
   all reposts.
3. Count each account once per post. Ignore authors reposting themselves, adult posts and deleted posts.
4. Every 5 minutes, write the posts with 1 to 9 reposts to `live_posts`.

A tested way to do it: in `foreachBatch`, append the new posts and reposts to small Delta tables,
then rebuild the snapshot from their last 3 hours.

Removing deleted reposts is not required here. A delete event does not say which post it was about,
and only about 4% of reposts are deleted. The batch layer handles them.

**Radar job** (serving layer)

1. When `live_posts` has a new `snapshot_ts`, read it with the latest `accounts` and model.
2. Call `score()`, keep the best 100 posts, and write them to `radar_posts`.

#### Output of B

**`live_posts`**: Delta table `LAKE/speed/live_posts`, written by the speed job, read by the radar job

| Field | Type | Meaning |
|---|---|---|
| `snapshot_ts` | timestamp | Time of the latest event included; the same for all rows |
| `post_uri` | string | Address of the post |
| `author_did` | string | Author |
| `created_at` | timestamp | At most 3 hours before `snapshot_ts` |
| `lang` | string | First value of `langs`; `?` if the app gave none |
| `text_length` | int | Number of characters in the text |
| `is_reply`, `is_quote` | boolean | Whether the post replies to or quotes another |
| `reposts` | array of struct (`did` string, `ts` timestamp, `via_did` string, can be null) | The 1 to 9 reposts so far, oldest first |
| `text` | string | Post text; empty for posts with only an image |
| `reposts_now` | int | Reposts so far, 1 to 9 |
| `reposts_30m` | int | Repost rate: reposts in the last 30 minutes |

The first nine columns are the same as in `training_examples`, so the model sees the same data in
training and live.

Quantity: 13,000 to 28,000 rows, about 3 MB. Each snapshot overwrites the previous one. Set the
table to keep old versions for 1 day and run `VACUUM` daily, otherwise they add about 1 GB per day.

```json
{"snapshot_ts": "2026-12-27T22:00:00Z", "post_uri": "at://did:plc:25vg.../app.bsky.feed.post/3n5ogfuat3s2s",
 "author_did": "did:plc:25vg...", "created_at": "2026-12-27T20:06:29Z", "lang": "en", "text_length": 15,
 "is_reply": false, "is_quote": false,
 "reposts": [{"did": "did:plc:yxro...", "ts": "2026-12-27T20:06:49Z", "via_did": null},
             {"did": "did:plc:rvpf...", "ts": "2026-12-27T21:41:57Z", "via_did": null}],
 "text": "Shouldermogging", "reposts_now": 2, "reposts_30m": 1}
```

**`radar_posts`**: Elasticsearch index, written by the radar job, read by the dashboard

| Field | Type | Meaning |
|---|---|---|
| `rank` | int | 1 to 100, 1 is the best; also the document ID |
| `post_uri` | string | Address of the post |
| `post_url` | string | `https://bsky.app/profile/<author_did>/post/<rkey>` |
| `text` | string | Post text; empty for posts with only an image |
| `author_did` | string | Author |
| `created_at` | timestamp | Publication time |
| `score` | double | Value used for ranking; higher is better |
| `reposts_now` | int | Reposts so far, 1 to 9 |
| `reposts_30m` | int | Reposts in the last 30 minutes |
| `community_name` | string, can be null | Most common community among the accounts that reposted it |
| `top_reposters` | array of string | Up to 3 `did` that reposted it, highest `pagerank_pct` first |
| `snapshot_ts` | timestamp | Copied from `live_posts` |
| `updated_at` | timestamp | Computer clock when the list was published; only used to measure delay |

Quantity: always the current 100 rows. Each new list overwrites the previous one.

```json
{"rank": 41, "post_uri": "at://did:plc:ldlf.../app.bsky.feed.post/3n5ole3ejxc2y",
 "post_url": "https://bsky.app/profile/did:plc:ldlf.../post/3n5ole3ejxc2y",
 "text": "Cryptid hugs 💖", "author_did": "did:plc:ldlf...",
 "created_at": "2026-12-27T21:34:58Z", "score": 8.0, "reposts_now": 8, "reposts_30m": 8,
 "community_name": "community 34",
 "top_reposters": ["did:plc:swg4...", "did:plc:wyo6...", "did:plc:zs7r..."],
 "snapshot_ts": "2026-12-27T22:00:00Z", "updated_at": "2026-12-27T22:00:00Z"}
```

#### B is done when

- A new list of 100 posts appears every 5 minutes while events arrive.
- Sending the same events twice gives the same `live_posts`.
- After a restart, the speed job continues from its last position.
- The radar job still publishes a list when `accounts` and the model are missing.

### Module C: Batch layer and data lake

Keeps the full history, cleans it, and records how far past posts spread.

#### Input of C

**`bluesky.raw`**: Kafka topic, from A

| | |
|---|---|
| Format | JSON text in the message value |
| Fields used | All. Everything is stored; posts and reposts are then cleaned |
| Quantity | 31 million messages per day: 27.4 million creates, 1.1 million deletes, 24,000 updates, 2.2 million account events |

#### Work of C

1. Store every message unchanged in `LAKE/bronze/events`. Only C reads it. Likes and follows stay here.
2. Every day, build `posts` and `reposts`: remove duplicates, apply updates and deletes.
3. Every day, build `training_examples` from past data.
4. Schedule the batch jobs. One daily script that runs them in order is enough: `posts` and `reposts`,
   `training_examples`, D's `accounts`, then E's training and test.

How the outcome of each example is computed:

- `reposts_after` is the number of reposts in the 6 hours after `snapshot_ts`.
- For each `snapshot_ts`, take all posts less than 3 hours old with at least one repost,
  **including those with 10 or more**. The top 1% by `reposts_after` have `spread_widely = true`.
- The limit therefore changes with the time of day. On the measured day it was between 29 and 67 reposts.
- As in B, leave out adult posts, deleted posts and authors reposting themselves.

#### Output of C

**`posts`**: Delta table `LAKE/silver/posts`, read by D

| Field | Type | Meaning |
|---|---|---|
| `post_uri` | string | `at://<did>/app.bsky.feed.post/<rkey>`; unique |
| `author_did` | string | Author |
| `created_at` | timestamp | `time_us` of the create event, not the `createdAt` set by the app |
| `text` | string | Text; empty in about 4% of posts |
| `lang` | string | First value of `langs`; `?` if the app gave none (15%) |
| `reply_to_did` | string, can be null | Author of the post it replies to; set in 49% of posts |
| `quote_of_did` | string, can be null | Author of the post it quotes; set in 10% of posts |
| `is_adult` | boolean | `true` if the author put any content label on the post (about 1%) |

Quantity: about 3 million new rows per day, 290 MB in Parquet.

```json
{"post_uri": "at://did:plc:dimr.../app.bsky.feed.post/3n5lk4eo4s22e", "author_did": "did:plc:dimr...",
 "created_at": "2026-12-26T16:34:45Z", "text": "👇 bsky.app/profile/trcf...", "lang": "en",
 "reply_to_did": "did:plc:uo2f...", "quote_of_did": "did:plc:dimr...", "is_adult": false}
```

**`reposts`**: Delta table `LAKE/silver/reposts`, read by D

| Field | Type | Meaning |
|---|---|---|
| `post_uri` | string | The reposted post; it may be missing from `posts` if it is older than our data |
| `author_did` | string | Author of the reposted post, taken from `post_uri` |
| `did` | string | Account that reposted |
| `ts` | timestamp | `time_us` of the repost |
| `via_did` | string, can be null | Account whose repost led there; set in 25% of rows |

Quantity: about 2.7 million new rows per day, 85 MB. The pair (`post_uri`, `did`) is unique.

```json
{"post_uri": "at://did:plc:crks.../app.bsky.feed.post/3n5lhfvccns26", "author_did": "did:plc:crks...",
 "did": "did:plc:ebw5...", "ts": "2026-12-26T16:34:45Z", "via_did": "did:plc:2cn4..."}
```

**`training_examples`**: Delta table `LAKE/gold/training_examples`, read by E

One row is one small post at one past moment, and what happened to it next.

| Field | Type | Meaning |
|---|---|---|
| `snapshot_ts` | timestamp | The past moment, on the hour |
| `post_uri` | string | Address of the post |
| `author_did` | string | Author |
| `created_at` | timestamp | At most 3 hours before `snapshot_ts` |
| `lang` | string | As in `posts` |
| `text_length` | int | Number of characters in the text |
| `is_reply`, `is_quote` | boolean | Whether the post replies to or quotes another |
| `reposts` | array of struct (`did` string, `ts` timestamp, `via_did` string, can be null) | The 1 to 9 reposts up to `snapshot_ts`, oldest first |
| `reposts_after` | int | Reposts in the next 6 hours. **Outcome, not a model input** |
| `spread_widely` | boolean | Whether it reached the top 1%. **Outcome, not a model input** |

Quantity: 24 snapshots per day with 13,000 to 28,000 posts each, about 510,000 rows and 25 MB per day.
Only about 750 of them have `spread_widely = true`, and 60% of the rows have a single repost.

```json
{"snapshot_ts": "2026-12-26T20:00:00Z", "post_uri": "at://did:plc:23eu.../app.bsky.feed.post/3n5lslnji422w",
 "author_did": "did:plc:23eu...", "created_at": "2026-12-26T19:06:32Z", "lang": "en", "text_length": 85,
 "is_reply": false, "is_quote": true,
 "reposts": [{"did": "did:plc:2ylo...", "ts": "2026-12-26T19:18:53Z", "via_did": null},
             {"did": "did:plc:cmoj...", "ts": "2026-12-26T19:31:30Z", "via_did": null}],
 "reposts_after": 1, "spread_widely": false}
```

#### C is done when

- Running any job twice gives the same tables.
- A post deleted on Bluesky disappears from `posts` at the next run.
- No row of `training_examples` has a repost later than its `snapshot_ts`.

### Module D: Influence and communities

Finds who matters, and in which community.

#### Input of D

**`posts`**: Delta table `LAKE/silver/posts`, from C

| | |
|---|---|
| Format | Described in [Output of C](#output-of-c) |
| Fields used | `author_did`, `reply_to_did`, `quote_of_did` for the graph; `text`, `lang` to name communities; `created_at`, `is_adult` |
| Quantity | 3 million rows per day; about 1.5 million replies and 300,000 quotes |

**`reposts`**: Delta table `LAKE/silver/reposts`, from C

| | |
|---|---|
| Format | Described in [Output of C](#output-of-c) |
| Fields used | `did`, `author_did`, `via_did`, `ts` |
| Quantity | 2.7 million rows per day; `via_did` set in 25% |

#### Work of D

1. Build the graph: one link from the account that reposts, replies or quotes to the author it reacts
   to. Drop links from an account to itself. 36 hours of data give about 680,000 accounts and
   4.3 million links.
2. Compute PageRank with GraphFrames.
3. Count the reposts each account led to, using `via_did`.
4. Find communities, for example with label propagation. Expect thousands of tiny groups and roughly 35 to 100 with 500 accounts or more,
   depending on the settings.
5. Name the communities with 500 accounts or more, from their most typical words and hashtags.

#### Output of D

**`accounts`**: Delta table `LAKE/gold/accounts`, read by B and E; also an Elasticsearch index, read by the dashboard

| Field | Type | Meaning |
|---|---|---|
| `did` | string | Account; document ID in Elasticsearch |
| `pagerank_pct` | double | Position by PageRank, 0 to 100; 99 means above 99% of accounts |
| `spread_count` | long | Reposts made by others after seeing this account's repost; 0 for most accounts |
| `community_id` | string | Community number; only valid within one `computed_at` |
| `community_name` | string, can be null | Readable name; null if the community has fewer than 500 accounts (about 10% of rows) |
| `is_kol` | boolean | `true` for the 20 accounts with the highest PageRank in each named community |
| `computed_at` | timestamp | Only data before this time was used |

Quantity: one full version per day. Expect several hundred thousand rows (400,000 from half a day of
data, 680,000 from 36 hours) and 700 to 2,000 KOLs. Each version is added to the Delta table with its
own `computed_at`, which is the partition column; Elasticsearch keeps only the latest.

```json
{"did": "did:plc:225a...", "pagerank_pct": 64.2, "spread_count": 2, "community_id": "37",
 "community_name": "community 37", "is_kol": false, "computed_at": "2026-12-27T04:00:00Z"}
```

#### D is done when

- Each `did` appears once per `computed_at`.
- Every community with 500 accounts or more has a name that a person can understand.
- The daily job finishes on the full history without running out of memory.

### Module E: Ranking model and dashboard

Predicts which small posts will spread, proves that the prediction is useful, and shows everything.

#### Input of E

**`training_examples`**: Delta table `LAKE/gold/training_examples`, from C

| | |
|---|---|
| Format | Described in [Output of C](#output-of-c) |
| Fields used | All. `reposts_after` and `spread_widely` are what to predict |
| Quantity | 510,000 rows per day, of which about 750 spread widely |

**`accounts`**: Delta table `LAKE/gold/accounts`, from D

| | |
|---|---|
| Format | Described in [Output of D](#output-of-d) |
| Fields used | `did`, `pagerank_pct`, `spread_count`, `community_id`, `computed_at` |
| Quantity | One version per day, several hundred thousand rows |
| Important | For each example, use the latest version with `computed_at` before `snapshot_ts`. Otherwise the model learns from the future and looks better than it is |

**Dashboard indexes** in Elasticsearch

| Index | Format | Quantity |
|---|---|---|
| `radar_posts` | [Output of B](#output-of-b) | 100 rows, replaced every 5 minutes |
| `accounts` | [Output of D](#output-of-d) | Several hundred thousand rows, replaced daily |
| `ingest_metrics` | [Output of A](#output-of-a) | 1,440 rows per day |
| `model_eval` | [Output of E](#output-of-e) | 72 rows per day |

#### Work of E

- Write the feature code once, in `ml/features.py`, for both training and live scoring.
- Train the ranking model every day, always testing on later data than it was trained on.
- Compare it with two simple rankings: most reposted, and most reposted in the last 30 minutes.
- Build the dashboard:

| Part | Shows | Index |
|---|---|---|
| Radar | Rising posts right now, the accounts pushing them, and trends: the communities with the most rising posts | `radar_posts` |
| Influence | KOLs and spreaders of each community | `accounts` |
| Reliability | How often each ranking was right, processing delay, events per minute | `model_eval`, `radar_posts`, `ingest_metrics` |

Processing delay is `updated_at` minus `snapshot_ts` in `radar_posts`; it is only meaningful on live
data, not on a replay. Accounts are shown as links to `https://bsky.app/profile/<did>`, since the data
contains no display names.

#### Output of E

**`post_ranker`**: function and model files, used by B's radar job

```python
# ml/ranker.py
def score(posts: DataFrame, accounts: DataFrame, model_dir: str) -> DataFrame: ...
```

| | |
|---|---|
| `posts` | The first nine columns of `live_posts`, which `training_examples` also has; 13,000 to 28,000 rows |
| `accounts` | The latest version of `accounts`. It may be empty, and some accounts may be missing from it |
| Returns | `post_uri` (string) and `score` (double): one row per post, never null, higher is better |
| Model files | `LAKE/models/post_ranker/<YYYY-MM-DD>/`, one new folder per day. B passes the latest one as `model_dir` |
| Speed | Less than 1 minute per call, so that a list is ready well before the next one |

**`model_eval`**: Elasticsearch index, read by the dashboard

| Field | Type | Meaning |
|---|---|---|
| `snapshot_ts` | timestamp | Snapshot of `training_examples` used for the test |
| `ranking` | string | `model`, `most_reposted` or `fastest` (reposts in the last 30 minutes) |
| `precision_at_20` | double | Share of the 20 best-ranked posts that spread widely, 0 to 1 |
| `post_count` | int | Posts ranked in this snapshot |

Quantity: 24 snapshots with 3 rankings each, 72 rows per day. Document ID: `<snapshot_ts>_<ranking>`.
The snapshots of one day are scored with the model trained on earlier days. The precision below is
made up:

```json
{"snapshot_ts": "2026-12-27T22:00:00Z", "ranking": "most_reposted", "precision_at_20": 0.5,
 "post_count": 26656}
```

#### E is done when

- `score()` works with an empty `accounts` table and returns one row per post.
- `model_eval` compares the three rankings on the same posts.
- The three dashboard parts work with test rows, then with the real indexes.

### Optional: suspicious groups

Not needed by the radar. Whoever finishes first can take it.

- **Goal:** find groups of accounts that repeatedly repost the same posts at almost the same moment,
  since they can make a post look like it is rising.
- **Input:** `reposts` (fields `post_uri`, `did`, `ts`; 2.7 million rows per day).
- **Output:** Elasticsearch index `suspicious_groups`, one row per account, replaced daily: `did` (string,
  document ID), `group_id` (string), `group_size` (int), `shared_posts` (int, posts reposted together),
  `detected_at` (timestamp). Estimate: tens to a few hundred rows.

## 7. Settings to agree on

All modules read these starting values from `conf/settings.yaml`. They are choices to tune, not part
of the problem.

| Setting | Starting value | Used by |
|---|---|---|
| A post is recent | Published in the last 3 hours | B, C |
| A post is still small | 1 to 9 reposts | B, C |
| "The next few hours" | 6 hours | C |
| "Among the most reposted" | Top 1% of recent posts with at least one repost | C |
| Time between live snapshots and radar lists | 5 minutes | B |
| Length of a radar list | 100 posts | B |
| Period used for the repost rate | 30 minutes | B, E |
| Time between training snapshots | 1 hour | C |
| Community large enough to be named | 500 accounts | D |
| KOLs per community | 20 | D |
