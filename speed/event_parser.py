"""Turn bluesky.raw messages into rows describing posts and reposts.

No I/O and no state: the function works on a batch, a stream or a foreachBatch micro-batch. Removing
duplicates, ordering events and choosing which posts to keep is the work of the next steps.
"""
from pyspark.sql import Column, DataFrame
from pyspark.sql import functions as F

POST = "app.bsky.feed.post"
REPOST = "app.bsky.feed.repost"

# Only the fields B needs. Users can write anything in a record: a value of another type is read as
# null, without losing the rest of the event.
EVENT_SCHEMA = """
    did string,
    time_us bigint,
    commit struct<
        operation: string,
        collection: string,
        rkey: string,
        record: struct<
            text: string,
            langs: array<string>,
            labels: struct<`values`: array<struct<val: string>>>,
            reply: struct<parent: struct<uri: string>>,
            embed: struct<record: struct<uri: string, record: struct<uri: string>>>,
            subject: struct<uri: string>,
            via: struct<uri: string>
        >
    >
"""

DID_PATTERN = r"^did:[^/]+$"
RKEY_PATTERN = r"^[^/]+$"
ANY_POST_PATTERN = r"^at://[^/]+/app\.bsky\.feed\.post/[^/]+$"
# Group 1 is the account that owns the record.
POST_URI_PATTERN = r"^at://(did:[^/]+)/app\.bsky\.feed\.post/[^/]+$"
REPOST_URI_PATTERN = r"^at://(did:[^/]+)/app\.bsky\.feed\.repost/[^/]+$"


def _is_one_json_value(name: str) -> Column:
    """True if the column holds one complete JSON value and nothing else but spaces.

    from_json accepts truncated messages and ignores what follows the first value. Wrapping the text
    makes Spark read past that value. Each wrapper alone can be closed early by the text itself, the
    array by "]" and the object by "}", but no text can close both.
    """
    in_array = F.json_array_length(F.concat(F.lit("["), name, F.lit("]"))) == 1
    in_object = F.get_json_object(F.concat(F.lit('{"a":'), name, F.lit("}")), "$.a").isNotNull()
    return in_array & in_object


def parse_events(raw: DataFrame) -> DataFrame:
    """Return one row per valid post or repost event of `raw`, which has the Kafka column `value`.

    The Kafka key is never read, since it may be empty. Columns:

    event_type   "post" or "repost"
    operation    "create" or "update", also "delete" for posts. Updates are passed on as such: their
                 event_ts is the time of the edit, not of publication
    event_ts     timestamp, from time_us
    post_uri     the post created, updated, deleted or reposted
    author_did   author of that post
    did          account that acted
    via_did      reposts only, can be null: account whose repost led there
    lang, text, text_length, is_reply, is_quote, labels
                 posts only, and null for deletes. `labels` holds the values the author put on the
                 post, empty if none; what counts as adult is decided by the caller

    Everything else is dropped: other collections, account events, malformed messages, and deletes
    of reposts, which do not say which post they were about.
    """
    events = (
        raw.select(F.col("value").cast("string").alias("value"))
        .withColumn("event", F.from_json("value", EVENT_SCHEMA))
        .select("value", "event.did", "event.time_us", "event.commit.operation",
                "event.commit.collection", "event.commit.rkey", "event.commit.record")
    )

    has_record = F.col("record").isNotNull()
    is_post = F.col("collection") == POST
    is_repost = F.col("collection") == REPOST
    is_write = F.col("operation").isin("create", "update") & has_record
    relevant = events.where(
        (is_post & ((F.col("operation") == "delete") | is_write)
         & F.col("rkey").rlike(RKEY_PATTERN))
        | (is_repost & is_write & F.col("record.subject.uri").rlike(POST_URI_PATTERN))
    ).where(
        F.col("did").rlike(DID_PATTERN)
        & F.col("time_us").isNotNull()
        & _is_one_json_value("value")
    )

    has_content = is_post & is_write
    text = F.coalesce("record.text", F.lit(""))
    lang = F.coalesce(F.nullif(F.get("record.langs", F.lit(0)), F.lit("")), F.lit("?"))
    is_reply = F.coalesce(F.col("record.reply.parent.uri").rlike(ANY_POST_PATTERN), F.lit(False))
    # A quote with images or a link has the quoted post one level deeper.
    quoted = F.coalesce("record.embed.record.uri", "record.embed.record.record.uri")
    # Lists and feeds are embedded the same way as posts, but are not quotes of a post.
    is_quote = F.coalesce(quoted.rlike(ANY_POST_PATTERN), F.lit(False))
    labels = F.coalesce(
        F.filter("record.labels.values.val", lambda value: value != ""),  # also drops nulls
        F.array().cast("array<string>"),
    )
    via_did = F.nullif(F.regexp_extract("record.via.uri", REPOST_URI_PATTERN, 1), F.lit(""))

    return relevant.select(
        F.when(is_post, "post").otherwise("repost").alias("event_type"),
        "operation",
        F.timestamp_micros("time_us").alias("event_ts"),
        F.when(is_post, F.concat(F.lit("at://"), "did", F.lit(f"/{POST}/"), "rkey"))
        .otherwise(F.col("record.subject.uri")).alias("post_uri"),
        F.when(is_post, F.col("did"))
        .otherwise(F.regexp_extract("record.subject.uri", POST_URI_PATTERN, 1)).alias("author_did"),
        "did",
        F.when(is_repost, via_did).alias("via_did"),
        F.when(has_content, lang).alias("lang"),
        F.when(has_content, text).alias("text"),
        F.when(has_content, F.length(text)).alias("text_length"),
        F.when(has_content, is_reply).alias("is_reply"),
        F.when(has_content, is_quote).alias("is_quote"),
        F.when(has_content, labels).alias("labels"),
    )
