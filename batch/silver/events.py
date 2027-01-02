"""Turn raw Jetstream messages into clean post and repost events, without duplicates.

No I/O. This is the only silver module that knows the JSON format. The validity checks are those of
the speed layer, repeated here because layers exchange data, not code. Unlike the speed layer, it
keeps what identifies a record (`rkey`), so that deletes of reposts can be applied.
"""
from pyspark.sql import Column, DataFrame
from pyspark.sql import functions as F

POST = "app.bsky.feed.post"
REPOST = "app.bsky.feed.repost"
UNKNOWN_LANG = "?"

# Users can write anything in a record: a value of another type is read as null, without losing the
# rest of the event.
EVENT_SCHEMA = """
    did string,
    time_us bigint,
    commit struct<
        operation: string,
        collection: string,
        rkey: string,
        rev: string,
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


def _owner(uri: str | Column, pattern: str) -> Column:
    """The account inside a record address, or null if the address is not of the expected kind."""
    return F.nullif(F.regexp_extract(uri, pattern, 1), F.lit(""))


def _without_duplicates(events: DataFrame) -> DataFrame:
    """Keep one row per commit and record, the earliest, whatever the order of the rows."""
    # Without a rev, a create and a delete of the same record must not pass for duplicates.
    version = F.coalesce("rev", F.concat_ws("/", "operation", F.unix_micros("event_ts")))
    # event_ts comes first. The other columns only make the choice deterministic.
    row = F.struct("event_ts", *[name for name in events.columns if name != "event_ts"])
    return (
        events.groupBy("did", version.alias("version"), "event_type", "rkey")
        .agg(F.min(row).alias("row"))
        .select(*[f"row.{name}" for name in events.columns])
    )


def parse_events(raw: DataFrame) -> DataFrame:
    """Return one row per distinct valid post or repost event of `raw`, which has a column `value`.

    event_type    "post" or "repost"
    operation     "create", "update" or "delete"
    event_ts      timestamp, from time_us
    did, rkey     account that acted and ID of its record: with event_type, they identify the record
    rev           commit that contained the event, can be null
    post_uri      the post created, updated, deleted or reposted; null for deletes of reposts
    author_did    author of that post; null for deletes of reposts
    via_did       reposts only, can be null: account whose repost led there
    text, lang, reply_to_did, quote_of_did, is_adult
                  posts only, as in the table `posts`, and null for deletes

    Everything else is dropped: other collections, account events and malformed messages.
    """
    events = (
        raw.select(F.col("value").cast("string").alias("value"))
        .withColumn("event", F.from_json("value", EVENT_SCHEMA))
        .select("value", "event.did", "event.time_us", "event.commit.operation",
                "event.commit.collection", "event.commit.rkey", "event.commit.rev",
                "event.commit.record")
    )

    is_post = F.col("collection") == POST
    is_repost = F.col("collection") == REPOST
    is_delete = F.col("operation") == "delete"
    is_write = F.col("operation").isin("create", "update") & F.col("record").isNotNull()
    relevant = events.where(
        (is_post & (is_delete | is_write))
        | (is_repost & (is_delete
                        | (is_write & F.col("record.subject.uri").rlike(POST_URI_PATTERN))))
    ).where(
        F.col("did").rlike(DID_PATTERN)
        & F.col("rkey").rlike(RKEY_PATTERN)
        & F.col("time_us").isNotNull()
        & _is_one_json_value("value")
    )

    has_content = is_post & is_write
    is_repost_write = is_repost & is_write
    lang = F.coalesce(F.nullif(F.get("record.langs", F.lit(0)), F.lit("")), F.lit(UNKNOWN_LANG))
    # A quote with images or a link has the quoted post one level deeper. Lists and feeds are
    # embedded the same way as posts: the pattern excludes them.
    quoted = F.coalesce("record.embed.record.uri", "record.embed.record.record.uri")
    is_adult = F.coalesce(
        F.size(F.filter("record.labels.values.val", lambda value: value != "")) > 0, F.lit(False))

    return _without_duplicates(relevant.select(
        F.when(is_post, "post").otherwise("repost").alias("event_type"),
        "operation",
        F.timestamp_micros("time_us").alias("event_ts"),
        "did",
        "rkey",
        "rev",
        F.when(is_post, F.concat(F.lit("at://"), "did", F.lit(f"/{POST}/"), "rkey"))
        .when(is_repost_write, F.col("record.subject.uri")).alias("post_uri"),
        F.when(is_post, F.col("did"))
        .when(is_repost_write, _owner("record.subject.uri", POST_URI_PATTERN)).alias("author_did"),
        F.when(is_repost_write, _owner("record.via.uri", REPOST_URI_PATTERN)).alias("via_did"),
        F.when(has_content, F.coalesce("record.text", F.lit(""))).alias("text"),
        F.when(has_content, lang).alias("lang"),
        F.when(has_content, _owner("record.reply.parent.uri", POST_URI_PATTERN))
        .alias("reply_to_did"),
        F.when(has_content, _owner(quoted, POST_URI_PATTERN)).alias("quote_of_did"),
        F.when(has_content, is_adult).alias("is_adult"),
    ))
