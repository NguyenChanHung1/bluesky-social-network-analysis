# Bluesky dashboard

Start the services with `./infra/up.sh`. From the repository root, import the saved
objects into Kibana 9.6. Use `curl.exe` in Windows PowerShell.

```bash
curl -fsS -H "kbn-xsrf: true" -F file=@serving/dashboards/bluesky.ndjson http://localhost:5601/api/saved_objects/_import
```

Check for `"success":true` and open **Bluesky | Rising posts** in Dashboards.
The dashboard refreshes every five minutes. It reads the four index names in
[the shared mappings](../mappings/).

| Section | What to look for |
|---|---|
| Radar | Posts ordered by rank, links to the post and reposters, and the named communities with the most entries in the current list. |
| Influence | KOLs ordered by PageRank percentile and spreaders ordered by attributed reposts. Filter a community with the table cell actions. |
| Reliability | Precision@20 for the last 24 evaluated snapshots, events per minute and publication delay. |

The **Total** ranking uses all reposts so far. **Recent** uses the past 30 minutes.
Delay measures the time from the snapshot to publication. Ignore it during a replay.
The dashboard keeps the latest list and account version because B and D replace
those indexes. Only evaluation and ingestion charts show history.

## Optional example data

Use a dedicated empty test cluster with the four mappings from A. This command
creates 22 synthetic documents. It uses create operations so existing document IDs
will produce conflicts. Keep this example separate from live indexes.

```bash
curl -fsS -H "Content-Type: application/x-ndjson" --data-binary @tests/fixtures/dashboard.ndjson "http://localhost:9200/_bulk?refresh=true"
```

The bulk response should have `"errors":false`. Expect four posts, three named
communities and a nine-second delay. The links use fictional identifiers.
With real data, A supplies `ingest_metrics`, B supplies `radar_posts`, D supplies
`accounts` and [E's daily job](../../ml/README.md) supplies `model_eval`.
