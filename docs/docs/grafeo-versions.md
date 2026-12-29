# Grafeo version changes

One entry per change of the Grafeo version on any deployment of this service
(dev, prod, the local `docker-compose.yml`), newest first, with what was seen
to change. The service's queries depend on how Grafeo answers them, so a
change here can change what the API returns.

Before a version change other than a patch, the deployment runs the upgrade
check, `python -m dmm_api.tools.grafeo_upgrade_check`, on two test instances
restored from one backup. The docstring of
`dmm_api/tools/grafeo_upgrade_check.py` says how.

## 0.5.44 to 0.6.3 (`0.6.3-full`)

Live on dev since 2026-12-06. Grafeo was stopped shortly before 19:45 UTC,
backed up, and started on 0.6.3 at 19:45:43 UTC, ready at 19:45:47 UTC: about
two minutes without Grafeo, an estimate. The image is pinned by digest,
`grafeo/grafeo-server@sha256:3671d9c0c324ceec9c30899469002ff73f03b793304afa8c61648687a9a341e0`
(`datagems-eosc/data-model-management-deployment-dev`, PR #19, tag `v0.3.0`).
After the start, `POST /cypher` answered 401 without the token and 200 with
it, counting the same 85,728 nodes as the migration, and the service's
`GET /api/v1/grafeo/test` answered; the service itself (v0.4.8) was not
restarted. The local `docker-compose.yml` already runs `0.6.3-full`.

Tested before, on dev, on two test instances restored from the backup of
2026-11-30, with the upgrade check of v0.4.8, on the same image: phase
`first` passed on 2026-12-03 (all 26 checks) and phase `after-restart` on
2026-12-04.

- **Paths.** In one `MATCH` pattern, 0.5.44 can use the same relationship
  for two of its positions; 0.6.3 never does. With these three
  relationships:

  ```
  (d)-[:distribution]->(d)
  (d)-[:distribution]->(f)
  (f)-[:distribution]->(g)
  ```

  the query

  ```
  MATCH (a)-[r1:distribution]->(b)-[r2:distribution]->(c)
  RETURN a.id, b.id, c.id
  ```

  returns:

  | Row | 0.5.44 | 0.6.3 |
  | - | - | - |
  | `d, d, d`: the self-loop as both `r1` and `r2` | yes | no |
  | `d, d, f` | yes | yes |
  | `d, f, g` | yes | yes |

  With `WHERE r1 <> r2` both versions return the last two rows only.
  On dev's data, in the backup of 2026-11-30, the query counted 955 paths on
  0.5.44 and 774 on 0.6.3: each of the 181 `distribution` self-loops adds one
  row on 0.5.44.

  A pattern is affected where one relationship can match two of its
  positions: the same type, or none, on both, and a self-loop. An undirected
  pattern that walks one relationship back is likely affected too; not
  tested. The service's own queries are not affected: in each, relationships
  next to each other have different types.
- **Auth at start.** 0.6.3-full does not start when it would listen on
  `0.0.0.0` without credentials. It needs `GRAFEO_AUTH_TOKEN` (or a user and
  password), a bind to `127.0.0.1`, or `GRAFEO_ALLOW_UNAUTHENTICATED=true`.
  0.5.44 starts without any. With `GRAFEO_AUTH_TOKEN` set, 0.6.3 answers 401
  to a request without the token or with a wrong one, 200 with the right one.
  It also loads a token store from `/data/tokens.json`; on dev the store
  holds no tokens, and `GRAFEO_AUTH_TOKEN` is enforced all the same.
- **Files.** The first read-write start converts `data.grafeo` to the 0.6
  format and keeps the 0.5 files as `data.grafeo.pre-0.6`. Going back to 0.5
  after that needs a backup taken before the upgrade. On dev's live data the
  conversion took about 0.2 s, for 85,728 nodes, 114,299 relationships, and
  no named graphs, indexes or constraints.
- **Ports.** Bolt is served on 7687 (0.5.44 serves none). HTTP on 7474 and
  gRPC on 7688 are unchanged. All three listen on dev.
- **Replies.** Replies to `POST /cypher` add `execution_time_ms` and
  `rows_scanned`.
- **Transactions.** Grafeo's `/tx` API hides, rolls back and commits writes
  on both versions. `/transaction/start`, which the service called up to
  v0.5.0, answers 404 on both, so those versions send each write as its own
  `POST /cypher`, without a transaction. Later versions use `/tx`.
- **Unchanged on dev's data:** every node and relationship with its
  properties, label and relationship type counts, `ORDER BY`, every service
  read the upgrade check runs, the service's writes, and all of these after a
  restart. With 8 readers and 2 writers for 60 s on 0.6.3: 314 reads, 8 AP
  writes, no errors, and the data unchanged afterwards.
- **Speed.** The upgrade check's benchmark, in ms over 30 runs each, both
  instances limited to 1 CPU and 1 Gi on the dev cluster. Read the ratios,
  not the times, as what to expect elsewhere.

  | Operation | 0.5.44 median | 0.5.44 p95 | 0.6.3 median | 0.6.3 p95 | Median, 0.6.3 / 0.5.44 |
  | - | - | - | - | - | - |
  | `grafeo-test` | 1.8 | 2.1 | 1.8 | 2.0 | 1.03 |
  | `aplogs` | 546.6 | 560.1 | 84.6 | 96.0 | 0.15 |
  | `aplog-search` | 724.5 | 778.8 | 574.8 | 667.9 | 0.79 |
  | `datasets-by-user` | 22.5 | 28.7 | 6.8 | 8.4 | 0.30 |
  | `full-dump` | 2905.4 | 2987.1 | 2336.6 | 2394.0 | 0.80 |
  | `two-hop` | 2347.0 | 2422.2 | 1311.6 | 1341.8 | 0.56 |
  | `ap-store` | 4233.6 | 4328.0 | 355.6 | 398.8 | 0.08 |
