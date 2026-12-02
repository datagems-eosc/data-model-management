# Grafeo version changes

One entry per change of the Grafeo version on any deployment of this service
(dev, prod, the local `docker-compose.yml`), newest first, with what was seen
to change. The service's queries depend on how Grafeo answers them, so a
change here can change what the API returns.

Before a version change other than a patch, the deployment runs the upgrade
check, `python -m dmm_api.tools.grafeo_upgrade_check`, on two test instances
restored from one backup. The docstring of
`dmm_api/tools/grafeo_upgrade_check.py` says how.

## 0.5.44 to 0.6.3 (`0.6.3-full`): in progress

Tested on dev from 2026-11-30, on a copy of dev's data. Phase `first` is to be
rerun with the fixed check; phase `after-restart`, the benchmark and the date
of the live upgrade are still to come. The local `docker-compose.yml` already
runs `0.6.3-full`.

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
  On dev's data the query counted 955 paths on 0.5.44 and 774 on 0.6.3: each
  of the 181 `distribution` self-loops adds one row on 0.5.44.

  A pattern is affected where one relationship can match two of its
  positions: the same type, or none, on both, and a self-loop. An undirected
  pattern that walks one relationship back is likely affected too; not
  tested. The service's own queries are not affected: in each, relationships
  next to each other have different types.
- **Auth at start.** 0.6.3-full does not start when it would listen on
  `0.0.0.0` without credentials. It needs `GRAFEO_AUTH_TOKEN` (or a user and
  password), a bind to `127.0.0.1`, or `GRAFEO_ALLOW_UNAUTHENTICATED=true`.
  0.5.44 starts without any. With `GRAFEO_AUTH_TOKEN` set, it writes a token
  store to `/data/tokens.json`; that requests without the token are refused
  is checked in phase `after-restart`, still to run.
- **Files.** The first read-write start converts `data.grafeo` to the 0.6
  format and keeps the 0.5 files as `data.grafeo.pre-0.6`. Going back to 0.5
  after that needs a backup taken before the upgrade.
- **Ports.** Bolt is served on 7687 (0.5.44 serves none). HTTP on 7474 and
  gRPC on 7688 are unchanged.
- **Replies.** Replies to `POST /cypher` add `execution_time_ms` and
  `rows_scanned`.
- **Unchanged on dev's data:** every node and relationship with its
  properties, label and relationship type counts, `ORDER BY`, and every
  service read the upgrade check runs.
