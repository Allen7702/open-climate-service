# Instance guide

An **instance repository** packages the configuration and plugins for a specific operational context — a country, a region, or an organisation — and references open-geo-service as a versioned dependency rather than including it directly.

This keeps the core service separate from context-specific concerns, and means your configuration lives in its own repository that can be versioned, shared, and deployed independently.

## When to use this pattern

Use an instance repository when you:

- Want to add custom datasets not included in open-geo-service (e.g. national meteorological data)
- Want to track your configuration in version control separately from the open-geo-service codebase
- Want to pin your service to a specific version of open-geo-service and upgrade deliberately
- Want to share your configuration with others, or deploy across multiple environments

This is the recommended path for running an actual geoservice instance. If you only want to
try Open Geo Service locally with the built-in datasets, the [quick start](setup_guide.md)
(cloning open-geo-service directly) is faster.

---

## Repository structure

```
my-geoservice/
├── pyproject.toml          # declares open-geo-service as a dependency
├── uv.lock                 # locked dependency tree for reproducible installs
├── Makefile                # install / run shortcuts
├── geoservice.yaml        # instance config: extent, CRS, data_dir, plugins_dir
├── .env.example            # committed template for environment variables
├── .gitignore
├── plugins/
│   ├── rasters/           # raster dataset templates (.yaml) + plugin classes (.py)
│   │   ├── enacts_rainfall.yaml
│   │   └── enacts.py
│   ├── vectors/           # vector dataset templates (.yaml) + feature providers (.py)
│   │   └── districts.yaml
│   ├── processes/          # @process-decorated functions (.py)
│   │   └── my_process.py
│   └── workflows/          # reusable process graph compositions (.json)
│       └── my_workflow.json
└── data/                   # gitignored — downloaded files and Zarr stores
```

---

## Step 1: Create the repository

```bash
mkdir my-geoservice
cd my-geoservice
git init
```

## Step 2: Declare open-geo-service as a dependency

Create `pyproject.toml`:

```toml
[project]
name = "my-geoservice"
version = "0.1.0"
requires-python = ">=3.12"
description = "Open Geo Service instance for [context]"
dependencies = [
    "open-geo-service[server,dhis2]==0.2.0",  # dhis2: the DHIS2 org unit provider and delivery
]

[tool.uv]
package = false

# Required for the [server] extra to resolve: these relax upstream transitive pins
# that uv applies but pip cannot — openeo-pg-parser-networkx pins geojson-pydantic<2
# (we need >=2.1.0), and openeo-processes-dask pins an older zarr
# (Open-EO/openeo-processes-dask#376). Drop entries as upstream releases catch up.
override-dependencies = [
    "geojson-pydantic>=2.1.0",
    "zarr>=3.1.6",
    "pyarrow>=21",
    "xarray>=2025.12.0",
    "numpy>=2.2",
    "dask>=2024.1.0",
    "dask-geopandas>=0.4",
    "geopandas>=1.2",
    "xvec>=0.3",
    "rioxarray>=0.17",
    "pystac>=1.10",
]
```

The `package = false` setting tells uv that this repository is not itself a Python package — it only declares dependencies. It depends on `open-geo-service[server,dhis2]` from PyPI, pinned here to `0.2.0`; the `dhis2` extra is available from that release. Bump the version to upgrade. The `override-dependencies` block is required for uv to resolve the `[server]` extra (see the comment above) — this is also why `pip install` is not a supported install path for `[server]`. To track the latest unreleased code instead of a release, add a `[tool.uv.sources]` entry pinning open-geo-service to git (`open-geo-service = { git = "https://github.com/dhis2/open-geo-service.git", branch = "main" }`) and change the dependency to `open-geo-service[server,dhis2]`.

Install dependencies:

```bash
uv sync
```

This creates a `.venv` and a `uv.lock` file. Commit `uv.lock` so that everyone working with this repository installs exactly the same versions.

## Step 3: Add a Makefile

```makefile
.DEFAULT_GOAL := help

help: ## Show this help
	@grep -E '^[a-zA-Z_-]+:.*?## .*$$' $(MAKEFILE_LIST) | awk 'BEGIN {FS = ":.*?## "}; {printf "  %-15s %s\n", $$1, $$2}'

install: ## Install dependencies with uv
	uv sync

run: ## Start the API with uvicorn
	set -a && . ./.env && set +a && \
		uv run uvicorn open_geo_service.main:app --reload --reload-include "*.yaml" --reload-include "*.yml" --port 9000
```

## Step 4: Configure the instance

Create `geoservice.yaml`:

```yaml
id: rwanda-geo-service             # unique identifier for this instance
name: Rwanda Geo Service           # display name shown in the web UI

extent:
  name: Rwanda
  bbox: [28.8, -2.9, 30.9, -1.0]    # [xmin, ymin, xmax, ymax] in WGS84
  country_code: RWA                   # ISO 3166-1 alpha-3, required for WorldPop

data_dir: ./data
plugins_dir: ./plugins/
```

| Field | Required | Description |
| ----- | -------- | ----------- |
| `id` | No | Unique instance identifier used as the STAC catalog id. Lowercase, hyphen-separated (e.g. `rwanda-geoservice`). Defaults to `open-geo-service` |
| `name` | No | Display name shown in the web UI. Defaults to `Open Geo Service` |
| `extent.bbox` | Yes | Bounding box in WGS84 decimal degrees |
| `extent.name` | No | Human-readable label shown in API responses |
| `extent.country_code` | No | ISO 3166-1 alpha-3 — required for WorldPop downloads |
| `data_dir` | Yes | Directory for downloaded files and Zarr stores, resolved relative to the config file |
| `storage` | No | Where `catalog/` is: in `data_dir` without it, or in an S3-compatible bucket with `backend: s3` — see [In an S3 bucket](data_folder_layout.md#in-an-s3-bucket). The rest of `data_dir` stays on the local disk |
| `plugins_dir` | No | Directory containing `rasters/`, `vectors/`, `processes/` and `workflows/` plugin subdirectories |
| `snapshot_retention_days` | No | How long a raster store keeps the versions it replaced, for rollback and for readers still on them. One snapshot per sync; about 1.8 MB a day for an appending daily store, so tens of MB per dataset at the default. `0` keeps only the current version. Defaults to `30` |
| `read_only` | No | Set `true` to refuse all state-changing requests — see [Read-only instances](#read-only-instances). Defaults to `false` |
| `mcp` | No | Set `true` to serve the MCP endpoint at `/mcp`, for AI assistants — see [AI assistants (MCP)](mcp.md). Defaults to `false` |
| `scheduler` | No | Instance-level scheduled dataset-sync configuration. See [Scheduled dataset synchronization](scheduled_sync.md) |

To find the bounding box for a region, [bboxfinder.com](http://bboxfinder.com) is a useful tool.

Create `.env`:

```bash
GEOSERVICE_CONFIG=/absolute/path/to/my-geoservice/geoservice.yaml
```

And a committed `.env.example` as a template:

```bash
GEOSERVICE_CONFIG=/path/to/my-geoservice/geoservice.yaml
```

## Step 5: Add a .gitignore

```
.env
.venv/
data/
__pycache__/
*.pyc
.DS_Store
```

## Step 6: Run the instance

```bash
make install
make run
```

Visit `http://127.0.0.1:9000` to confirm the service is running. From there, open a data
source to ingest it and `/map` to view the result — see [Using the web interface](web_interface.md).
The `/extent` endpoint should return your configured bounding box.

---

## Adding plugins

Plugins extend the instance with custom raster and vector datasets, processes, and workflows. They live in `plugins_dir` and are loaded automatically. The `plugins_dir` is added to `sys.path`, so Python modules placed directly inside it are importable.

```
plugins/
├── rasters/
│   ├── enacts_rainfall.yaml    # raster dataset template
│   └── enacts.py               # streaming plugin class
├── vectors/
│   └── districts.yaml          # vector dataset template
├── processes/
│   └── spatial_stats.py        # @process-decorated functions
└── workflows/
    └── aggregate_for_dhis2.json
```

See [Extensibility](extensibility.md) for the plugin types, and [Adding custom datasets](adding_custom_datasets.md) for the dataset template field reference and streaming plugin contract.

---

## Upgrading and troubleshooting

### Upgrading

To move to a newer release, bump the pin in `pyproject.toml` (e.g. `open-geo-service[server]==0.2.0`), then:

```bash
uv lock --upgrade-package open-geo-service
uv sync
```

Commit the updated `uv.lock` so everyone gets the same versions.

> **`uv sync` alone does not upgrade.** It only makes the environment match the lockfile. To actually move to a newer version you must re-lock first (`uv lock --upgrade-package open-geo-service`) — this is true both for a pinned release and for a git source.

If you track the latest unreleased code via a `[tool.uv.sources]` git entry, `uv lock --upgrade-package open-geo-service` re-resolves to the current branch head. To pin to a specific commit instead:

```toml
[tool.uv.sources]
open-geo-service = { git = "https://github.com/dhis2/open-geo-service.git", rev = "abc1234" }
```

Pinning to a released version (`==X.Y.Z`) is recommended over tracking `main`: a release is reproducible, whereas `main`'s dependency tree shifts over time and can change under you between syncs.

### Moving to a new data folder layout

A release that changes the [data folder layout](data_folder_layout.md) reads only the new one.
A writable server refuses to start until the data is moved, as its syncs would otherwise download
the data again into the new layout; a read-only one logs a warning. Move the data with
`migrate_layout`, which renames files on the same disk and downloads nothing:

1. Stop every server on the data folder, the read-only ones too.
2. Back up the data folder.
3. From the directory the instance's `.env` is in, see what would change:
   `uv run python -m open_geo_service.migrate_layout --dry-run`
4. Run it without `--dry-run`, then start the writable server before any read-only one: the
   writer writes the catalog in `catalog/` at startup, and a read-only server serves only what
   is there.

It also gives each raster store written before the `ingest` branch existed that branch, and
makes `main` its published version; until then no server reads the store. If a store fails, it
says which: run it again, and it continues where it stopped.

It refuses to run while a dataset's id breaks the id rule (lowercase letters, digits, `_` and
`-`, starting with a letter), and names each one: delete it, or ingest it again under a valid id.
It refuses when `catalog/`, or a folder in it, is on another disk than the data folder, as it
moves by renaming: run it with `catalog/` on the same disk, then move `catalog/` or its folders.
It also refuses on an instance still on the layout before `rasters/` and `vectors/` (with
`downloads/` or `features/` in the data folder, or `datasets/` in `plugins_dir`): run
`migrate_layout` of a release from before November 2026 first. Running it again once done
changes nothing.

### Troubleshooting

- **Always run inside the synced environment** — use `make run` or `uv run uvicorn …`, never a bare `uvicorn`/`python`. If a stray virtual environment is activated (`echo $VIRTUAL_ENV`), deactivate it; uv warns when `VIRTUAL_ENV` doesn't match the project's `.venv`.

- **Never `pip install` into the venv.** `uv sync` makes the environment *exactly* match the lockfile and removes anything else — so hand-installed packages disappear on the next sync, and a missing package "comes back" after every upgrade. If something is genuinely needed, add it to `[project] dependencies` (or the right extra/group) and re-lock.

- **`ModuleNotFoundError` for `xvec`, `odc`, `dask_geopandas`, `planetary_computer`, `pystac_client`, `stac_validator`, … when running a job** means the `[server]` extra is not fully installed. `openeo-processes-dask` eagerly imports its whole implementation stack, so all of these must be present. Don't add them one by one — the `[server]` extra is the complete, maintained set. Ensure your dependency is `open-geo-service[server]` (with the extra), then:
  ```bash
  uv lock --upgrade-package open-geo-service
  uv sync
  ```
  Verify the stack is complete:
  ```bash
  uv run python -c "import xvec, odc.geo, dask_geopandas, planetary_computer, pystac_client, stac_validator; print('ok')"
  ```

- **`pip install open-geo-service[server]` does not work** — the `[server]` extra needs dependency overrides (for upstream version caps) that `uv` applies but `pip` cannot. Install the server stack with **uv** (this guide) or **Docker**. The base client and `[xarray]` extras install fine with `pip`.

---

## Deployment

For production deployments, the same repository can be used directly on a server:

```bash
git clone https://github.com/your-org/my-geoservice.git
cd my-geoservice
cp .env.example .env   # fill in absolute paths and credentials
uv sync
make run
```

For containerised deployment, the core open-geo-service repository ships a `Dockerfile`
and a `compose.yml` that can serve as a starting point for packaging an instance. A
dedicated instance Docker guide is planned.

### Compute limits

Background jobs share the machine with the web server, and usually with the rest of a
laptop, so Open Geo Service bounds how much of it they take. The defaults are chosen for a laptop.

| Setting | Default | Bounds |
| --- | --- | --- |
| `DASK_NUM_WORKERS` | half the cores | Threads for all dask computation in the process, shared by every job and request |
| `GEOSERVICE_MAX_CONCURRENT_JOBS` | 2 | Ingestion, sync, feature refresh, export delivery and openEO batch jobs running at once, together |
| `TOKIO_WORKER_THREADS` | cores | Worker threads of Icechunk's storage runtime |

A job beyond the limit waits queued (`accepted` for ingestion jobs, with the message
"Waiting for a free job slot"; `queued` for openEO jobs) and starts when another finishes.
Synchronous requests such as `POST /result` are not counted as jobs, but their computation
uses the same dask threads.

Memory runs out before CPU does: a zonal statistics job over a country can peak at about
3 GB. On a machine with 8 GB or less, keep `GEOSERVICE_MAX_CONCURRENT_JOBS` at 1 or 2.
Docker Desktop gives its VM only part of the machine's memory, and `compose.yml` sets no
limit of its own, so size the limit to what the VM has. A dedicated server can raise both
settings; more dask threads than half the cores rarely makes reads faster.

Icechunk also starts short-lived I/O threads while it reads and writes files. Their number
follows the amount of concurrent reading, so `DASK_NUM_WORKERS` is what bounds them.
`TOKIO_WORKER_THREADS` is read once, when the process starts: set it in `.env` or the
environment, not at runtime.

### Authentication

An instance reachable by anyone other than its operator needs tokens. List one per machine
client, with its secret in an environment variable:

```yaml
authentication:
  tokens:
    - id: caps
      token_env: GEOSERVICE_CAPS_TOKEN
      tier: operator
    - id: analyst-notebook
      token_env: GEOSERVICE_NOTEBOOK_TOKEN
      tier: authenticated
```

With no tokens listed, authentication is off and nothing changes. With at least one, reads stay
public, `POST /result`, batch jobs and stored process graph writes need an `authenticated` or
`operator` token, and ingestion, sync, schedules, pipelines, export delivery and a batch job
that publishes to a dataset (`save_result` with a `dataset_id`) need an `operator` token. Open Geo Service refuses to start when a variable is unset, a secret is shorter than 32
characters, or an id or secret repeats; `openssl rand -hex 32` makes a suitable secret. The
block does not take `${...}` interpolation.

A client sends the secret as `Authorization: Bearer <secret>`. An openEO client signs in with
the token id as the username and the secret as the password:

```python
connection = openeo.connect("https://geoservice.example.org").authenticate_basic("analyst-notebook", secret)
```

`GET /me` reports the token a request ran as. Each token sees and changes only the batch jobs
and stored process graphs it created; an `operator` token reaches all of them.

In the web interface, **Sign in** in the header takes a token and opens a session for 8 hours,
until **Sign out**, or until the instance restarts. Signed out, or signed in with an
`authenticated` token, the pages stay readable and their forms say they need an operator token.
Sign-in is offered only over HTTPS or on `localhost`, so a token is never sent in clear; over
plain HTTP from another machine the page says so instead of showing the form. Behind a proxy that
terminates TLS or rewrites the `Host` header, set `GEOSERVICE_BASE_URL` to the public origin, so
the pages' origin is recognised; without it, sign-in is refused as coming from another site.

People can sign in with an account they already have, through an OIDC provider: DHIS2 2.42 or
later, Keycloak, Microsoft Entra ID, or any other that speaks OpenID Connect. A directory such as
LDAP or Active Directory is reached through a provider in front of it (Keycloak, ADFS, Entra ID);
Open Geo Service never talks to it directly.

```yaml
authentication:
  oidc:
    - id: dhis2
      title: DHIS2
      issuer: https://dhis2.example.org/          # exactly as the provider's discovery document gives it
      client_id: open-geo-service
      client_secret_env: GEOSERVICE_OIDC_SECRET   # omit for a public client; PKCE is always used
      access_tokens: dhis2                        # rfc9068 (the default), keycloak or dhis2
      scopes: [openid, profile]                   # optional; shown with its default
      openeo_client_id: openeo                    # optional: the client openEO clients sign in with
      openeo_grant_types: [authorization_code+pkce, refresh_token]
      operators: [admin, jane]                    # optional: subjects granted the operator tier
      sign_out_url: https://dhis2.example.org/dhis-web-commons-security/logout.action  # optional, see below
```

Register `<public base URL>/sign-in/oidc/<id>/callback` as the client's sign-in redirect URI.
For a provider that supports OIDC logout, also register `<public base URL>/` as the
post-logout redirect URI. Include any deployment prefix in the public base URL. **Sign in** then
offers *Sign in with DHIS2*, and the person comes back signed in for the same 8 hours as with a
token. When the provider advertises a logout endpoint or has a configured `sign_out_url`,
**Sign out** ends the provider session too, which signs the person out in their other tabs on
that provider. See [how provider sign-out works](authentication.md#people-oidc).

People who sign in get the authenticated tier. Subjects listed in `operators` get the operator
tier in the web interface, with a bearer token and in their batch jobs. `GET /me` returns a
display name and a user ID of the form `oidc:<issuer>#<subject>`. For `operators`, use the part
after `#`, which is the username on DHIS2. Treat the ID as opaque otherwise. The list is read
at startup, so a change takes effect at the next restart.
Remove a person from `operators` when their account is removed or renamed: for DHIS2 the subject is
the username, so a new account that later takes the same username would otherwise be an operator.
Their batch jobs and stored process graphs are theirs and the operators', as a token's are:
the owner and anyone with the operator tier can read, change and delete them, and others cannot
see them.

`scopes` sets what Open Geo Service requests at browser sign-in and advertises to openEO clients.
The default is `[openid, profile]`. Include `openid` in any explicit list and register the requested
scopes on both clients at the provider. Request `email` only if the integration needs it. Some DHIS2
versions fail to issue a token when `email` is requested for a user without an email address.

Programs send the provider's access token as `Authorization: Bearer <token>`, or, from an openEO
client, as `Bearer oidc/<id>/<token>`. Open Geo Service accepts a JWT signed with the provider's
published keys, from its issuer exactly, not expired, with a subject, and issued to an accepted
audience: the `audience` list when it is given, otherwise `client_id` and `openeo_client_id`. A
token for any other application of the same provider is refused, and so is an ID token: what marks
an access token apart differs by provider, so `access_tokens` names the rule.

| `access_tokens` | Access token | For |
| --- | --- | --- |
| `rfc9068` (default) | header `typ` is `at+jwt` or `application/at+jwt`, with the claims RFC 9068 requires | a provider issuing RFC 9068 access tokens |
| `keycloak` | the claim `typ` is `Bearer` (an ID token's is `ID`) | Keycloak |
| `dhis2` | carries `scope` and no `azp` or `nonce` (an ID token carries `azp` and no `scope`) | DHIS2 2.43 |

`GET /credentials/oidc` lists the providers. With `openeo_client_id` set to a public client
registered for openEO clients, and `openeo_grant_types` to the flows it allows, an openEO client
signs in without a client id of its own. Which flow depends on the provider: with DHIS2, call
`connection.authenticate_oidc_authorization_code(provider_id="dhis2")`, and register the exact
loopback redirect the client listens on, for example `http://localhost:8765/callback` with
`server_address=("localhost", 8765)`. The generic `authenticate_oidc()` falls back to the device
flow, which DHIS2 does not offer.

DHIS2 2.43 as the provider, checked on a local instance (an Open Geo Service browser session and the
openEO client's bearer token give the same DHIS2 user the same id):

- In `dhis.conf`, set `server.base.url` to its public address, `oauth2.server.enabled = on`, and a
  persistent signing key through `oauth2.server.jwt.keystore.path`, `.password`, `.alias` and
  `.key-password` (a PKCS12 file made with `keytool -genkeypair -keyalg RSA`). Without a
  persistent key, every restart invalidates the tokens it issued.
- Register two clients at `POST /api/oAuth2Clients`, both with `clientAuthenticationMethods: none`,
  `authorizationGrantTypes: authorization_code,refresh_token` and `scopes: openid,profile`:
  `open-geo-service` with the redirect URI above, and `openeo` with the openEO client's loopback
  redirect. DHIS2 asks each person to consent the first time.
- Its issuer ends in a slash (`https://dhis2.example.org/`), the subject is the username, and a
  token carries the client it was issued to as its audience.
- DHIS2 2.43 allows only `authorization_code` and `refresh_token` on a client, so it has no device
  flow: a script or headless openEO client keeps using a named token.
- DHIS2 2.43.2 advertises `/connect/logout`, but it answers 400 and keeps the session, even with
  the post-logout redirect URI registered (`postLogoutRedirectUris` on the client). So set
  `sign_out_url` to `<DHIS2 address>/dhis-web-commons-security/logout.action`. That ends the DHIS2
  session and shows DHIS2's sign-in page rather than returning to Open Geo Service.
  [DHIS2-22635](https://dhis2.atlassian.net/browse/DHIS2-22635)

A private instance can gate reads too:

```yaml
authentication:
  require_for_read: true
  tokens: [...]
```

Then every read (the pages, STAC, Zarr, Icechunk, GeoParquet, PMTiles, thumbnails, `/datasets`,
`/features`, `/processes`) needs a token of either tier, and a signed-out browser is sent to the
sign-in page. What a client needs to find out how to sign in stays public: openEO capabilities at
`GET /` with `Accept: application/json`, `/.well-known/openeo`, `/credentials/*`, the API
reference, `/health` and `/me`. The STAC catalog and collections declare how to sign in with the
STAC Authentication extension: `bearer`, `basic` when tokens are configured, and an
`openIdConnect` scheme for each OIDC provider. A client may send `Basic` with the token id as
the username and the secret as the password, which is what QGIS, GDAL (`GDAL_HTTP_USERPWD`) and
STAC Browser can send. STAC Browser does not offer a sign-in from the catalog's schemes, so deploy
it with one in `authConfig`: `{type: "http", scheme: "basic"}` for tokens, or, for people, the
provider's scheme as the catalog declares it:

```js
historyMode: 'history',  // STAC Browser's OpenID Connect sign-in needs it
authConfig: {
  type: 'openIdConnect',
  openIdConnectUrl: 'https://id.example.org/realms/ogs/.well-known/openid-configuration',
  oidcConfig: {client_id: 'stac-browser'},  // its default
},
```

Register that client at the provider as a public client with PKCE and the redirect URI
`<STAC Browser base URL>/auth`, the base URL including any path STAC Browser is served under
(`https://example.org/browser/auth`). Then have its access tokens accepted. With Keycloak, give
the client an audience mapper that adds this instance's `client_id`. Otherwise, list every
accepted audience: an explicit `audience` replaces the default of `client_id` and
`openeo_client_id`, so leaving one out refuses its tokens.

```yaml
      audience: [open-geo-service, openeo, stac-browser]
```

STAC Browser 3.3.4 then signs in through the provider and sends the access token as `Bearer`. Its catalog page loads thumbnails
as plain images, which carry no credential, so they stay blank until signed URLs arrive
(CLIM-1482); a collection's own page shows its thumbnail. Every response is marked
`Cache-Control: private`, so a caching proxy in front does not serve one caller's answer to
another. Open Geo Service refuses to start with `require_for_read` and neither a token nor a provider.

#### Restricting a dataset

An operator restricts one dataset to named readers. Set it before the first ingestion, so no
version is ever public:

```bash
curl -X PUT https://geoservice.example.org/datasets/facility_cases/access \
  -H "Authorization: Bearer $OPERATOR_TOKEN" -H "Content-Type: application/json" \
  -d '{"mode": "restricted", "readers": ["oidc:https://dhis2.example.org/#jane", "token:caps"]}'
```

Readers are the ids `GET /me` reports. Remove a reader when their account is removed or renamed:
for DHIS2 the id ends in the username, so a new account that later takes the same username would
otherwise read the dataset. An empty list leaves the dataset to operators; `{"mode":
"unrestricted"}` lifts the restriction, and `GET /datasets/{id}/access` shows it. Anyone else
sees its id and title, in the catalog and the listings, and gets `401` or `403` for everything
else, so do not put anything sensitive in a restricted dataset's id or title. Results computed
from it are held to its readers, including results made before it was restricted, and cannot be
published to another dataset or delivered through an export or a pipeline. So a derived dataset
whose `produced_by` recipe loads a restricted dataset fails on every sync, even when it is
restricted to the same readers (CLIM-2095). A restriction needs
authentication: it is refused while authentication is off, and an instance with restricted
datasets will not start without it. While any dataset is restricted, serve `catalog/` only
through Open Geo Service, never from a static host or bucket, which would serve its files to
anyone. With `catalog/` in an S3 bucket ([In an S3 bucket](data_folder_layout.md#in-an-s3-bucket)),
keep the bucket private and its credentials with the writer alone: anyone who can read the
bucket reads a restricted dataset's files past these checks.

The design and the later steps are in [Authentication and authorization](authentication.md).

### Read-only instances

For an instance that should be browsable but not changeable — a public demo, a shared
reference endpoint:

```yaml
read_only: true
```

Every state-changing request is refused with `403`, the openEO capabilities document stops
advertising the endpoints that would refuse, and `GET /info` reports `read_only: true`. The OpenAPI
document marks the operations that are closed then with `x-closed-when-read-only`.

Still available: the catalogue and metadata (`/collections`, `/stac`, `/datasets`,
`/processes`, `/process_graphs`, `/extent`), the data (`/zarr/…`, `/icechunk/…`, downloads),
the landing page and `/map`, and `POST /result` for synchronous openEO process graphs.

Refused: every route above the public tier (see [Authentication](#authentication)), which is
ingestion and sync (the pages leave their forms out), stored process graph writes, batch jobs,
schedules, pipelines and export delivery. No token lifts read-only mode.

Read-only applies to HTTP only, so ingestion becomes an operator task on the host. Until a
CLI command exists, run it inside the container or virtualenv. The process becomes the
instance's writer at its first write (see [One writer per instance](#one-writer-per-instance)):

```python
from open_geo_service.ingestions.processes import execute_ingestion

execute_ingestion(dataset_id="era5land_temperature_monthly", start="2016-01", end="2016-12")
```

### One writer per instance

One process writes to an instance's data folder: ingestion, sync, scheduled runs, pipelines and
jobs all run in it. This is a permanent rule, not a current limitation. Writes are periodic and
reads are constant, and reads scale without more writers.

- **The writer** holds the writer lease: a lock on `writer.lock` in the data folder, with who
  holds it in `writer.json` beside it. The server of an instance without `read_only: true`
  takes it at startup, and any other process at its first write (a raster store, a feature
  collection, a table, or a record such as a job). Each keeps it until it exits.
- **A second writer is refused.** A second server on the same data folder (another replica),
  a host command such as `migrate_layout`, or a script that writes stops with an error naming
  the holder, its process id and host. Nothing waits: stop the writer first, or make the
  second server read-only.
- **One worker.** Run a writing server with one uvicorn worker. With `--workers 2`, the second
  worker is refused and uvicorn stops the whole server.
- **Readers run beside it.** Any number of `read_only: true` servers can serve the same data
  folder to more users. They take no lease, recover no jobs and refuse every write, so a
  read-only server never becomes the writer, not even when none is running.
- **Different datasets are no exception.** Two writers on different datasets are not
  supported either.

The operating system releases the lock when the writer exits, so a crashed writer never
blocks the next one. A writer that hangs keeps it until it is stopped.

The lock is only seen by processes that share the data folder's filesystem:

- **Docker Desktop (macOS, Windows):** the server runs in a virtual machine, and a process on
  the host probably does not see its lock. Run host commands inside the container
  (`docker compose exec`), not beside it.
- **Network filesystems:** NFS supports the lock when its lock service runs. SMB, Azure Files
  and FUSE mounts such as gcsfuse or s3fs may not. Keep the writer's data folder local.
- **Rolling restarts:** a new writer is refused while the old one runs. On Kubernetes, use the
  `Recreate` deployment strategy rather than `RollingUpdate`, so the old pod stops first.
  Docker Compose stops the old container before starting the new one. Versions before the
  writer lease do not take it, so when upgrading from one, stop the old server before starting
  the new one.

With `catalog/` in an S3 bucket ([In an S3 bucket](data_folder_layout.md#in-an-s3-bucket)), the
writer also holds a lease in the bucket, so writers on other machines with data folders of their
own see it:

- **The lease is `writer.json` under the bucket prefix**, beside `catalog/`. The writer renews it
  every 20 s, each time with a write the bucket accepts only if the lease is still the one it
  last wrote.
- **A second writer stops at once** with an error naming the holder.
- **The lease hands on the records.** The writer rewrites `catalog/` from the records in its own
  `data_dir`, so a writer with an empty or older `data_dir` would remove published datasets from
  the catalog. A writer that stops, as with `docker stop` or Ctrl-C, or a script that ends,
  refuses further writes, waits for a record write in flight, and releases the lease with a
  digest of its records. The next writer starts only with the same records, or on a prefix with
  no catalog yet; the takeover setting below does not change that.
- **A lease that was never released is taken over only when asked**, as after a crash or a
  killed process. Once the old writer has stopped and its `data_dir` is in place, start the new
  one once with `GEOSERVICE_TAKE_OVER_WRITER_LEASE=1`. The bucket cannot tell whether the old
  writer has stopped, or whether a write it sent has landed, so nothing takes it over unattended.
- **A writer that could not renew for 50 s stops writing**, as a laptop that slept or a frozen
  process, since another may have taken the lease meanwhile. Every write checks first: a commit,
  a branch move, a record and every file. A writer that stops waits up to 5 s for its file
  writes in flight before it releases the lease, and leaves it unreleased if they have not
  finished. A crash or a lost lease between the check and the write is not covered. A raster
  commit is still refused there by Icechunk if the other writer moved the branch; a file write
  is not.
- **To roll the catalog back to an older `data_dir` on purpose**, stop the writer, delete
  `writer.json` beside `catalog/` in the bucket, then start the writer with the older `data_dir`
  and `GEOSERVICE_TAKE_OVER_WRITER_LEASE=1`.

To move the writer to another machine, stop the old one, move its `data_dir`, then start the new one
with it. Records, job state and schedules stay in
`data_dir`; only the records are checked.

### On an S3 bucket

With `catalog/` in a bucket ([In an S3 bucket](data_folder_layout.md#in-an-s3-bucket)), the
instance is two parts: the bucket, and the writer with its `data_dir`.

**Where the writer runs.** One virtual machine with a persistent block volume for `data_dir`,
running the same Docker image as on a laptop: EC2 with EBS, or the same on a country's own
infrastructure. On Kubernetes, a StatefulSet with one replica and a persistent volume.

- **One long-running process.** It holds the writer lease, runs the scheduler and ingests that
  take minutes to hours, so serverless functions do not fit.
- **A local disk for `data_dir`.** It holds the records, job state, the download cache and
  `tmp/`. Network file storage such as EFS is not suitable.
- **It serves the reads as well.** `catalog/` holds datasets that are not published, so the
  bucket stays private and every read goes through GeoService, which reads from the bucket,
  unless public reads are on (below). Read-only servers on other machines have no records to
  serve from yet. Size the machine and its outgoing traffic for the readers.
- **Time to stop.** A stopping writer releases the lease only after its open requests have
  finished, which can take longer than the 10 s Docker waits by default (30 s on Kubernetes)
  before it kills the process. Set `stop_grace_period: 60s` on the service in the compose
  file, or `terminationGracePeriodSeconds: 60` on Kubernetes. A writer killed before the
  release leaves the lease unreleased, so the next start needs
  `GEOSERVICE_TAKE_OVER_WRITER_LEASE=1`. An ingest started from the Data sources page streams
  its progress until it ends, and the stop waits for it.

**Public reads.** With `public_reads: true` in the `storage` block, clients read published,
unrestricted datasets straight from the bucket ([In an S3 bucket](data_folder_layout.md#in-an-s3-bucket)).

- Set `public_url` to where clients read `catalog/` from, and the API sends them there:
  `https://<bucket>.s3.<region>.amazonaws.com/<prefix>/catalog` on AWS, or a CDN's address. It
  has to be reachable from clients, so not an endpoint on the server's own network. Browser
  clients, such as the map viewer, also need the bucket's CORS to allow their origin (below).
- The writer's credentials need `s3:GetBucketPolicy`, `s3:PutBucketPolicy` and
  `s3:DeleteBucketPolicy` on the bucket. On AWS, turn off Block Public Access's
  `BlockPublicPolicy` and `RestrictPublicBuckets` for the bucket, or the policy is refused.
- The writer adds one statement, its Sid starting with `GeoServicePublicReads`, and keeps the
  bucket's other statements. To turn public reads off, set `public_reads: false` and remove
  that statement: the writer does not touch the policy without the setting.
- Give each instance with public reads a bucket of its own. S3 replaces a bucket policy whole, so
  two instances under different prefixes of one bucket can overwrite each other's statement, and
  bring back a read the other has just closed.
- An AWS bucket policy holds at most 20 KB, enough for a few hundred published datasets. Past
  that the statement is removed and every read goes through GeoService; the writer logs it.
- If the writer can neither write the policy nor remove its statement, for example after its
  credentials lost the policy permissions, the bucket may still let anyone read a dataset
  restricted since. Restricting a dataset then answers 503, the writer does not start, and a
  running writer keeps trying.
- AWS takes about five minutes to apply a change to who may read a file, and answers anonymous
  reads of it both ways meanwhile, more of them the new way as the minutes pass. So for about five
  minutes after a dataset is published some reads of it are refused, and after it is restricted,
  or its statement removed, some are still answered. Files whose access does not change, such as
  the other published datasets, are not affected. The policy changes only when a dataset is
  published or its readers change, not on a sync. Restrict a dataset at least five minutes before
  its data must be private, and restrict data that may have to close at short notice before its
  first publication, so it is never public. Let a client retry a 403 on a dataset published in
  the last few minutes.
- A published raster's folder includes its store's write branch, so its unpublished commits are
  readable by naming that branch.
- RustFS, which the tests run against, and AWS S3 have bucket policies. Cloudflare R2 and Google
  Cloud Storage's S3 interface have none: keep `public_reads` off there.

**Browser clients.** A web page reads the bucket only if the bucket's CORS allows the page's
origin: the map viewer at the instance's own address, DHIS2's Maps app at the DHIS2 instance's,
and GeoLibre on the web. Without it the browser refuses every read, and RustFS, like AWS S3, sends
no CORS headers until a rule is set. Readers fetch parts of files, so the rule allows the `Range`
header and exposes `Content-Range` and `ETag`:

```json
{
  "CORSRules": [
    {
      "AllowedOrigins": ["https://geoservice.example.org", "https://dhis2.example.org"],
      "AllowedMethods": ["GET", "HEAD"],
      "AllowedHeaders": ["*"],
      "ExposeHeaders": ["Content-Range", "Content-Length", "ETag"],
      "MaxAgeSeconds": 3600
    }
  ]
}
```

Set it with `aws s3api put-bucket-cors --bucket <bucket> --cors-configuration file://cors.json`,
adding `--endpoint-url` for a bucket outside AWS. Clients outside a browser (GDAL, Python,
QGIS) need no CORS.

**A CDN in front.** The bucket's owner pays for what clients read from it, so a busy instance can
put a CDN in front and set `public_url` to the CDN's address. Three rules keep it correct:

- **Read the bucket as anyone does.** Point the CDN at the bucket's public address, without
  credentials of its own (on CloudFront, no origin access control). The bucket policy then
  decides what the CDN can serve. A CDN with its own access to the bucket would serve unpublished
  and restricted datasets too.
- **Keep what the bucket says, and nothing it does not.** GeoService stores each file it writes
  with a `Cache-Control` header: revalidate for the catalog's documents and data files. Icechunk
  stores its objects with none, and its `repo` file, which says where each branch is, changes with
  every commit. So the CDN follows the object's `Cache-Control` and caches an object without one
  for no time at all. A CDN that caches it for its default time, often a day, serves a dataset
  as it was a day earlier. A CDN that sends CORS headers itself, or passes on the bucket's, needs
  the `Origin` header in its cache key. Do not cache the bucket's 403 answers either (on
  CloudFront, an error caching minimum TTL of 0 for 403, which is 10 s by default): the bucket
  refuses some reads of a dataset in the minutes after its publication, and a cached refusal
  makes that last.
- **Keep Icechunk's write-once objects for good.** Files in an Icechunk store's `chunks/`,
  `manifests/`, `snapshots/` and `transactions/` folders are named by their content's id and never
  rewritten, so a path rule such as `*.icechunk/chunks/*` can cache them for a year, as `/icechunk`
  does.

A cached object outlives a change to the policy. Restricting a dataset stops new reads from the
bucket within about five minutes, but the CDN serves what it has kept until it expires, which
for Icechunk's write-once objects is a year. When restricting a published dataset, also clear
the CDN's copy of its folder once those five minutes have passed: `rasters/`, `vectors/` or
`tables/` and its id below the CDN's address, for example
`aws cloudfront create-invalidation --distribution-id <id> --paths "/rasters/<dataset_id>/*"`.

**Backups.** The bucket holds the data and `catalog/`; `data_dir` holds the records that say what
is in it. Back up the writer's volume with the platform's snapshots (EBS snapshots, a provider's
volume backups, a Kubernetes VolumeSnapshot). `cache/` and `tmp/` can be left out; everything
else in `data_dir` is needed. Also copy `artifacts/access.json` somewhere outside the volume
whenever it changes, as a snapshot's copy may grant a reader removed since.

The bucket holds the only copy of the data, so turn on its versioning too (S3 Versioning, with a
lifecycle rule that expires noncurrent versions after a few weeks), or the provider's object
backups. A version overwritten or removed by mistake, or by a restore, can then be recovered.

**Restoring** after the writer's volume is lost, from the bucket and the latest snapshot:

1. Put the snapshot's `data_dir` on the new writer's volume.
2. Put back the dataset restrictions as they were when the writer was lost, before it starts.
   They are in `artifacts/access.json` ([Private data](authentication.md#private-data)), and
   the snapshot's copy is as old as the snapshot: a reader removed since would read again, and
   a dataset restricted since would be served to everyone. Replace it with the copy kept
   outside the volume (see Backups). Without a current copy, restrict every dataset to
   operators: write an entry for each dataset folder under the bucket's `catalog/<kind>/`,
   `"<dataset id>": {"mode": "restricted", "readers": []}`. Keep the writer off public traffic
   until each dataset is set again with `PUT /datasets/{id}/access`: its readers, or
   `{"mode": "unrestricted"}` for a public one.
3. Copy `catalog/vectors/` and `catalog/tables/` under the bucket's prefix to another prefix,
   or note the time to find their bucket versions by. The writer can write before step 5: it
   recovers jobs at startup, and a schedule or a pipeline delivery can write to a table. A
   table fed by a pipeline has no provider to fetch it from again. GeoService 0.2.0 and
   earlier named a table's files by their rows' time, not by when they were written, so a late
   delivery's file can sort before the one it replaced, and the refusal in step 6 misses it.
   Before step 4, check every table dataset whose folder holds a Parquet file besides the one
   its record names, as step 6 describes, and choose the file to keep by its rows or its
   modification time, not by its name.
4. Start the writer once with `GEOSERVICE_TAKE_OVER_WRITER_LEASE=1`. The lease in the bucket is
   the lost writer's, so it is refused without the setting. If the lost writer had stopped
   cleanly, its lease holds a digest of its newer records, which the setting never overrides:
   delete `writer.json` under the bucket's prefix first, the deliberate choice to start from
   the snapshot's records.
5. Fetch again every vector dataset updated after the snapshot, and every table dataset once
   step 6 has brought its newest file back under its recorded name. A record that names a
   removed file is left out of the listings and the catalog until then. Raster records are
   brought into step with their stores at startup. A start with the takeover setting keeps the
   newer files no restored record names, the only copy of data the provider may no longer
   serve; restart without the setting only after the fetches, as that start removes them.
6. A table dataset whose restored record does not name the newest Parquet file in its folder
   refuses every write, its fetch and its pipeline's deliveries: the recorded file was removed,
   or is still there but older. The refusal names the files. Each write merges into the file
   before it, so the newest holds the table's values as of the loss, but it may be from a write
   the lost writer had not finished recording, which no caller was told had succeeded. Keep it
   to keep that write's rows, or keep the one before it to leave them out: move the file you
   keep to the recorded name and remove every newer one; the next write merges into it. Then
   check its periods (`GET /tables/{id}/rows`) against the copy before the restore counts as
   done, and keep the copy until every table is whole.

**Providers.** The writer lease needs a bucket that refuses a create-only write when the object
exists and a write whose ETag no longer matches. These passed the S3 tests:

| Provider | Version or region | Endpoint |
| -------- | ----------------- | -------- |
| RustFS | 1.0.7 (CI) | self-hosted |
| AWS S3 | `eu-west-2` | none (the default) |

To test another provider, create an empty bucket with a rule that expires objects after a
day, as the tests leave their prefixes behind. Set these in `.env`, then run
`make test-s3-hosted`:

```bash
GEOSERVICE_TEST_S3_BUCKET=
GEOSERVICE_TEST_S3_ENDPOINT=          # empty for AWS S3
GEOSERVICE_TEST_S3_REGION=
GEOSERVICE_TEST_S3_ACCESS_KEY_ID=
GEOSERVICE_TEST_S3_SECRET_ACCESS_KEY=
```
