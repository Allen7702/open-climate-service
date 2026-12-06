# Authentication and authorization

This note records how Open Geo Service authenticates callers and decides what they may do. The first four steps
of the [order of delivery](#order-of-delivery) are in place, with operator grants from the fifth:
named tokens, tiers and the route table, web interface sign-in, optional gating of reads, and
OIDC sign-in, configured as described in [Authentication](instance_guide.md#authentication). The
rest is design.

## The principle

Open Geo Service is a resource server, not an identity provider. It never stores a password. Identity comes
from outside: named tokens for machine clients, an OIDC provider for people, and, when a DHIS2
app needs it, a trusted DHIS2 route. Authorization, ownership and audit stay inside Open Geo Service, decided
once, in one middleware, over one table of routes.

Authentication stays optional. It is on when at least one token or OIDC provider is configured,
and off otherwise:

- **Off:** no credential is checked and tiers are not enforced. Every request runs as `anonymous`,
  which only labels records. Read-only mode still applies. This is today's behaviour, and right
  for a laptop.
- **On:** a request without a valid credential is `anonymous` and gets the public tier only.

## Who calls Open Geo Service

Identity and permission are separate. A **principal** says who is calling; a **tier** says what
that principal may do. Every principal is granted exactly one tier.

| Caller | Credential | Principal id |
| --- | --- | --- |
| Anyone | none | `anonymous` |
| Machine client: CAPS, a script, a cron job | a named static token | `token:<id>` |
| Person, in the web interface or an openEO client | an OIDC token, or a session after sign-in | a local id mapped from the provider's issuer and subject |
| App inside DHIS2, when one needs it | a DHIS2 route's secret | `route:<id>` |
| The scheduler and pipeline runner | none; they run inside Open Geo Service | `service:scheduler`, `service:pipeline-runner` |

Usernames and email addresses are never principal ids: they change, and they are not unique
across providers.

## Tiers and the route table

Every method and path belongs to exactly one tier, listed in one table in the code.

| Tier | Covers |
| --- | --- |
| public | STAC, Zarr and Icechunk reads, PMTiles, thumbnails, `GET /datasets`, data sources, features, processes, workflows (`GET /process_graphs`), openEO capabilities, `/credentials/*`, the HTML pages, the API reference |
| authenticated | `POST /result`, batch jobs (`POST /jobs`, starting, listing and deleting them), storing and deleting workflows (`PUT` and `DELETE /process_graphs`) |
| operator | ingestion, sync, feature refresh, schedules, pipelines, export delivery, every `/manage` route |

Built-in and plugin workflows stay visible to everyone. A workflow stored through the API belongs
to its owner and is listed only to its owner and to operators. A stored workflow cannot take the id
of a built-in or plugin workflow unless an operator stores it. Such a workflow then replaces the
built-in for operators and for the pipelines that run it; other callers still reach the built-in.

A batch job whose `save_result` names a `dataset_id` writes into a managed dataset and publishes it,
so it needs an operator token like ingestion does. The route table cannot see an option inside the
job body, so the managed write checks the job owner's tier.

The table fails closed. A route the application serves that the table does not list, such as a
new plugin route or form endpoint, gets the operator tier, and a test over every route the
application serves fails until it is listed. The test covers routes left out of the OpenAPI
document, such as the pipeline form's lookups. A path no route serves is answered `404`.

Read-only mode is a separate check over the same table. It refuses every route above public,
except `POST /result`, which it lets through because computing a result changes nothing. It never
changes a route's tier. With authentication on, `POST /result` still needs the authenticated
tier. Only with authentication off is it open to anyone, as public read-only instances serve the
openEO Web Editor today.

Reads stay public by default. A private deployment gates them with `authentication.require_for_read`:
every public route then needs the authenticated tier, except the few a client needs to find out
how to sign in (openEO discovery, `/credentials/*`, the API reference, `/health`, `/me`,
`/account` and sign-in itself). `GET /` is both: openEO capabilities stay public, and the landing page, which
lists the catalogue, is gated. The table's tiers do not change, so read-only mode, which reads
them, still serves reads to a token.

Responses to a signed-in caller, and every response while reads are gated, are marked
`Cache-Control: private`, added in front of any caching a route sets itself. A browser still keeps
what the route allows, and a caching proxy in front does not serve one caller's answer, such as
their own stored workflows, to another.

Whether reads are gated or not, a signed-out browser asking for a page it cannot open is sent to
sign in and brought back, rather than shown the JSON refusal a client gets.

The STAC catalog and collections then declare their schemes with the STAC Authentication
extension (v1.2.0), and mark the links and assets on this instance with `auth:refs`: `bearer`
always, `basic` when named tokens are configured, and an `openIdConnect` scheme for each OIDC
provider, pointing at its discovery document. Basic carries the token id and secret, which QGIS,
GDAL and STAC Browser can send; bearer carries a token's secret or a provider's access token.
STAC Browser offers a sign-in from its own `authConfig`, not from the catalog's schemes, so it is
deployed with `authConfig` set to http basic or to the provider's `openIdConnect` scheme. The
web interface and its map viewer read with the session cookie, since their requests are
same-origin. Advertising a scheme does not make every reader send the credential: until signed
links exist (see [Private data](#private-data)), a reader that cannot send a header cannot load
the Zarr, PMTiles and GeoParquet assets.

## Where it is enforced

One ASGI middleware decides every request before the application reads the request body. It
finds the credential, resolves the principal, applies read-only mode, and compares the
principal's tier with the route's. A missing or invalid credential gets `401` with
`WWW-Authenticate: Bearer`, and a principal without the tier gets `403`. An OIDC token whose
provider cannot be reached to check it gets `503`, so a client keeps the token and retries. Routes never check
credentials themselves.

The middleware sits inside CORS, so a `401` or `403` still carries the headers a browser needs to
read it, and it lets `OPTIONS` preflights through. A middleware is used rather than a FastAPI
dependency because a dependency runs after the body has been read: an unauthenticated client
could upload a large payload before its `401`, and a route added later would be unprotected
unless someone remembered the dependency.

Checks that depend on who owns a record, such as deleting a job, run in the service layer.

## Machine clients: named tokens

Each machine client gets its own token, listed in `geoservice.yaml` with the secret in the
environment, the same way `dhis2_connections` holds DHIS2 tokens:

```yaml
authentication:
  tokens:
    - id: caps
      token_env: GEOSERVICE_CAPS_TOKEN
      tier: operator
    - id: national-sync
      token_env: GEOSERVICE_SYNC_TOKEN
      tier: operator
```

A client sends `Authorization: Bearer <secret>`. The token id is stable and not secret, and it is
written to every record the client creates, so CAPS and a script are told apart in job and
delivery history. Secrets are compared in constant time and never logged. Open Geo Service refuses to start
when two ids or two secrets repeat, or when a secret is shorter than 32 characters. The principal
appears in audit records and in structured request logs, and repeated authentication failures
are logged at a limited rate.

openEO clients use `GET /credentials/basic`, with the token id as the username and the secret as
the password. Open Geo Service checks the pair and returns the same secret as `access_token`; it mints no
second token and keeps no session. The client then sends `Authorization: Bearer basic//<secret>`,
which Open Geo Service maps to the same `token:<id>` principal as a bare `Bearer <secret>`. The openEO Python
client and Web Editor work unchanged.

Named tokens are permanent. They remain the credential for machine clients after OIDC ships.

## The web interface

The pages post plain HTML forms, which cannot send a bearer header, so the web interface has a
sign-in page. It takes a token once and sets a session cookie marked `HttpOnly`, `Secure` and
`SameSite=Lax` that holds a random session id, never the secret. Sessions are kept in memory, so a
restart signs everyone out; a session also ends after 8 hours, at sign-out, or when its token is
removed or given a new secret. An expired or unknown cookie counts as no credential and is
cleared, rather than refused, so it cannot lock the browser out of the pages.

Sign-in is offered only over HTTPS or on `localhost`, where the token does not travel in clear.
A write made with the cookie must come from the instance's own pages: its `Origin`, scheme, host
and port, must be the one the request addressed or `GEOSERVICE_BASE_URL`'s, or, without `Origin`,
`Sec-Fetch-Site` must say `same-origin`. The middleware checks this before reading the body, which a CSRF token in the
form would need. `GET /credentials/basic` answers only a `Basic` credential, so a signed-in page
cannot read the secret back.

Signed out, or signed in below the operator tier, the pages stay readable and their action panels
say they need an operator's sign-in.

The cookie serves only the Open Geo Service interface on its own origin. A client on another origin, such as a
browser app or the openEO Web Editor, sends a bearer token. Cross-site cookies, which would need
`SameSite=None`, wait until a real client needs them.

## People: OIDC

Providers are listed in configuration and advertised at `/credentials/oidc`, so openEO clients
discover them. Open Geo Service validates each token's signature against the provider's published keys, along
with the issuer, the audience, the expiry and the token type; it accepts JWT access tokens, not
opaque ones. Since providers mark an access token apart from an ID token in different ways, each
provider names its rule: RFC 9068 by default, or the shape Keycloak or DHIS2 2.43 gives its tokens.
A person is the principal `oidc:<issuer>#<subject>`, the same whether they arrive with a bearer
token or sign in to the web interface, where the authorization code flow with PKCE, tied to the
browser that started it by a short-lived cookie, ends in the same session cookie as a token's
sign-in. A person gets the authenticated tier, or the operator tier when the provider's
`operators` lists their subject. The list is read at startup and checked on every request and
whenever one of their batch jobs runs, so removing a subject takes effect at the next restart, for
a job recovered then too. A provider's role or authority claims grant nothing: the DHIS2 2.43 tokens we
tested carry none, and an explicit list is the simplest rule an operator can check. The id is opaque to
callers; CHAP should agree on the same form before either service stores OIDC owners.

Signing out ends the provider's session too. Signing in here started it, and left open, the next
sign-in in the same browser goes through as the same person without a password, which on a
shared computer makes the next person the previous one. The session keeps the ID token from
sign-in, and sign-out sends the browser to the provider's `end_session_endpoint` with it (OpenID
Connect RP-Initiated Logout), using the provider entry the person signed in through, whose client
the token was issued to. A provider's `sign_out_url` replaces the advertised endpoint. Use
it when the provider's endpoint fails, as in DHIS2 2.43.2. The browser goes to the configured
URL as written, without the ID token.
A provider with neither endpoint keeps its session. Ending the provider session also signs the
person out in their other tabs on that provider. Setup is in the
[instance guide](instance_guide.md#authentication). [DHIS2-22635](https://dhis2.atlassian.net/browse/DHIS2-22635)

| Deployment | Identity |
| --- | --- |
| Laptop | none; authentication off |
| Small team, scripts, CAPS | named tokens |
| DHIS2 2.42 or later | DHIS2 as the OIDC provider, or a shared institutional provider |
| DHIS2 already behind a national provider | that provider directly |
| No DHIS2, or cloud | any OIDC provider |

DHIS2 from 2.42 is a full OIDC provider. Without a configured keystore it generates a new signing
key at every start, which invalidates every token, so a production DHIS2 used this way needs a
persistent keystore.

DHIS2 2.43 allows only the authorization code and refresh token flows on a client, so a headless
openEO client cannot sign in against it with the device flow; scripts keep using named tokens, or
a provider with the device flow.

DHIS2 is an identity source, never a dependency. Open Geo Service runs without DHIS2, and signing in through
DHIS2 never implies the right to operate the service: the operator tier comes only from the
provider's `operators` list.

## Apps inside DHIS2

An app running inside DHIS2 can reach Open Geo Service through a
[DHIS2 route](https://docs.dhis2.org/en/develop/using-the-api/dhis-core-version-master/route.html)
(`/api/routes/{id}/run/**`) without a second login. The call stays on the DHIS2 origin, so it
needs no CORS setup, and Open Geo Service can stay on an internal network.

A route is not the general way into Open Geo Service:

- **Methods.** From 2.41, `GET`, `POST`, `PUT`, `PATCH`, `DELETE` and `HEAD`; 2.40 only `GET`
  and `POST`.
- **Timeouts.** A call fails when the upstream sends nothing for 5 seconds, or at most 60 with the
  route's `responseTimeoutSeconds` (from 2.40.10 and 2.41.6). The limit applies to every pause in
  the response, the body included, and a transfer is capped at 5 minutes. Synchronous sync, large
  `POST /result` requests, most of openEO and data delivery cannot be assumed to work through it.
- **Range requests.** `Range`, `Content-Range`, `Accept-Ranges` and `Content-Length` pass through
  from 2.42.8, 2.43.4 and 2.44.0. Earlier patches on those branches, and all of 2.41 and 2.40,
  return the whole file with status 200 and no size, which the Zarr, PMTiles, GeoParquet and
  Icechunk readers in the map clients cannot use.
- **Query strings.** Versions before 2.41.12, 2.42.8, 2.43.4 and 2.44.0 decode the query string
  before forwarding it, so an encoded `+`, `&` or `#` in a value changes the request.
- **Cost.** Each call holds a DHIS2 request thread until Open Geo Service answers, and writes an
  audit entry in DHIS2. A map view reads tens to hundreds of tiles or chunks.

So tiles and chunks are read directly from Open Geo Service unless a deployment runs a version
with the range fix and has measured the load. Route support will be built when the first DHIS2
app names the operations it needs, and scoped to those operations. Until then, a deployment that
only DHIS2 calls can keep Open Geo Service on the internal network, as CHAP does.

When it is built:

- The route adds a secret header through its `api-headers` authentication, and a custom DHIS2
  authority controls who may run it.
- The secret identifies the principal `route:<id>`, whose tier is set in Open Geo Service.
- DHIS2 sets `X-Forwarded-User` to the signed-in user and drops one sent by the client. Open Geo
  Service records it as the acting person for audit, but only after the secret matches: on its
  own the header is trivially forged and is ignored.
- Records created through a route belong to `route:<id>`, never to the forwarded username.
- Links in STAC documents and dataset responses must lead back through the route. They are
  absolute URLs today, and DHIS2 sends no `X-Forwarded-Prefix`, so either Open Geo Service emits
  links relative to the request path or the app rewrites the base URL.

## Ownership and audit

Batch jobs and stored process graphs record the principal that created them. Listing, reading
and changing them is limited to the owner unless the caller has the operator tier, and so is
running a stored process graph by id; another principal's records are answered `404`, as if they
did not exist. A job's result files follow the same rule: they are the owner's, not anyone's
with the link. Pipeline runs and derived datasets, which no client starts, can run every stored
process graph. Records from before owners were recorded, or stored while authentication was
off, have none, and only operators reach them. `GET /me` reports the caller, and `GET /account`
what the caller may do: their tier, and whether actions are closed to them and why (read-only, or
not signed in).

Pipeline runs, delivery records and dataset updates are reached only with the operator tier, so
ownership does not limit them. A run records who started it, as `started_by`: the caller of a run
by hand or a retry, or `service:pipeline-runner` for a dataset update. Only operators see it; a
run's status stays readable wherever reads are. A person who starts a run is recorded by name
too, as `started_by_name`, which the runs table shows. How a caller authenticated will follow for
audit.

The scheduler and the pipeline runner act as service principals, so an unattended delivery is as
attributable as one started by hand. The credentials Open Geo Service uses for upstream sources and DHIS2
connections are unchanged.

## Private data

An operator can restrict any dataset, a raster, a feature collection or a table, to named readers
(`PUT /datasets/{id}/access`). Operators always read it; the readers are principal ids as `GET /me`
gives them. Anyone else sees only its id and title, in the catalog and in the `restricted` list of
`/datasets` and `/features`, and is refused everything else: `401` before signing in, `403` after.
So a restricted dataset's id and title are public; choose them accordingly. The policy belongs
to the dataset id, so every version, sync and republish keeps it, and it can be set before
anything is ingested under the id, so the first version is never public. It lives beside the
records, in `artifacts/access.json`. Reads stay gated for the whole instance as before
(`require_for_read`); a restriction narrows them further for one dataset.

One check, `refusal` in `ingestions/access.py`, a function of the caller and a dataset id, decides
every read, so a proxy's check endpoint or a bucket credential issuer (CLIM-2054) can ask it too.
It is asked of the reader of the work being done:

- a request is read as its caller: every route that names a dataset in its path (`/datasets`,
  `/zarr`, `/icechunk`, `/features`, `/tables`, openEO `/collections`), the dataset's folder under
  `/stac`, `load_collection` and `load_features`, and MCP, whose tools call those routes. The openEO
  `/collections` listing leaves out what the caller may not read, since an openEO collection has no
  id-and-title form. An ingestion or sync job's details (`/ingestions/jobs/{id}`) are checked
  against the dataset it writes;
- a batch job is read as its owner, with the owner's current grants, so a job recovered after its
  owner lost access can no longer read the dataset;
- the instance's own work (the scheduler, the pipeline runner, the catalog writer) reads everything.

A result keeps the restrictions of the data it was made from, as they are now. A job notes every
dataset it loads (`load_collection`, `load_features`), and its results are served only to a
caller who may read every one of them under their current policies, so restricting an input
later, or removing a reader, withdraws the results already held. Carrying such data to others is
refused while any input is restricted, for operators too (`refuse_carrying`): publishing a result
to a dataset, rendering an export, delivering a saved export, and a pipeline's dry run, which
stops before rendering, so the destination receives nothing. A stored dry run records what it
loaded, failed or not, and shows more than whether it passed (its values, periods, sample,
destination report and error message) only to who may read every one of them. A job or dry run that recorded no inputs, from before they were noted, is held to every
restricted dataset. Delivery to an outside system comes with
the first one that needs it, with a decision per pipeline and connection, and an output's readers
no wider than its inputs'.

The written catalog stays one set of files for every reader, and lists every published dataset.
A restricted one is marked with the STAC Authentication extension: its `child` link and its
collection's links and assets carry `auth:refs`, and its README entry says it is restricted. Its
folder, `catalog/{kind}/{id}/`, is served through the check only. Answers to signed-in
callers are marked `Cache-Control: private`, as [Tiers and the route table](#tiers-and-the-route-table) says.

A restriction would admit everyone while authentication is off, since every caller then has the
operator tier. So setting one is refused then, and an instance with restricted datasets refuses to
start without authentication.

Browser map readers and object storage come later. Signed links work in QGIS, Python and browser
readers alike, where a cookie serves only the Open Geo Service web interface: a Zarr store gets one
signed path prefix, carried in the path because Zarr clients build chunk URLs by appending to the
store path and drop a query string, and PMTiles, GeoParquet and thumbnails get short-lived signed
URLs. A bucket gets the prefix-scoped credentials described in CLIM-2054. A STAC Browser on the
instance's own origin sends the session cookie, so it shows a restricted collection's thumbnail
to its readers without them.

## Limits

Authentication alone does not protect a shared server. The design also calls for a size limit on
`POST /result`, a cap on concurrent batch jobs per principal, and a rate limit on ingestion. These
apply per IP address to anonymous callers and per principal once identity exists.

## Order of delivery

Each step ships on its own and is useful alone; no later step redoes an earlier one.

1. Principals and tiers, the route table, the middleware, named tokens, the openEO basic exchange,
   and owners on jobs and stored process graphs.
2. Web interface sign-in with a session cookie and an origin check on its writes.
3. Optional gating of reads, advertised in STAC.
4. OIDC and per-person ownership. Signing in through the provider and validating its tokens
   use an established library, such as Authlib, rather than code of our own; the session
   handling from step 2 is reconsidered then, to keep one mechanism.
5. Operator grants for people, then per-principal quotas (CLIM-2074).
6. Per-dataset access: restricted reads and private results, then signed links.
7. DHIS2 routes, for the operations the first DHIS2 app names.

## Open questions

- Whether a provider's role or authority claims should grant the operator tier too, once a
  deployment's provider carries them.
- Which DHIS2 versions the target countries run.
- Whether a DHIS2 app should read tiles and chunks through a route once it runs a version with
  the range fix, or keep reading them directly.
- Whether any kind of deployment should gate reads by default.
