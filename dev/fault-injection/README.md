# Fault injection for click-testing

A local [WireMock](https://wiremock.org/docs/) server that sits between the sidecar (or the extension) and the servers they call, so you can make those servers fail on demand: rate limits, outages, stalls, slow bodies and dropped connections. Everything passes through to the real server until you turn a scenario on, so sign-in and browsing work normally in between.

It covers:

- **Schema Registry** behind a Direct connection (the sidecar's Schema Registry proxy, its status check, and schema fetches when the message viewer decodes records).
- **Confluent Cloud sign-in and control plane** calls the sidecar makes: token refresh, session checks (`check_jwt`), the organization, environment, cluster and compute pool lists, and control plane requests it proxies for the extension.
- **The extension's own calls**: the Confluent Cloud status poll and project scaffolding. These scenarios (`status-*` and `scaffold-*`) can't be used yet, because they need an extension change that isn't published.

Kafka traffic and Confluent Cloud data plane traffic (consume, produce, Flink statements) don't go through it.

## Requirements

- Docker, `curl`, `jq`, VS Code's `code` command, `openssl` (only for `fault.sh cert`), and `java` (only for `fault.sh trickle-headers`).
- For Schema Registry scenarios: the local Kafka and Schema Registry the extension starts (**Local** in the Resources view, then **Start Local Resources**), or any other Schema Registry you can reach.

## Build the sidecar under test

Follow [Clicktesting the VS Code extension against the sidecar](https://github.com/confluentinc/vscode/blob/main/docs/CONTRIBUTING.md#clicktesting-the-vs-code-extension-against-the-sidecar) in the extension's repo. It covers building the native executable, copying it into the extension, and building the extension. For the changes these scenarios exercise:

- **Check out the top of the stack.** #553-#561 are chained pull requests, and [#561](https://github.com/confluentinc/ide-sidecar/pull/561) includes all of them. Its branch doesn't have this folder, so you need two checkouts:

  ```
  git fetch origin djs/ccloud-check-jwt-polling djs/fault-injection
  git checkout --detach origin/djs/ccloud-check-jwt-polling
  git worktree add --detach ../ide-sidecar-faults origin/djs/fault-injection
  sdk env install   # the GraalVM version in .sdkmanrc
  ```

  Build the sidecar in the first one. Run `fault.sh` from `../ide-sidecar-faults/dev/fault-injection`.
- **In a fresh clone of the extension, run `npm ci`, then `mkdir -p bin`** before copying the executable. Without the folder, `cp` creates a file named `bin`, and the build fails.
- **Set `.versions/ide-sidecar.txt` to `v0.275.0`**, the version this build reports.
- **Skip the OpenAPI and GraphQL steps.** Only the version number in the spec changes.
- **Launch the extension from a shell**, as below, instead of with F5, so it gets the env vars the Confluent Cloud scenarios need.

### Launch it

Quit VS Code and stop any running sidecar (`pkill -f ide-sidecar`). A sidecar that's already running keeps the environment it started with, and the extension reuses it if its version matches. Then, from `ide-sidecar-faults/dev/fault-injection`:

```
./fault.sh up
eval "$(./fault.sh env)"
code --user-data-dir /tmp/vscode-faults \
  --extensionDevelopmentPath=<vscode checkout>/out \
  --disable-extension confluentinc.vscode-confluent
```

`--user-data-dir` starts a separate VS Code instance. Without it, `code` can open a window in one that's already running, which doesn't see the env vars. Open the Confluent view to start the sidecar.

When you're done, run `./fault.sh down`, quit that VS Code, and run `pkill -f ide-sidecar`, so no sidecar is left pointing at WireMock.

### Check which sidecar is running

`pgrep -fl ide-sidecar` should show `<vscode checkout>/out/ide-sidecar-0.275.0-runner`. The version alone doesn't tell builds apart, since a build of `main` can report the same one (v0.275.0 did). Compare the file with the one you built:

```
shasum -a 256 <vscode checkout>/out/ide-sidecar-*-runner <#561 checkout>/target/ide-sidecar-*-runner
```

### Compare with `main`

You can run the scenarios against a build of `main` too, to see the old behavior. Build `main` the same way, set the extension's `.versions/ide-sidecar.txt` to the version in `main`'s `.versions/ide-sidecar-version.txt`, and relaunch as in [Launch it](#launch-it). For example, on the Schemas view, with `main` at v0.275.0:

| Scenario | `main` (v0.275.0) | #561 |
| --- | --- | --- |
| `sr-429-short` | Ignores `Retry-After: 5`: 4 requests in about 6s, then the 429 | 4 requests 5s apart, then the 429 after about 15s |
| `sr-429-long` | Ignores `Retry-After: 30`: 4 requests in about 4s | Fails at once, after 1 request |
| `sr-stall` | Waits the full 25s | A 504 at 20s |
| `sr-error-429-trickle` | Still waiting after 90s | A 429 at 20s |

## Commands

Run `./fault.sh help` for the full list.

| Command                 | What it does                                                                         |
| ----------------------- | ------------------------------------------------------------------------------------ |
| `./fault.sh up`         | Starts WireMock on `localhost:26640` (HTTPS on `26641`), passthrough only. If it's already running, turns every scenario off. |
| `./fault.sh sr <url>`   | Passes Schema Registry traffic to `<url>`. `up` finds the extension's local one.      |
| `./fault.sh env`        | Prints the env vars that point the sidecar and the extension at WireMock.             |
| `./fault.sh list`       | Lists the scenarios.                                                                  |
| `./fault.sh <scenario>` | Turns a scenario on, replacing any that are on. Name several to combine them.         |
| `./fault.sh reset`      | Turns every scenario off.                                                             |
| `./fault.sh log [text]` | Shows recent requests (time, method, URL, status, ms, scenario, auth scheme).         |
| `./fault.sh count [text]` | Counts recent requests by method and path, with the first and last time.            |
| `./fault.sh clear`      | Empties the request log. Clear it before each check, so counts start at zero.         |
| `./fault.sh down`       | Stops WireMock.                                                                       |

Set `FAULT_PORT` and `FAULT_HTTPS_PORT` to use other ports, and `FAULT_CONTAINER` too if you want a second WireMock running alongside the first.

## Schema Registry scenarios (Direct connection)

1. Launch the extension as in [Launch it](#launch-it), then start the local Kafka and Schema Registry from it.
2. `./fault.sh up`. It prints the Schema Registry it found, or run `./fault.sh sr http://localhost:<port>`. Find the port with `docker ps`.
3. In the extension, add a Direct connection:
   - **Kafka:** the local cluster's bootstrap server (copy it from the local Kafka cluster in the Resources view), with SSL off.
   - **Schema Registry URL:** `http://localhost:26640`. Add any username and password to check that credentials are sent on retries: the `AUTH` column in `./fault.sh log` shows `Basic`.
4. Produce a few records with a schema to a new topic while no scenario is on.
5. Turn a scenario on, then open the topic in the message viewer or browse the connection's schemas.

**Schema fetches are cached.** Once the sidecar has fetched a schema, it never asks for it again, and a failed fetch is retried only after 30s. Turn the scenario on before the first time you open a topic, and for each new check, register a new schema (or a new version) and produce with it.

**Status check:** The Direct connection's status check (`GET /schemas/types`) isn't faulted by the `sr-*` scenarios, so the connection stays usable while they're on. `sr-check-429` faults only the status check.

**HTTPS:** to check retries over TLS, run `./fault.sh cert` and point the Direct connection at `https://localhost:26641`. Use the saved certificate as a PEM truststore, and turn off hostname verification (WireMock's certificate isn't issued for `localhost`).

### Checking how many requests a schema fetch made

```
./fault.sh clear
# open the topic in the message viewer
./fault.sh count /schemas/ids
```

Each schema ID should appear at most 4 times (the first try plus 3 retries), and not again for 30s, however many records use it. `./fault.sh log /schemas/ids` shows each request with its time, so you can check the waits between them. When a connection is reset, Java's HTTP client sends a GET a second time on its own, so each attempt can show up twice.

## Confluent Cloud scenarios

The sidecar reads each Confluent Cloud URL from a setting that an env var can override, and the extension passes its own environment to the sidecar it starts. So you launch VS Code from a shell with the env vars set.

1. Launch the extension as in [Launch it](#launch-it).
2. Sign in to Confluent Cloud. The requests appear in `./fault.sh log`.
3. Turn a scenario on.

These are the variables `./fault.sh env` sets:

| Env var                                                     | Points at WireMock instead of                                   |
| ----------------------------------------------------------- | ---------------------------------------------------------------- |
| `IDE_SIDECAR_CONNECTIONS_CCLOUD_ID_TOKEN_EXCHANGE_URI_PROD`  | `https://login.confluent.io/oauth/token` (sign-in and token refresh) |
| `IDE_SIDECAR_CONNECTIONS_CCLOUD_CONTROL_PLANE_TOKEN_EXCHANGE_URI` | `https://confluent.cloud/api/sessions`                        |
| `IDE_SIDECAR_CONNECTIONS_CCLOUD_CONTROL_PLANE_TOKEN_CHECK_JWT_URI` | `https://confluent.cloud/api/check_jwt`                      |
| `IDE_SIDECAR_CONNECTIONS_CCLOUD_DATA_PLANE_TOKEN_EXCHANGE_URI` | `https://confluent.cloud/api/access_tokens`                    |
| `IDE_SIDECAR_CONNECTIONS_CCLOUD_RESOURCES_*_URI`             | the organization, environment, cluster, Schema Registry and compute pool lists on `https://confluent.cloud/api/...` |
| `IDE_SIDECAR_CONNECTIONS_CCLOUD_CONTROL_PLANE_BASE_URL`      | `https://api.confluent.cloud` (control-plane requests the sidecar proxies for the extension: Flink artifacts, compute pools). It points at WireMock's root, since the sidecar keeps only this URL's host. |
| `CONFLUENT_VSCODE_CCLOUD_STATUS_API_URL` (no effect yet)     | `https://status.confluent.cloud/api/v2/summary.json`             |
| `CONFLUENT_VSCODE_SCAFFOLDING_SERVICE_URL` (no effect yet)   | `https://api.confluent.cloud` (project scaffolding)              |

These stay on the real servers, so sign-in works:

- The browser sign-in page (`login.confluent.io/oauth/authorize`). Only the browser talks to it.
- The login realm lookup for single sign-on. The native sidecar reads its URL when the executable is built, so an env var can't change it.
- Kafka, Schema Registry and Flink endpoints in Confluent Cloud. Their hosts come from API responses.

Notes:

- Quit any other VS Code first. The sign-in callback is a `vscode://` link, and macOS can hand it to any running VS Code, which leaves the test window stuck at "(No connection)".
- A test VS Code left running by Playwright can hold the sidecar's port (26636). Check with `lsof -nP -iTCP:26636 -sTCP:LISTEN` before launching.
- To refetch Confluent Cloud lists, use "Refresh Connection" on the Confluent Cloud row. The Resources view's own Refresh doesn't refetch them.
- Only production Confluent Cloud is covered. The token URL variable is the `PROD` one.
- The extension sets some sidecar env vars itself, which override the shell's: `IDE_SIDECAR_CONNECTIONS_CCLOUD_BASE_PATH` (it passes the shell's value through), `QUARKUS_LOG_FILE_*`, `VSCODE_VERSION`, `VSCODE_EXTENSION_VERSION`.
- Token refreshes start 70-90% of the way through a token's lifetime: about 3.5 to 4.5min after sign-in or the last refresh, for a 5min token. Turn a `ccloud-refresh-*` scenario on after signing in, then wait. They fault only refreshes (`grant_type=refresh_token`), so signing in still works while one is on.
- `./fault.sh count oauth/token` shows how many refreshes were sent.

## Scenarios

"Should see" is what the change under test is meant to do. Times are approximate.

### Schema Registry

| Scenario | What it fakes | Exercises | What you should see |
| --- | --- | --- | --- |
| `sr-429-short` | 429 with `Retry-After: 5`, forever | #555 | **Schemas:** retries 5s apart, then a 429 "asked to retry after 5s, but retries ran out" after about 15s (4 requests). **Message viewer:** one wait of 5s, then "asked to retry after 5s, but only ...s were left, too little to wait 5s and send again", since a schema fetch gets 10s. |
| `sr-429-long` | 429 with `Retry-After: 30`, forever | #555 | Fails at once with "asked to retry after 30s, but the longest allowed wait is 20s" (1 request). |
| `sr-429-no-retry-after` | 429 with no `Retry-After`, forever | #554 | Up to 4 requests with growing waits, then the 429. **Message viewer:** the raw record with the error on every record, and no more requests for that schema ID for 30s. |
| `sr-429-then-ok` | 2 requests get 429 with `Retry-After: 2`, then passthrough | #555 | Succeeds after about 4s. |
| `sr-503` | 503 with `Retry-After: 5`, forever | #555 | Same as `sr-429-short`, with a 503. |
| `sr-stall` | Answers after 25s | #554, #555 | **Schemas:** 504 "Schema Registry didn't respond within 20s". **Message viewer:** "Read timed out" after 10s. |
| `sr-trickle` | Sends each answer in 10 pieces over 30s | #555 | Gives up at the same points as `sr-stall`: 20s for the proxy, 10s for a schema fetch. |
| `sr-error-404-trickle` | 404 whose error body arrives in 10 pieces over 30s | #555 | **Schemas:** a 404 at about 20s, not a timeout: the deadline cuts off the body, and the status is kept. |
| `sr-error-429-trickle` | 429 with `Retry-After: 5` whose error body arrives in 10 pieces over 30s | #555 | **Schemas:** a 429 "asked to retry after 5s, but its deadline passed" at about 20s, after 1 request (the 20s deadline has passed, so no retry). |
| `sr-decode-429` | 429 with `Retry-After: 5` on schema lookups by subject (what decoding a record sends); the plain schema fetch passes | #555 | **Message viewer:** the record shows a schema error within about 10s of decoding starting, and later records with that schema ID come from the cache (no new lookups for 30s). |
| `sr-drop` | Resets the connection | #554 | **Schemas:** a 500 after up to 4 attempts. **Message viewer:** an error on every record, at most 4 attempts per schema ID, then none for 30s. |
| `sr-check-429` | 429 with `Retry-After: 30` on the status check only | #555 | Within 15s, the connection's Schema Registry shows failed with the "asked to retry after 30s" message. It recovers on the next check after `reset`. |
| `trickle-headers` (not a WireMock scenario) | Response headers arrive a byte every 500ms for 60s; run `./fault.sh trickle-headers` and point the Direct connection's Schema Registry URL at `http://localhost:26642`. The status check is answered at once, so the registry connects; `./fault.sh trickle-headers 60 all` trickles it too | #555 | **Schemas:** a 504 "Schema Registry didn't respond within 20s" at about 20s, not 60s. **Status check** (with `all`): the connection's Schema Registry shows failed at its own 15s deadline, not after 60s. The server's output shows each request it was still trickling when the sidecar gave up. |

### Confluent Cloud

| Scenario | What it fakes | Exercises | What you should see |
| --- | --- | --- | --- |
| `ccloud-check-jwt-stall` | `check_jwt` answers after 25s | #556, #561 | The connection stays connected. The sidecar gives up on each check at 20s, and logs one ERROR for the run of failed checks. |
| `ccloud-check-jwt-503` | `check_jwt` returns 503, forever | #558, #561 | The connection stays connected. |
| `ccloud-lists-stall` | Resource lists answer after 25s | #556, #558 | Each list gives up at 20s and isn't retried (timeouts aren't, so retries can't outlast the caller's own limit), so a view shows an error about 20s after it asks. The connection stays connected. |
| `ccloud-lists-429-short` | Resource lists return 429 with `Retry-After: 5`, forever | #557 | Requests wait at least 5s after each 429, with no burst when you browse several environments, then an error once the retries run out. |
| `ccloud-lists-429-long` | Resource lists return 429 with `Retry-After: 60`, forever | #557 | Fails at once, since 60s is more than a request's 40s budget. |
| `ccloud-lists-429-then-ok` | 2 list requests get 429 with `Retry-After: 2`, then passthrough | #557 | The lists load after a short wait. |
| `ccloud-lists-429-then-stall` | The environments list's first request gets 429 with `Retry-After: 25`, then every request answers after 45s | #557 | The retry starts 25-30s in and is cut off when the 40s budget ends: the environments fail at about 40s with "Ran out of the 40s retry budget for .../org/v2/environments (1 retry; last failure: localhost didn't respond within ...)", the budget's ERROR and one "Gave up on" WARN at that moment (plus the GraphQL layer's "Data Fetching Error" ERROR), and nothing logged for that request afterwards. |
| `ccloud-lists-502`, `-503`, `-504` | Resource lists return that status, forever | #558 | Retries with growing waits, then an error about 25-30s later. The connection stays connected. |
| `ccloud-lists-503-then-ok` | 2 list requests get 503, then passthrough | #558 | The lists load after the retries. |
| `ccloud-refresh-slow` | Token refresh answers after 30s | #560 | One refresh request in flight (`./fault.sh count oauth/token`), even while views refresh. Then the connection keeps working. |
| `ccloud-refresh-stall` | Token refresh answers 503 after 100s, without reaching the real server | #560 | Each refresh counts as failed at its 90s deadline, and the next one follows after a backoff. The connection shows "(No connection)" once its 5min token expires, until a refresh succeeds. The stub never forwards the refresh, so the real refresh token isn't rotated, and turning the scenario off lets the next refresh succeed. |
| `ccloud-refresh-503` | Token refresh returns 503, forever | #559 | Refreshes back off: 5s, then each wait 1.6 times longer, up to 60s. The connection shows expired once its token expires, then failed after 10 failed refreshes (or 10min). Run `reset` and sign in again to recover. |
| `ccloud-refresh-503-then-ok` | 2 refreshes get 503, then passthrough | #559 | The third refresh succeeds without signing in again. |
| `ccloud-refresh-429` | The next refresh gets 429 with `Retry-After: 5`, then passthrough | #557 | The refresh is retried after 5s and succeeds, and the connection keeps working. |
| `ccloud-proxy-stall` | Control plane requests the sidecar proxies (Flink artifacts, compute pools) answer after 25s | #556 | A 504 "localhost didn't respond within 20s" (WireMock's host) in the view, for example the Flink artifacts list. |

### The extension's own calls

**You can't use these yet.** They need an extension change that isn't published: today's extension ignores `CONFLUENT_VSCODE_CCLOUD_STATUS_API_URL` and `CONFLUENT_VSCODE_SCAFFOLDING_SERVICE_URL`, so its requests go to the real servers and the scenarios have no effect. The rest of this section applies once it does.

The status poll runs when the extension starts, then every 2min. Its failures go only to the extension log. Scaffolding runs from **Generate New Project** in the Help Center. Apply scenarios use the "Kafka Client In Go" template.

| Scenario | What it fakes | What you should see |
| --- | --- | --- |
| `status-stall` | Status answers after 15s | Log: "Fetching Confluent Cloud status timed out after 10s" |
| `status-trickle` | Status sends its answer in 10 pieces over 15s | Same as `status-stall` |
| `status-503` | Status returns 503 | Log: "Failed to fetch Confluent Cloud status: 503 Service Unavailable" |
| `scaffold-ok` | A one-template list and a stub project, at once | "Save to directory", then "Project Generated" |
| `scaffold-list-stall` | The template list answers after 20s | "Project generation failed. Unable to list the templates. Listing project templates timed out after 15s" |
| `scaffold-list-trickle` | The template list sends its answer in 10 pieces over 20s | Same as `scaffold-list-stall` |
| `scaffold-list-503` | The template list returns 503 | "Project generation failed. Unable to list the templates. stubbed outage" |
| `scaffold-apply-stall` | Applying the template answers after 70s | "Template generation failed while performing scaffold service apply operation: Applying the template timed out after 60s" |
| `scaffold-apply-trickle` | Applying the template sends the ZIP in 10 pieces over 70s | "Template generation failed while downloading template files: Applying the template timed out after 60s" |
| `scaffold-apply-503` | Applying the template returns 503 | "Template generation failed while performing scaffold service apply operation: stubbed outage" |

## Adding a scenario

Each file in `scenarios/` holds a `description` and a list of WireMock [stub mappings](https://wiremock.org/docs/stubbing/). `fault.sh` gives each stub priority 1, so it wins over the passthrough stubs in `mappings/`, and tags it so `reset` can remove it. A stub can:

- Pass through after a delay: `proxyBaseUrl` plus `fixedDelayMilliseconds`. Use `"proxyBaseUrl": "SR_UPSTREAM"` for Schema Registry. `fault.sh` fills in the current upstream.
- Answer slowly: [`chunkedDribbleDelay`](https://wiremock.org/docs/simulating-faults/).
- Drop the connection: [`fault`](https://wiremock.org/docs/simulating-faults/).
- Fail a set number of times, then pass through: a [scenario](https://wiremock.org/docs/stateful-behaviour/) whose last state has no stub. `fault.sh` resets the state each time you turn scenarios on.

Response bodies live in `files/`.
