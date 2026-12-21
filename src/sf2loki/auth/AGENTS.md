# src/sf2loki/auth

`salesforce.auth_mode` selects `jwt_bearer` (default) or `client_credentials`. Both resolve through
the same `TokenProvider` / `AccessToken` shape, so no downstream client (Pub/Sub, REST/SOQL,
EventLogFile, Tooling) is affected by which mode is active. `docs/getting-started.md` covers the
External Client App setup, licences and security toggles.

## Traps

- `instance_url` from the token response receives the bearer token on every REST call, so
  `TokenProvider` accepts only a bare HTTPS origin on a Salesforce domain
  (`_SALESFORCE_DOMAINS`) or on the `salesforce.login_url` host and port. A test stub or gateway
  must answer with an HTTPS origin that passes this check.
- The JWT bearer flow never issues or uses a refresh token: on expiry or a downstream 401 it
  re-mints a fresh JWT and re-requests from scratch. Salesforce's pre-authorized JWT bearer path
  nevertheless **requires** the `refresh_token` (offline_access) scope on the connected app, or the
  grant fails with `invalid_request: "refresh_token scope is required..."`. A Salesforce quirk, not
  a sign this flow uses refresh tokens.
- Pass the access token used by the rejected request to `TokenProvider.invalidate()`. A late 401
  must not clear a different token another caller has already minted. If the replacement is also
  rejected, the original request can still use up its retry; the next request that sees a 401 on
  that token clears it. Call `invalidate()` without an argument only when no failed token is known.
- `client_credentials` takes its identity from the External Client App's **Run As** user, not from
  `salesforce.username` (which is the JWT `sub` claim and is required only for `jwt_bearer`).
- Setting `salesforce.org_id` skips the `/services/oauth2/userinfo` round-trip entirely and keeps
  the app on the `api` scope alone. Left unset it resolves on first use, needing `openid`, and
  caches thereafter.
