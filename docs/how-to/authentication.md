# Authenticate clients

How to give each client a token that pgcurrent verifies, and that decides
which channels and rows it receives: verified with your identity
provider's keys or a secret you share, sent in a cookie by browsers and in
a header by services, and kept fresh for streams that last longer than a
token. [Authentication](../reference/configuration.md#authentication) has
every setting.

## Choose how tokens are verified

- **Your identity provider's keys (`jwks_url`).** If users sign in with an
  identity provider, such as Auth0, Okta, Keycloak or Cognito, verify the
  tokens it issues with the public keys it publishes. pgcurrent holds no
  secret, and keys rotate without restarting it.
- **A shared secret (`hs256_secret_env`).** If your own server signs
  tokens, it can sign them for pgcurrent with a secret both share. Anyone
  with the secret can sign tokens, so keep it as you would a password.

## Verify your identity provider's tokens

```yaml
auth:
  jwt:
    jwks_url: https://auth.example.com/.well-known/jwks.json
    issuer: https://auth.example.com/
    audience: pgcurrent
```

- `jwks_url` is where the provider publishes its keys, usually named in
  its OpenID configuration (`/.well-known/openid-configuration`, as
  `jwks_uri`). It must be HTTPS. pgcurrent fetches it at startup, and
  refuses to start if it cannot.
- `issuer` and `audience` make pgcurrent refuse tokens from another issuer
  (`iss`), or meant for another service (`aud`). Set both: without
  `audience`, a token your provider issued for any of your services is
  accepted.

When the provider rotates its keys, pgcurrent fetches them again on
meeting a token signed with a key it does not know, at most once a minute.
A token signed with a new key in the minute after a fetch is refused, so
the new key must be published at least a minute before tokens are signed
with it. Providers that publish keys ahead of using them, as most do,
need nothing more.

## Sign tokens with a shared secret

```yaml
auth:
  jwt:
    hs256_secret_env: PGCURRENT_JWT_SECRET
```

Generate a secret, at least 32 bytes, and give the same one to pgcurrent,
in `PGCURRENT_JWT_SECRET`, and to the server that signs tokens:

```bash
openssl rand -hex 32
```

Sign tokens with HS256, and an `exp` claim. With your JWT library, a token
for alice, valid for an hour, has claims like:

```json
{ "sub": "alice", "exp": 1798110000 }
```

## Put what clients may see in the claims

pgcurrent decides what a client receives from its token's claims alone, so
each token carries what its holder may see:

- **One value**, as the user's ID in `sub`, for channels that send each
  user their own rows: `filter: { user_id: { claim: sub } }`.
- **A list**, for users who belong to several groups, such as workspaces
  or stores. The client then names the ones it wants:

  ```yaml
  channels:
    messages:
      table: app.messages
      columns: [id, room, body]
      filter:
        room: { param: room, allowed_claim: rooms }
  ```

  With `"rooms": ["general", "random"]` in its token, a client can open
  `/events?channels=messages&room=general`, or `room=general,random`, but
  `room=secret` is refused with `403 Forbidden`, and a request without
  `room` with `400 Bad Request`.

Claims are fixed until the token expires: when a user loses access, their
streams keep it until then. Keep tokens short-lived, an hour or less, and
[keep streams signed in](#keep-long-streams-signed-in) by refreshing them.

## Send the token from a browser

Browsers' `EventSource` cannot set headers, so a page's stream sends its
token in a cookie. Set it from your server, when the user signs in:

```
Set-Cookie: pgcurrent_token=<token>; Path=/events; Max-Age=3600; HttpOnly; Secure; SameSite=Strict
```

- `HttpOnly` keeps the token out of reach of the page's scripts.
- `Path=/events` sends it only to pgcurrent; under a prefix, use the
  prefix, such as `Path=/realtime`.
- The page and pgcurrent must share the origin, through a
  [reverse proxy](reverse-proxy.md): pgcurrent does not answer
  cross-origin requests.

The page then opens the stream without handling the token at all:

```js
const events = new EventSource("/events?channels=messages&room=general");
```

To use another cookie name, set it in the configuration:

```yaml
auth:
  cookie: session_token
```

## Send the token from a service

A service sends its token in an `Authorization` header, which pgcurrent
reads before any cookie:

```bash
curl -N -H "Authorization: Bearer $TOKEN" 'https://example.com/events?channels=messages&room=general'
```

## Keep long streams signed in

pgcurrent ends a stream when its token expires, 30 seconds after `exp`
(an allowance for clocks that differ). The browser's `EventSource` then
reconnects by itself, sending the cookie it has by then:

- **With a fresh token**, the client resumes where it left off, with no
  snapshot, as long as the new claims allow the same channels and filter
  values. So refresh the cookie before `exp`, as your application already
  refreshes its session: when the page calls your API, or from a timer
  that calls a refresh endpoint.
- **With the expired token**, pgcurrent refuses it with
  `401 Unauthorized`, and `EventSource` stops for good. Notice it, and
  start again once the user has a new token:

  ```js
  function connect() {
    const events = new EventSource("/events?channels=messages&room=general");
    events.onerror = async () => {
      // CONNECTING: it reconnects by itself. CLOSED: it was refused.
      if (events.readyState !== EventSource.CLOSED) return;
      // Your endpoint, which sets a new cookie if the session is valid.
      const refreshed = await fetch("/refresh-session", { method: "POST" });
      if (refreshed.ok) connect(); // starts over, with a new snapshot
    };
    return events;
  }
  ```

## When a token is refused

| Status | Why |
|--------|-----|
| `401 Unauthorized` | no token, or one that is malformed, expired, signed with an unknown key or secret, or from the wrong issuer or for the wrong audience |
| `403 Forbidden` | a valid token whose claims do not allow a requested channel or filter value, or that lacks a claim a channel's filter needs |
| `400 Bad Request` | an unknown channel, or a filter parameter that is missing or invalid |

For a `400` or `403`, the response says why, as in
`channel "messages": not allowed: room "secret"`. For a `401`, it does not
tell the client why its token failed; run pgcurrent with `-v` to log the
reason, such as a wrong audience or an expired token.
