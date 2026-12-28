// Real HTTPS OIDC provider and signed, audience-restricted access tokens.
// No external identity provider, browser profile or system trust-store changes.
import assert from "node:assert/strict"
import { execFileSync } from "node:child_process"
import { createHash, generateKeyPairSync, randomUUID } from "node:crypto"
import { mkdir, readFile, writeFile } from "node:fs/promises"
import { createServer } from "node:https"
import { join } from "node:path"
import { setDefaultCACertificates } from "node:tls"
import { setTimeout as delay } from "node:timers/promises"
import { Provider } from "oidc-provider"
import { Lab, ports } from "./lab.mjs"
import {
  call,
  connect,
  execution,
  listener,
  query,
  reader,
  review,
  secret,
  startChecked,
  writer,
} from "./mcp-client.mjs"

async function certificates(cwd) {
  await mkdir(cwd, { recursive: true })
  const file = (name) => join(cwd, name)
  const openssl = (...args) => execFileSync("openssl", args, { cwd, windowsHide: true, stdio: "pipe" })
  await writeFile(
    file("issuer.cnf"),
    [
      "[req]",
      "distinguished_name=names",
      "[names]",
      "[ca]",
      "basicConstraints=critical,CA:TRUE",
      "keyUsage=critical,keyCertSign,cRLSign",
      "subjectKeyIdentifier=hash",
      "[leaf]",
      "basicConstraints=critical,CA:FALSE",
      "keyUsage=critical,digitalSignature,keyEncipherment",
      "extendedKeyUsage=serverAuth",
      "subjectAltName=IP:127.0.0.1,DNS:localhost",
      "subjectKeyIdentifier=hash",
      "authorityKeyIdentifier=keyid,issuer",
    ].join("\n")
  )
  const gen = (name, ...flags) =>
    openssl(
      "req",
      "-new",
      "-newkey",
      "ec",
      "-pkeyopt",
      "ec_paramgen_curve:prime256v1",
      "-noenc",
      "-config",
      "issuer.cnf",
      "-subj",
      "/CN=MCP-test-" + name,
      "-keyout",
      name + ".key",
      ...flags
    )
  gen("ca", "-x509", "-days", "2", "-extensions", "ca", "-out", "ca.crt")
  for (const [index, name] of ["login", "mdb"].entries()) {
    gen(name, "-out", name + ".csr")
    openssl(
      "x509",
      "-req",
      "-in",
      name + ".csr",
      "-CA",
      "ca.crt",
      "-CAkey",
      "ca.key",
      "-days",
      "1",
      "-set_serial",
      String(index + 1),
      "-extfile",
      "issuer.cnf",
      "-extensions",
      "leaf",
      "-out",
      name + ".crt"
    )
  }
  setDefaultCACertificates([await readFile(file("ca.crt"), "utf8")])
  return { cert: await readFile(file("login.crt")), key: await readFile(file("login.key")) }
}

const client_id = "monsterdb-test",
  redirect_uri = "http://127.0.0.1:12345/callback"
function provider(issuer, resource, alg = "RS256") {
  const pair =
    alg === "RS256"
      ? generateKeyPairSync("rsa", { modulusLength: 2048 })
      : generateKeyPairSync("ec", { namedCurve: "prime256v1" })
  const jwk = { ...pair.privateKey.export({ format: "jwk" }), alg, use: "sig", kid: randomUUID() }
  // The RP must reject even correctly signed tokens meant for another issuer,
  // client or time. Alter claims inside the test issuer, never in the client.
  const overrides = {}
  const p = new Provider(issuer, {
    clients: [
      {
        client_id,
        redirect_uris: [redirect_uri],
        response_types: ["code"],
        grant_types: ["authorization_code"],
        token_endpoint_auth_method: "none",
        id_token_signed_response_alg: alg,
      },
    ],
    clientDefaults: { id_token_signed_response_alg: alg },
    jwks: { keys: [jwk] },
    cookies: { keys: [secret()] },
    pkce: { required: () => true },
    formats: {
      customizers: { jwt: async (_ctx, _token, structured) => Object.assign(structured.payload, overrides) },
    },
    findAccount: async (ctx, sub) => ({ accountId: sub, claims: async () => ({ sub }) }),
    features: {
      resourceIndicators: {
        enabled: true,
        getResourceServerInfo: async (_ctx, audience) => {
          assert.equal(audience, resource)
          return {
            scope: "lab.reader lab.ddl archive.builder ops.monitor unknown",
            audience,
            accessTokenFormat: "jwt",
            accessTokenTTL: 300,
            jwt: { sign: { alg } },
          }
        },
      },
    },
  })
  return { handler: p.callback(), overrides }
}
async function authorize(issuer, resource, scope, sub = "tester") {
  const verifier = secret(),
    state = secret()
  const auth = new URL(issuer + "/auth")
  auth.search = new URLSearchParams({
    client_id,
    redirect_uri,
    resource,
    scope: "openid " + scope,
    response_type: "code",
    state,
    code_challenge_method: "S256",
    code_challenge: createHash("sha256").update(verifier).digest("base64url"),
  })
  const cookies = new Map()
  let target = auth,
    body
  const prompts = []
  // Exercise the provider's development login and consent forms with a private cookie jar.
  for (let i = 0; i < 12 && !target.href.startsWith(redirect_uri + "?"); i++) {
    assert.equal(target.origin, issuer)
    const result = await fetch(target, {
      method: body ? "POST" : "GET",
      body,
      redirect: "manual",
      headers: { Accept: "text/html", Cookie: [...cookies.values()].join("; ") },
    })
    for (const entry of result.headers.getSetCookie()) {
      const [pair] = entry.split(";")
      cookies.set(pair.split("=")[0], pair)
    }
    const next = result.headers.get("location")
    body = undefined
    if (next) {
      target = new URL(next, target)
    } else {
      const page = await result.text()
      assert.equal(
        result.status,
        200,
        "provider rejected " +
          target.pathname +
          " " +
          page
            .replace(/<[^>]*>/g, " ")
            .replace(/\s+/g, " ")
            .slice(0, 200)
      )
      assert.ok(target.pathname.startsWith("/interaction/"))
      const prompt = page.includes('value="login"') ? "login" : "consent"
      prompts.push(prompt)
      body = new URLSearchParams({ prompt, login: sub })
    }
  }
  assert.equal(target.origin + target.pathname, redirect_uri)
  assert.equal(target.searchParams.get("state"), state)
  assert.deepEqual(prompts, ["login", "consent"])
  const code = target.searchParams.get("code")
  assert.ok(code, target.searchParams.get("error_description"))
  const response = await fetch(issuer + "/token", {
    method: "POST",
    body: new URLSearchParams({
      grant_type: "authorization_code",
      code,
      client_id,
      resource,
      redirect_uri,
      code_verifier: verifier,
    }),
  })
  const tokens = await response.json()
  assert.equal(response.status, 200, tokens.error_description)
  assert.ok(tokens.access_token && tokens.id_token)
  return tokens
}

const lab = await Lab.create({ size: 1, controls: false })
const [n] = lab.nodes
let login, client
try {
  const [authorityPort, resourcePort] = await ports(2)
  const issuer = "https://127.0.0.1:" + authorityPort
  const resource = "https://127.0.0.1:" + resourcePort + "/mcp"
  const origin = "https://console.example.org"
  const reviewer = secret()
  let oidc = provider(issuer, resource)
  const issuerTLS = await certificates(n.dir)
  login = createServer(issuerTLS, (req, res) => oidc.handler(req, res))
  await new Promise((ok, fail) => login.once("error", fail).listen(authorityPort, "127.0.0.1", ok))
  await listener(n, null, reviewer, {
    listen: "127.0.0.1:" + resourcePort,
    allowed_origins: [origin],
    tls: { cert_file: "mdb.crt", key_file: "mdb.key" },
    auth: {
      mode: "oauth",
      issuer,
      resource,
      ca_file: "ca.crt",
      grants: [
        { scope: "lab.reader", databases: ["lab"], scopes: reader },
        { scope: "lab.ddl", databases: ["lab"], scopes: [...reader, "catalog.write"] },
        { scope: "archive.builder", databases: ["archive"], scopes: writer },
        { scope: "ops.monitor", scopes: ["monitor"] },
      ],
    },
  })
  await startChecked(n)
  const pg = await n.pg()
  await pg.query("CREATE DATABASE archive")
  await pg.end()
  const probe = (token, options = {}) =>
    fetch(resource, {
      method: "POST",
      ...options,
      headers: {
        ...(token ? { Authorization: "Bearer " + token } : {}),
        Accept: "application/json, text/event-stream",
        "Content-Type": "application/json",
        ...options.headers,
      },
    })
  const unauth = await probe()
  assert.equal(unauth.status, 401)
  const link = unauth.headers.get("www-authenticate").match(/resource_metadata="([^"]+)"/)[1]
  assert.equal(link, new URL("/.well-known/oauth-protected-resource/mcp", resource).href)
  const metadata = await (await fetch(link)).json()
  assert.equal(metadata.resource, resource)
  assert.deepEqual(metadata.authorization_servers, [issuer])
  assert.deepEqual(metadata.scopes_supported, ["lab.reader", "lab.ddl", "archive.builder", "ops.monitor"])
  assert.equal(
    (await probe(null, { method: "OPTIONS", headers: { Origin: "https://other.invalid" } })).status,
    403
  )
  const cors = await probe(null, { method: "OPTIONS", headers: { Origin: origin } })
  assert.equal(cors.status, 204)
  assert.equal(cors.headers.get("access-control-allow-origin"), origin)
  const tokens = await authorize(issuer, resource, "lab.reader archive.builder")
  assert.equal((await probe(tokens.id_token)).status, 401)
  client = await connect(resource, tokens.access_token)
  const status = await call(client, "get_status")
  assert.deepEqual(status.grants.lab, reader)
  assert.deepEqual(status.grants.archive, writer)
  assert.equal(status.monitor, false)
  assert.deepEqual((await query(client, { database: "lab", statement: "SELECT 42" })).rows, [["42"]])
  const sql = { statement: "CREATE TABLE assets (id TEXT PRIMARY KEY)", requestId: randomUUID() }
  const denied = await probe(tokens.access_token, {
    body: JSON.stringify({
      jsonrpc: "2.0",
      method: "tools/call",
      id: 2,
      params: { name: "prepare_change", arguments: { database: "lab", ...sql } },
    }),
  })
  assert.equal(denied.status, 403)
  assert.match(denied.headers.get("www-authenticate"), /insufficient_scope/)
  assert.match(denied.headers.get("www-authenticate"), /scope="lab.ddl"/)
  const preview = await call(client, "prepare_change", { database: "archive", ...sql })
  assert.ok(preview.approvalRequired)
  const reviewed = await review(n.admin + "/mcp", reviewer, preview)
  assert.equal(reviewed.requester.issuer, issuer)
  assert.ok(reviewed.requester.subject)
  assert.ok(!preview.requester)
  const reduced = await authorize(issuer, resource, "lab.reader")
  const declined = await probe(reduced.access_token, {
    body: JSON.stringify({
      jsonrpc: "2.0",
      method: "tools/call",
      id: 3,
      params: { name: "execute_change", arguments: execution(preview) },
    }),
  })
  assert.equal(declined.status, 403)
  assert.match(declined.headers.get("www-authenticate"), /scope="archive.builder"/)
  assert.deepEqual((await call(client, "list_objects", { database: "archive" })).items, [])
  const applied = await call(client, "execute_change", execution(preview))
  assert.equal(applied.state, "APPLIED")
  assert.deepEqual(
    (await call(client, "list_objects", { database: "archive" })).items.map((t) => t.name),
    ["assets"]
  )
  const unauthorized = await authorize(issuer, resource, "unknown")
  const badScope = await probe(unauthorized.access_token)
  assert.equal(badScope.status, 403)
  assert.match(badScope.headers.get("www-authenticate"), /insufficient_scope/)
  for (const [k, v] of Object.entries({
    iss: issuer + "/other",
    aud: "https://elsewhere.invalid/mcp",
    exp: Math.floor(Date.now() / 1000) - 1,
  })) {
    oidc.overrides[k] = v
    const invalid = await authorize(issuer, resource, "lab.reader")
    delete oidc.overrides[k]
    assert.equal((await probe(invalid.access_token)).status, 401, k + " must be verified")
  }
  await client.close()
  console.log(
    "MCP OAuth discovery, TLS, origins, PKCE sign-in, claims validation and grant separation passed"
  )
  oidc = provider(issuer, resource, "ES256")
  const rotated = await authorize(issuer, resource, "ops.monitor")
  await delay(2150) // bound on refreshing an unknown key
  client = await connect(resource, rotated.access_token)
  assert.equal((await call(client, "get_status")).monitor, true)
  assert.equal((await probe(tokens.access_token)).status, 401)
  console.log("MCP OAuth issuer key rollover and retirement passed")
} finally {
  await client?.close()
  login?.closeAllConnections()
  login?.close()
  await lab.close()
}
