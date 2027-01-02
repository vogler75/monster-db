// Login server for trying the OAuth mode of the MCP server by hand with a real AI client.
// It accepts any user name with any password, so it listens on loopback only.
import { generateKeyPairSync, randomBytes, randomUUID, X509Certificate } from "node:crypto"
import { readFile } from "node:fs/promises"
import { createServer } from "node:https"
import { join } from "node:path"
import { fileURLToPath } from "node:url"
import { parseArgs } from "node:util"
import { errors, Provider } from "oidc-provider"
import { stringify } from "yaml"
import { loopbackCertificates } from "./lab-tls.mjs"

const { values } = parseArgs({
  options: {
    port: { type: "string", default: "18185" },
    "mcp-port": { type: "string", default: "18184" },
  },
})
const listen = "127.0.0.1:" + values["mcp-port"]
const issuer = "https://127.0.0.1:" + values.port
const resource = "https://" + listen + "/mcp"
const scope = "lab.access"

// Keep the certificates between runs. Clients and nodes then need to trust them only once.
const dir = fileURLToPath(new URL("../.local/mcp-login", import.meta.url))
const path = (name) => join(dir, name).replaceAll("\\", "/")
const expires = await readFile(path("mdb.crt")).then(
  (pem) => new X509Certificate(pem).validToDate,
  () => 0
)
const renewed = expires < Date.now() + 86400000
if (renewed) await loopbackCertificates(dir, ["login", "mdb"], 30)

const { privateKey } = generateKeyPairSync("ec", { namedCurve: "prime256v1" })
const key = { ...privateKey.export({ format: "jwk" }), alg: "ES256", use: "sig", kid: randomUUID() }

const provider = new Provider(issuer, {
  jwks: { keys: [key] },
  clientDefaults: { id_token_signed_response_alg: "ES256" },
  cookies: { keys: [randomBytes(32).toString("base64url")] },
  pkce: { required: () => true },
  findAccount: (_ctx, sub) => ({ accountId: sub, claims: () => ({ sub }) }),
  issueRefreshToken: (_ctx, client) => client.grantTypeAllowed("refresh_token"),
  features: {
    // The two ways in which an AI client introduces itself without an account at the issuer.
    clientIdMetadataDocument: { enabled: true, ack: "draft-03" },
    registration: { enabled: true, issueRegistrationAccessToken: false },
    resourceIndicators: {
      enabled: true,
      defaultResource: () => resource,
      useGrantedResource: () => true,
      getResourceServerInfo: (_ctx, audience) => {
        if (audience !== resource) throw new errors.InvalidTarget("expected " + resource)
        return {
          scope,
          audience,
          accessTokenFormat: "jwt",
          accessTokenTTL: 3600,
          jwt: { sign: { alg: "ES256" } },
        }
      },
    },
  },
})
provider.on("grant.success", ({ oidc }) => {
  const { clientId, clientName } = oidc.client
  console.info(
    oidc.params.grant_type === "refresh_token" ? "Token renewed" : "Signed in",
    JSON.stringify({ user: oidc.account.accountId, client: clientId, name: clientName })
  )
})
for (const event of ["authorization.error", "grant.error", "registration_create.error", "server_error"])
  provider.on(event, (_ctx, e) => console.warn("Refused", event, e.error_description ?? e.message))

const tls = { cert: await readFile(path("login.crt")), key: await readFile(path("login.key")) }
const handler = provider.callback()
const server = createServer(tls, (req, res) => {
  if (req.url.startsWith("/auth?")) {
    // Start each connection without the previous browser session, so that it asks for a user name again
    // and earlier users stay signed in.
    delete req.headers.cookie
    res.setHeader("Set-Cookie", [provider.cookieName("session") + "=; Path=/; Max-Age=0"])
    // The library refuses clients that request no scope it knows. Let them in, so that MonsterDB decides.
    const url = new URL(req.url, issuer)
    url.searchParams.set("scope", ["openid", ...url.searchParams.getAll("scope")].join(" "))
    req.url = url.pathname + url.search
  }
  handler(req, res)
})
await new Promise((ok, fail) => server.once("error", fail).listen(Number(values.port), "127.0.0.1", ok))

const mcp = {
  enabled: true,
  listen,
  tls: { cert_file: path("mdb.crt"), key_file: path("mdb.key") },
  auth: {
    mode: "oauth",
    issuer,
    resource,
    ca_file: path("ca.crt"),
    grants: [{ scope, databases: ["lab"], scopes: ["catalog.read", "data.read"] }],
  },
}
console.info(`
Test login server at ${issuer}. Any user name and password works. Use it with test data only.
${renewed ? "New certificates were created. Restart a node or client that uses the previous ones.\n" : ""}
Put this block into the YAML of a test node and restart the node.

${stringify({ mcp }, { lineWidth: 0 })}
Connect the AI client to ${resource}
Certificate authority for the client: ${path("ca.crt")}
Press Ctrl+C to stop. This forgets all sign-ins and registered clients.
`)
