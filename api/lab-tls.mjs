// Ephemeral, separate client and node trust roots for isolated TLS labs.
import { execFile } from "node:child_process"
import { createHash, X509Certificate } from "node:crypto"
import { writeFile, readFile } from "node:fs/promises"
import { join } from "node:path"
import { promisify } from "node:util"

export async function provisionTLS(lab) {
  const file = (name) => join(lab.dir, name)
  const hash = (v) => createHash("sha256").update(v).digest("hex")
  const openssl = (...args) =>
    promisify(execFile)("openssl", args, { cwd: lab.dir, windowsHide: true, timeout: 30000 })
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
      "extendedKeyUsage=clientAuth,serverAuth",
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
      "/CN=MDB-test-" + name,
      "-keyout",
      name + ".key",
      ...flags
    )
  for (const name of ["clients", "cluster"]) {
    await gen(name, "-x509", "-days", "2", "-extensions", "ca", "-out", name + ".crt")
  }
  async function leaf(base, ca, serial) {
    await gen(base, "-out", base + ".csr")
    await openssl(
      "x509",
      "-req",
      "-in",
      base + ".csr",
      "-CA",
      ca + ".crt",
      "-CAkey",
      ca + ".key",
      "-days",
      "1",
      "-set_serial",
      String(serial),
      "-extfile",
      "issuer.cnf",
      "-extensions",
      "leaf",
      "-out",
      base + ".crt"
    )
    return hash(new X509Certificate(await readFile(file(base + ".crt"))).raw)
  }
  await leaf("public", "clients", 1)
  const peer_fingerprints = {}
  for (const n of lab.nodes) peer_fingerprints[n.id] = await leaf("node" + n.id, "cluster", n.id)
  for (const n of lab.nodes) {
    n.config.tls = {
      certificate: file("public.crt"),
      private_key: file("public.key"),
      ca: file("clients.crt"),
      peer_ca: file("cluster.crt"),
      peer_certificate: file("node" + n.id + ".crt"),
      peer_key: file("node" + n.id + ".key"),
      peer_fingerprints,
    }
  }
}
