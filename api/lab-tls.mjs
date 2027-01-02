// Ephemeral, separate client and node trust roots for isolated TLS labs.
import { execFile } from "node:child_process"
import { createHash, randomBytes, X509Certificate } from "node:crypto"
import { mkdir, rm, writeFile, readFile } from "node:fs/promises"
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

/**
 * Writes `<name>.crt` and `<name>.key` for servers on this machine and the `ca.crt` that signed them.
 * Clients that trust this CA accept it for loopback only. Its key is deleted, so it signs nothing else.
 */
export async function loopbackCertificates(cwd, names, days = 1) {
  await mkdir(cwd, { recursive: true })
  const openssl = (...args) =>
    promisify(execFile)("openssl", args, { cwd, windowsHide: true, timeout: 30000 })
  await writeFile(
    join(cwd, "issuer.cnf"),
    [
      "[req]",
      "distinguished_name=names",
      "[names]",
      "[ca]",
      "basicConstraints=critical,CA:TRUE",
      "keyUsage=critical,keyCertSign,cRLSign",
      "nameConstraints=critical,permitted;IP:127.0.0.1/255.255.255.255,permitted;DNS:localhost",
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
      ...["req", "-new", "-newkey", "ec", "-pkeyopt", "ec_paramgen_curve:prime256v1", "-noenc"],
      ...["-config", "issuer.cnf", "-subj", "/CN=MCP-test-" + name, "-keyout", name + ".key", ...flags]
    )
  await gen("ca", "-x509", "-days", String(days + 1), "-extensions", "ca", "-out", "ca.crt")
  for (const name of names) {
    await gen(name, "-out", name + ".csr")
    await openssl(
      ...["x509", "-req", "-in", name + ".csr", "-CA", "ca.crt", "-CAkey", "ca.key"],
      ...["-set_serial", "0x" + randomBytes(8).toString("hex"), "-days", String(days)],
      ...["-extfile", "issuer.cnf", "-extensions", "leaf", "-out", name + ".crt"]
    )
    await rm(join(cwd, name + ".csr"))
  }
  await rm(join(cwd, "ca.key"))
}
