// Loopback ports for release checks that stop a server and start it again on the same ports.
import { randomInt } from "node:crypto"
import { createServer } from "node:net"

// Linux takes the source ports of outgoing connections from 32768 upwards and Windows from 49152.
// While a server is down, any client connection could take a port from that range, and the server
// could then not bind it again. Checking that the port is free beforehand cannot prevent this.
const FIRST = 20000
const EPHEMERAL = 32768

/** Returns the first of `count` consecutive free ports below the ephemeral range. */
export async function basePort(count) {
  for (let i = 0; i < 32; i++) {
    const port = randomInt(FIRST, EPHEMERAL - count + 1)
    const sockets = []
    try {
      for (let j = 0; j < count; j++) {
        const s = createServer()
        await new Promise((ok, fail) => s.once("error", fail).listen(port + j, "127.0.0.1", ok))
        sockets.push(s)
      }
      return String(port)
    } catch (e) {
      if (!["EADDRINUSE", "EACCES"].includes(e.code)) throw e
    } finally {
      await Promise.all(sockets.map((s) => new Promise((ok) => s.close(ok))))
    }
  }
  throw Error(`No free set of ${count} ports`)
}
