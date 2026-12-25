import { parse, stringify } from "yaml"

// Test servers keep convenient direct access to endpoints. Only grouped YAML goes to disk.
function byId(entries) {
  return entries && new Map(Object.entries(entries).map(([id, value]) => [Number(id), value]))
}

export function nodeYaml({
  profile,
  database,
  cluster_id,
  node_id,
  voters,
  peers,
  http,
  postgres,
  raft,
  admin,
  bind_address,
  advertise_address,
  accounts,
  tls,
  lan_reader,
  test_controls,
  graphql,
  ...storage
}) {
  return stringify(
    {
      profile,
      database,
      cluster: { cluster_id, node_id, voters, peers: byId(peers) },
      network: { http, postgres, raft, admin, bind_address, advertise_address },
      storage,
      security: {
        accounts,
        tls: tls && { ...tls, peer_fingerprints: byId(tls.peer_fingerprints) },
        lan_reader,
        test_controls,
      },
      graphql,
    },
    { lineWidth: 0 }
  )
}

export function parseNode(text) {
  const { profile, database, cluster, network, storage, security, graphql } = parse(text)
  return { profile, database, ...cluster, ...network, ...storage, ...security, graphql }
}
