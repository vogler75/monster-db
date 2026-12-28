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
  pair,
  active_active,
  election,
  peers,
  http,
  postgres,
  raft,
  admin,
  bind_address,
  advertise_address,
  accounts,
  tls,
  anonymous_read_access,
  anonymous_write_access,
  password_access,
  min_password_length,
  test_controls,
  graphql,
  query_log,
  mcp,
  ...storage
}) {
  return stringify(
    {
      profile,
      database,
      cluster: { cluster_id, node_id, voters, pair, active_active, election, peers: byId(peers) },
      network: { http, postgres, raft, admin, bind_address, advertise_address },
      storage,
      security:
        accounts || tls || anonymous_read_access || anonymous_write_access || password_access || test_controls
          ? {
              accounts,
              tls: tls && { ...tls, peer_fingerprints: byId(tls.peer_fingerprints) },
              anonymous_read_access,
              anonymous_write_access,
              password_access,
              min_password_length,
              test_controls: test_controls || undefined,
            }
          : undefined,
      graphql,
      query_log,
      mcp,
    },
    { lineWidth: 0 }
  )
}

export function parseNode(text) {
  const { profile, database, cluster, network, storage, security, graphql, query_log, mcp } = parse(text)
  return { profile, database, ...cluster, ...network, ...storage, ...security, graphql, query_log, mcp }
}
