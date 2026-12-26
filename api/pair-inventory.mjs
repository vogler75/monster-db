import assert from "node:assert/strict"
import pg from "pg"

export async function inventory(node, excludePrefix) {
  const tables = []
  let after = null
  do {
    const data = await node.data(
      'query PairTables($after:String){tables(databaseId:"db-scada",first:100,after:$after){items{name kind estimatedRows} pageInfo{hasNextPage endCursor}}}',
      { after }
    )
    tables.push(...data.tables.items.filter((t) => !excludePrefix || !t.name.startsWith(excludePrefix)))
    const page = data.tables.pageInfo
    if (!page.hasNextPage) break
    assert(page.endCursor && page.endCursor !== after)
    after = page.endCursor
  } while (true)
  assert(tables.length > 0, "empty SCADA catalog")
  tables.sort((a, b) => a.name.localeCompare(b.name, "en"))
  const db = new pg.Client({
    host: "127.0.0.1",
    port: Number(node.config.postgres.split(":").at(-1)),
    user: "scada",
    database: "scada",
    ssl: false,
    query_timeout: 120000,
  })
  await db.connect()
  try {
    for (const kind of ["RELATIONAL", "TIME_SERIES"]) {
      const group = tables
        .filter((t) => t.kind === kind)
        .sort((a, b) => Number(b.estimatedRows) - Number(a.estimatedRows))
      for (const entry of group.slice(0, 3)) {
        const ident = '"' + entry.name.replaceAll('"', '""') + '"'
        entry.count = (await db.query("SELECT count(*) AS n FROM " + ident)).rows[0].n
      }
    }
  } finally {
    await db.end()
  }
  return tables
}
