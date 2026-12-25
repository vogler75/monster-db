using Npgsql;
using NpgsqlTypes;

Console.WriteLine("Npgsql " + typeof(NpgsqlConnection).Assembly.GetName().Version);
await using var conn = new NpgsqlConnection(
    $"Host=127.0.0.1;Port={int.Parse(args[0])};Username=lab;Database=lab;SSL Mode=Disable;Pooling=false;Timeout=8;Command Timeout=10");
await conn.OpenAsync();
await using var cmd = new NpgsqlCommand(
    "SELECT machine, value, recorded_at, description, payload, seq FROM client_samples WHERE machine=$1", conn);
var param = cmd.Parameters.Add(new NpgsqlParameter{NpgsqlDbType=NpgsqlDbType.Text,Value="M7"});
await cmd.PrepareAsync();
foreach (var machine in new[] {"M7", "M8", "M7"}) {
    param.Value = machine;
    await using var rows = await cmd.ExecuteReaderAsync();
    if (!await rows.ReadAsync() || rows.GetString(0) != machine ||
        rows.GetDouble(1) != (machine == "M7" ? 22.0 : 31.0) ||
        rows.GetDateTime(2) != new DateTime(2025,1,1,0,0,0,DateTimeKind.Utc) ||
        rows.IsDBNull(3) != (machine == "M7") ||
        !rows.GetString(4).Contains("9007199254740993") ||
        rows.GetInt64(5) != 9007199254740993L || await rows.ReadAsync())
        throw new Exception("client data or metadata mismatch");
}
try {
    await new NpgsqlCommand("SELECT * FROM missing_relation",conn).ExecuteScalarAsync();
    throw new Exception("missing relation succeeded");
} catch (PostgresException e) when (e.SqlState == "42P01") { }
Console.WriteLine("PASS Npgsql repeated prepared query, types, JSONB, NULL and errors");
