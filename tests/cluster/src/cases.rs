use crate::cluster::http;
use crate::plan::Node;
use anyhow::{Context, Result, ensure};
use postgres::{Client, NoTls};
use serde_json::{Value, json};
use std::time::Duration;

const LP: &str = include_str!("../fixtures/readings.lp");
const SQL: &str = include_str!("../fixtures/report.sql");
const INFLUX: &str = include_str!("../fixtures/rollup.influxql");
const PROM: &str = include_str!("../fixtures/window.promql");

fn sql(n: &Node) -> Result<Client> {
    Ok(Client::configure()
        .host("127.0.0.1")
        .port(n.postgres.port())
        .connect_timeout(Duration::from_secs(3))
        .user("lab")
        .dbname("lab")
        .connect(NoTls)?)
}

fn write(agent: &ureq::Agent, base: &str, points: &str) -> Result<()> {
    let resp = agent
        .post(format!("{base}/write?db=lab&precision=s"))
        .content_type("text/plain")
        .send(points)?;
    ensure!(
        resp.status().as_u16() == 204,
        "expected 204 for Line Protocol"
    );
    Ok(())
}

pub fn seed(n: &Node) -> Result<()> {
    let mut pg = sql(n)?;
    pg.batch_execute("CREATE TABLE machines (machine TEXT PRIMARY KEY, site TEXT NOT NULL)")?;
    let stmt = pg.prepare("INSERT INTO machines (machine, site) VALUES ($1, $2)")?;
    ensure!(pg.execute(&stmt, &[&"M7", &"A"])? == 1, "autocommit insert");
    let mut tx = pg.transaction()?;
    ensure!(
        tx.execute(&stmt, &[&"M8", &"B"])? == 1,
        "transactional insert"
    );
    tx.commit()?;
    let mut tx = pg.transaction()?;
    tx.execute(&stmt, &[&"M9", &"C"])?;
    let inside: i64 = tx
        .query_one("SELECT COUNT(*) FROM machines", &[])?
        .try_get(0)?;
    let mut observer = sql(n)?;
    let outside: i64 = observer
        .query_one("SELECT COUNT(*) FROM machines", &[])?
        .try_get(0)?;
    ensure!(
        (inside, outside) == (3, 2),
        "unexpected visibility: {inside}, {outside}"
    );
    tx.rollback()?;
    let duplicate = pg
        .execute(&stmt, &[&"M7", &"X"])
        .err()
        .context("duplicate INSERT unexpectedly succeeded")?;
    ensure!(
        duplicate.code().map(|c| c.code()) == Some("23505"),
        "duplicate key: {duplicate}"
    );

    let base = format!("http://{}", n.http);
    let agent = http(Duration::from_secs(5));
    write(&agent, &base, LP)?;
    write(&agent, &base, LP)?; // exact replay, stable producer timestamps
    let bad = "readings,machine=M7 temperature=999.0 1735689690\nreadings,machine=M7 temperature=\"wrong\" 1735689700";
    match agent
        .post(format!("{base}/write?db=lab&precision=s"))
        .content_type("text/plain")
        .send(bad)
    {
        Err(ureq::Error::StatusCode(400 | 422)) => Ok(()),
        other => anyhow::bail!("expected type conflict, got {other:?}"),
    }
}

pub fn change_site(n: &Node) -> Result<()> {
    let mut pg = sql(n)?;
    let mut tx = pg.transaction()?;
    ensure!(
        tx.execute(
            "UPDATE machines SET site = $1 WHERE machine = $2",
            &[&"D", &"M7"]
        )? == 1,
        "expected one changed machine"
    );
    tx.commit()?;
    Ok(())
}

// A distinct probe avoids cached success. A missing quorum cannot guarantee a rollback.
pub fn require_unavailable(n: &Node) -> Result<()> {
    let response = http(Duration::from_secs(10))
        .post(format!("http://{}/write?db=lab&precision=s", n.http))
        .content_type("text/plain")
        .send("readings,machine=probe temperature=15.0 1735689600");
    match response {
        Err(ureq::Error::StatusCode(503)) => Ok(()),
        other => anyhow::bail!("isolated node must return HTTP 503, got {other:?}"),
    }
}

fn verify_sql(n: &Node, site: &str) -> Result<()> {
    let mut pg = sql(n)?;
    let count: i64 = pg
        .query_one("SELECT COUNT(*) FROM machines", &[])?
        .try_get(0)?;
    ensure!(
        count == 2,
        "rolled-back row visible or committed row missing"
    );
    let rows = pg.query(SQL, &[])?;
    ensure!(rows.len() == 2, "wrong join size");
    for (row, want) in rows
        .iter()
        .zip([("M7", site, 3_i64, 22.0, 3_i64), ("M8", "B", 1, 30.0, 1)])
    {
        let got: (&str, &str, i64, f64, i64) = (
            row.try_get(0)?,
            row.try_get(1)?,
            row.try_get(2)?,
            row.try_get(3)?,
            row.try_get(4)?,
        );
        ensure!(got == want, "SQL report {got:?}, expected {want:?}");
    }
    let rows = pg.query(
        "SELECT temperature, pressure FROM readings WHERE machine = $1 ORDER BY time",
        &[&"M7"],
    )?;
    ensure!(rows.len() == 3, "duplicate or partial write");
    for (row, want) in rows.iter().zip([(20.0, 4.0), (22.0, 4.1), (24.0, 4.2)]) {
        let point: (f64, f64) = (row.try_get(0)?, row.try_get(1)?);
        ensure!(point == want, "unexpected point {point:?}");
    }
    Ok(())
}

fn influx_series(reply: &Value) -> Result<&Value> {
    let r = &reply["results"][0];
    ensure!(
        reply["error"].is_null() && r["error"].is_null(),
        "InfluxQL: {reply}"
    );
    let series = r["series"].as_array().context("missing InfluxQL series")?;
    ensure!(series.len() == 1, "unexpected series count");
    Ok(&series[0])
}

fn check_rollup(reply: &Value) -> Result<()> {
    let s = influx_series(reply)?;
    ensure!(
        s["name"] == "readings" && s["columns"] == json!(["time", "avg_c"]),
        "InfluxQL series: {s}"
    );
    let rows = s["values"].as_array().context("missing buckets")?;
    ensure!(rows.len() == 3, "unexpected bucket count");
    for (i, want) in [Some(21.0), Some(24.0), None].iter().enumerate() {
        let row = rows[i].as_array().context("invalid bucket")?;
        ensure!(
            row.len() == 2 && row[0] == 1735689600000_i64 + i as i64 * 60000,
            "bucket timestamp: {row:?}"
        );
        ensure!(
            match want {
                Some(v) => row[1].as_f64() == Some(*v),
                None => row[1].is_null(),
            },
            "mean or gap: {row:?}"
        );
    }
    Ok(())
}

fn check_prom(reply: &Value, range: bool) -> Result<()> {
    let data = &reply["data"];
    let result = data["result"]
        .as_array()
        .context("missing Prometheus result")?;
    ensure!(
        reply["status"] == "success" && result.len() == 1 && result[0]["metric"]["machine"] == "M7",
        "unexpected Prometheus result: {reply}"
    );
    let expected: &[(i64, f64)] = if range {
        &[(1735689600, 20.), (1735689630, 21.), (1735689660, 23.)]
    } else {
        &[(1735689660, 24.)]
    };
    let samples = if range {
        ensure!(data["resultType"] == "matrix", "expected matrix");
        result[0]["values"]
            .as_array()
            .context("missing samples")?
            .as_slice()
    } else {
        ensure!(data["resultType"] == "vector", "expected vector");
        std::slice::from_ref(&result[0]["value"])
    };
    ensure!(
        samples.len() == expected.len(),
        "unexpected Prometheus sample count"
    );
    for (s, (t, v)) in samples.iter().zip(expected) {
        ensure!(
            s[0].as_f64() == Some(*t as f64)
                && s[1]
                    .as_str()
                    .context("expected sample string")?
                    .parse::<f64>()?
                    == *v,
            "unexpected Prometheus sample: {s}"
        );
    }
    Ok(())
}

pub fn verify(n: &Node, site: &str, prom: bool) -> Result<()> {
    verify_sql(n, site).context("PostgreSQL compatibility")?;
    let agent = http(Duration::from_secs(5));
    let base = format!("http://{}", n.http);
    let ping = agent.get(format!("{base}/ping")).call()?;
    ensure!(ping.status().as_u16() == 204, "ping");
    let mut meta = agent
        .get(format!("{base}/query?db=lab"))
        .query("q", "SHOW MEASUREMENTS")
        .call()?;
    let body: Value = serde_json::from_str(&meta.body_mut().read_to_string()?)?;
    ensure!(
        influx_series(&body)?["values"]
            .as_array()
            .context("measurements")?
            .iter()
            .any(|v| v[0] == "readings"),
        "missing readings measurement"
    );
    let mut response = agent.post(format!("{base}/query")).send_form([
        ("db", "lab"),
        ("epoch", "ms"),
        ("q", INFLUX.trim()),
    ])?;
    check_rollup(&serde_json::from_str(
        &response.body_mut().read_to_string()?,
    )?)?;
    if prom {
        let mut instant = agent
            .get(format!("{base}/api/v1/query"))
            .query("query", r#"readings_temperature{machine="M7"}"#)
            .query("time", "1735689660")
            .call()?;
        check_prom(
            &serde_json::from_str(&instant.body_mut().read_to_string()?)?,
            false,
        )?;
        let mut range = agent
            .get(format!("{base}/api/v1/query_range"))
            .query("query", PROM.trim())
            .query("start", "1735689600")
            .query("end", "1735689660")
            .query("step", "30")
            .call()?;
        check_prom(
            &serde_json::from_str(&range.body_mut().read_to_string()?)?,
            true,
        )?;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn rejects_missing_gaps_and_wrong_epochs() -> Result<()> {
        let mut response = json!({"results":[{"series":[{"name":"readings","columns":["time","avg_c"],
            "values":[[1735689600000_i64,21],[1735689660000_i64,24],[1735689720000_i64,null]]}]}]});
        check_rollup(&response)?;
        response["results"][0]["series"][0]["values"][2][1] = json!(0);
        assert!(check_rollup(&response).is_err());
        response["results"][0]["series"][0]["values"][2] = json!([1735689720, null]);
        assert!(check_rollup(&response).is_err());
        assert!(check_rollup(&json!({"results":[{"error":"invalid"}]})).is_err());
        Ok(())
    }

    #[test]
    fn prom_window_excludes_left_boundary() -> Result<()> {
        let mut reply = json!({"status":"success","data":{"resultType":"matrix","result":[
            {"metric":{"machine":"M7"},"values":[[1735689600,"20"],[1735689630,"21"],[1735689660,"23"]]}]}});
        check_prom(&reply, true)?;
        reply["data"]["result"][0]["values"][2][1] = json!("22");
        assert!(check_prom(&reply, true).is_err());
        Ok(())
    }

    #[test]
    fn prom_instant_checks_timestamp_label_and_value() -> Result<()> {
        let mut reply = json!({"status":"success","data":{"resultType":"vector",
            "result":[{"metric":{"machine":"M7"},"value":[1735689660,"24"]}]}});
        check_prom(&reply, false)?;
        reply["data"]["result"][0]["metric"]["machine"] = json!("M8");
        assert!(check_prom(&reply, false).is_err());
        Ok(())
    }
}
