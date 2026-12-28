//! Storage details of one table: row counts over time, file layout and download.
use super::{Error, Identity, J, Result, State, catalog, json, str_field};
use crate::{auth, schema::DAY, server::App, sql::session::Backend};
use axum::{
    body::Body,
    extract::{Path, State as AxumState},
    http::{HeaderMap, header},
    response::{IntoResponse, Response},
};
use chrono::{DateTime, Datelike, NaiveDate};
use futures::TryStreamExt;
use std::{fs::File, ops::RangeInclusive, sync::Arc};
use tokio_util::{io::ReaderStream, sync::CancellationToken};

const MAX_BUCKETS: usize = 1000;

#[derive(Clone, Copy)]
enum Interval {
    Year,
    Month,
    Day,
}
impl Interval {
    fn name(self) -> &'static str {
        match self {
            Self::Year => "YEAR",
            Self::Month => "MONTH",
            Self::Day => "DAY",
        }
    }
    fn suited(days: i64) -> Self {
        match days {
            ..=92 => Self::Day,
            93..=3660 => Self::Month,
            _ => Self::Year,
        }
    }
    /// Four-digit years cover the nanosecond range, so labels sort by time.
    fn period(self, day: i64) -> String {
        let date = DateTime::from_timestamp_nanos(0).date_naive() + chrono::Duration::days(day);
        let format = match self {
            Self::Year => "%Y",
            Self::Month => "%Y-%m",
            Self::Day => "%Y-%m-%d",
        };
        date.format(format).to_string()
    }
}
/// Whole UTC days of a year (YYYY), month (YYYY-MM) or day (YYYY-MM-DD).
pub(crate) fn days(within: &str) -> Result<RangeInclusive<i64>> {
    let digits = |s: &str| s.bytes().all(|c| c.is_ascii_digit());
    let first = match (within.len(), within.split_once('-')) {
        (4, None) if digits(within) => format!("{within}-01-01"),
        (7, Some((y, m))) if y.len() == 4 && digits(y) && digits(m) => format!("{within}-01"),
        (10, _) if within.split('-').map(str::len).eq([4, 2, 2]) => within.into(),
        _ => {
            return Err(Error::invalid(
                "expected a year YYYY, month YYYY-MM or day YYYY-MM-DD",
            ));
        }
    };
    let start = NaiveDate::parse_from_str(&first, "%Y-%m-%d")
        .map_err(|_| Error::invalid("invalid year, month or day"))?;
    let end = match within.len() {
        4 => start + chrono::Months::new(12),
        7 => start + chrono::Months::new(1),
        _ => start + chrono::Days::new(1),
    };
    let day = |d: NaiveDate| i64::from(d.num_days_from_ce()) - 719_163;
    Ok(day(start)..=day(end) - 1)
}

/// Files per year, or per month or day inside `within`. A file crossing a
/// boundary counts in each period, as it does in the filtered file list.
pub(super) fn periods(s: &State, id: &Identity, args: &J) -> Result<J> {
    let (db, table) = catalog::find_table(s, id, str_field(args, "tableId")?)?;
    let within = args["within"].as_str();
    let interval = match within.map(str::len) {
        None => Interval::Year,
        Some(4) => Interval::Month,
        _ => Interval::Day,
    };
    let range = within.map(days).transpose()?;
    let mut undated = 0_u64;
    let mut out = std::collections::BTreeMap::<String, (u64, u64, u64)>::new();
    for file in db.segments(table) {
        let Some((start, end)) = file.bounds else {
            undated += 1;
            continue;
        };
        let (mut day, mut last) = (start.div_euclid(DAY), end.div_euclid(DAY));
        if let Some(range) = &range {
            day = day.max(*range.start());
            last = last.min(*range.end());
        }
        while day <= last {
            let period = interval.period(day);
            day = *days(&period)?.end() + 1;
            let sum = out.entry(period).or_default();
            sum.0 += 1;
            sum.1 += file.bytes;
            sum.2 += file.rows as u64;
        }
    }
    Ok(json!({
        "interval": interval.name(),
        "undatedCount": undated.to_string(),
        "periods": out.into_iter().map(|(period, (files, bytes, rows))| json!({
            "period": period, "fileCount": files.to_string(),
            "sizeBytes": bytes.to_string(), "rowCount": rows.to_string(),
        })).collect::<Vec<_>>(),
    }))
}
fn count(s: &State, id: &Identity, args: &J, cancel: &CancellationToken) -> Result<J> {
    let (_, table) = catalog::find_table(s, id, str_field(args, "tableId")?)?;
    if !table.schema.series {
        return Err(Error::invalid(
            "row counts over time need a time-series table",
        ));
    }
    let limit = i64::MIN.div_euclid(DAY)..=i64::MAX.div_euclid(DAY);
    let range = args["within"].as_str().map_or(Ok(limit), days)?;
    let interval = match args["interval"].as_str() {
        Some("YEAR") => Interval::Year,
        Some("MONTH") => Interval::Month,
        Some("DAY") => Interval::Day,
        _ => Interval::suited(table.day_span().map_or(0, |(first, last)| {
            last.min(*range.end()) - first.max(*range.start()) + 1
        })),
    };
    let too_many = || Error::limit("too many periods, choose a longer interval or one year");
    // Bulk files hold rows on their first and last day. Refuse before reading them.
    let known = table
        .run_edges()
        .filter(|day| range.contains(day))
        .map(|day| interval.period(day))
        .collect::<std::collections::BTreeSet<_>>();
    if known.len() > MAX_BUCKETS {
        return Err(too_many());
    }
    let buckets = table.rows_per(range, |day| interval.period(day), || cancel.is_cancelled())?;
    if buckets.len() > MAX_BUCKETS {
        return Err(too_many());
    }
    Ok(json!({
        "interval": interval.name(),
        "totalRows": buckets.values().sum::<u64>().to_string(),
        "buckets": buckets.iter()
            .map(|(period, rows)| json!({"period": period, "rowCount": rows.to_string()}))
            .collect::<Vec<_>>(),
    }))
}
pub(super) async fn histogram(app: &App, id: &Identity, args: &J) -> Result<J> {
    if !id.can_read() {
        return Err(Error::forbidden());
    }
    let permit = app
        .slots
        .clone()
        .try_acquire_owned()
        .map_err(|_| Error::new("53300", "no query slots available"))?;
    let state = app.node.read().await?;
    let ms = state.setting(0, "QUERY_TIMEOUT_MS", 30_000);
    let cancel = CancellationToken::new();
    // Counts of finished files are kept, so a retry after a timeout continues.
    let _guard = cancel.clone().drop_guard();
    let (id, args) = (id.clone(), args.clone());
    let task = tokio::task::spawn_blocking(move || {
        let _permit = permit;
        count(&state, &id, &args, &cancel)
    });
    tokio::time::timeout(std::time::Duration::from_millis(ms), task)
        .await
        .map_err(|_| Error::new("57014", "counting rows timed out, try again"))?
        .map_err(Error::internal)?
}

/// A file listed for a visible table. The block keeps it alive while in use.
struct Stored {
    file: File,
    _block: Option<Arc<crate::storage::Block>>,
}
fn open(s: &State, id: &Identity, table: &str, name: &str) -> Result<Stored> {
    let (db, table) = catalog::find_table(s, id, table)?;
    if let Some(block) = name
        .strip_suffix(".parquet")
        .and_then(|hash| table.files().find(|b| b.meta.hash == hash))
    {
        return Ok(Stored {
            file: block.checked_file(false)?,
            _block: Some(block.clone()),
        });
    }
    let archived = crate::archive::mounted(db)
        .filter(|a| a.catalog.schema.id == table.schema.id)
        .map_or(Ok(None), |a| a.part(name))?;
    let file = archived.ok_or_else(|| {
        Error::new(
            "42P01",
            "this node no longer uses that file, reload the file list",
        )
    })?;
    Ok(Stored { file, _block: None })
}
fn layout(name: &str, stored: &Stored) -> Result<J> {
    use parquet::file::reader::{FileReader, SerializedFileReader};
    let file = stored.file.try_clone().map_err(Error::internal)?;
    let size = file.metadata().map_err(Error::internal)?.len();
    let reader = SerializedFileReader::new(file).map_err(Error::internal)?;
    let meta = reader.metadata();
    let info = meta.file_metadata();
    let columns = (0..info.schema_descr().num_columns())
        .map(|i| {
            let chunks = || meta.row_groups().iter().map(move |g| g.column(i));
            let sum = |v: fn(&parquet::file::metadata::ColumnChunkMetaData) -> i64| {
                chunks().map(v).sum::<i64>().to_string()
            };
            let nulls = chunks()
                .map(|c| c.statistics()?.null_count_opt())
                .sum::<Option<u64>>();
            let codec = chunks()
                .next()
                .map_or_else(String::new, |c| format!("{:?}", c.compression()));
            json!({
                "name": info.schema_descr().column(i).path().string(),
                "compression": codec.split('(').next(),
                "compressedBytes": sum(|c| c.compressed_size()),
                "uncompressedBytes": sum(|c| c.uncompressed_size()),
                "nullCount": nulls.map(|n| n.to_string()),
            })
        })
        .collect::<Vec<_>>();
    Ok(json!({
        "fileName": name, "sizeBytes": size.to_string(), "rowCount": info.num_rows().to_string(),
        "rowGroupCount": meta.num_row_groups(), "createdBy": info.created_by(), "columns": columns,
    }))
}
pub(super) async fn describe(app: &App, id: &Identity, args: &J) -> Result<J> {
    if !id.can_read() {
        return Err(Error::forbidden());
    }
    let state = app.node.read().await?;
    let (id, args) = (id.clone(), args.clone());
    tokio::task::spawn_blocking(move || {
        let name = str_field(&args, "fileName")?;
        layout(
            name,
            &open(&state, &id, str_field(&args, "tableId")?, name)?,
        )
    })
    .await
    .map_err(Error::internal)?
}
/// Raw files can hold replaced and deleted values that queries never return,
/// so reading the table is not enough to download them.
pub async fn download(
    AxumState(app): AxumState<App>,
    remote: Option<axum::Extension<Identity>>,
    headers: HeaderMap,
    Path((table, name)): Path<(String, String)>,
) -> Result<Response> {
    let id = match remote {
        Some(axum::Extension(id)) => id,
        None => auth::authenticate(&app.node.config, &headers).await?,
    };
    if !id.admin() {
        return Err(Error::forbidden());
    }
    let state = app.node.read().await?;
    let actor = id.id.clone();
    let (stored, name) = tokio::task::spawn_blocking(move || {
        open(&state, &id, &table, &name).map(|stored| (stored, name))
    })
    .await
    .map_err(Error::internal)??;
    let size = stored.file.metadata().map_err(Error::internal)?.len();
    tracing::info!(%actor, file=%name, size, "table file download");
    let Stored { file, _block } = stored;
    let stream = ReaderStream::with_capacity(tokio::fs::File::from_std(file), 256 << 10)
        .inspect_ok(move |_| {
            let _pinned = &_block;
        });
    Ok((
        [
            (
                header::CONTENT_TYPE,
                "application/vnd.apache.parquet".to_owned(),
            ),
            (header::CONTENT_LENGTH, size.to_string()),
            (header::CACHE_CONTROL, "no-store".into()),
            (
                header::CONTENT_DISPOSITION,
                format!("attachment; filename=\"{name}\""),
            ),
        ],
        Body::from_stream(stream),
    )
        .into_response())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::Access;

    #[test]
    fn periods_cover_whole_utc_days() {
        assert_eq!(days("1970").unwrap(), 0..=364);
        assert_eq!(days("1970-02").unwrap(), 31..=58);
        assert_eq!(days("1969-12").unwrap(), -31..=-1);
        assert_eq!(days("1970-01-02").unwrap(), 1..=1);
        for bad in [
            "",
            "70",
            "1970-13",
            "1970-1",
            "+197",
            "1970-01-32",
            "1970-001-1",
        ] {
            assert!(days(bad).is_err(), "{bad}");
        }
        assert_eq!(Interval::Day.period(-1), "1969-12-31");
        assert_eq!(Interval::Month.period(31), "1970-02");
    }

    #[test]
    fn counts_and_files_follow_the_table() -> Result<()> {
        let dir = tempfile::tempdir().unwrap();
        let mut state = State::initial("lab");
        let mut id = Identity {
            id: "reader".into(),
            role: Access::Reader,
            databases: vec!["lab".into()],
        };
        // 1970-01-01, 1970-01-31, 1970-02-01 and 1971-01-01.
        let lines = "s v=1 0\ns v=2 2591999\ns v=3 2678400\ns v=4 31536000";
        let cmd = crate::ingest::prepare(&state, "lab", lines, "s", 0)?;
        state.apply(&cmd, 1)?;
        let table = state.table("lab", "s")?.schema.id.clone();
        let run = |s: &State, id: &Identity, args: J| {
            let mut args = args;
            args["tableId"] = json!(table);
            count(s, id, &args, &CancellationToken::new())
        };
        let (snapshot, _) = state.checkpoint(dir.path(), false)?;
        for s in [&state, &snapshot] {
            let all = run(s, &id, json!({}))?;
            assert_eq!(all["interval"], "MONTH");
            assert_eq!(all["totalRows"], "4");
            assert_eq!(
                all["buckets"],
                json!([
                    {"period":"1970-01","rowCount":"2"},
                    {"period":"1970-02","rowCount":"1"},
                    {"period":"1971-01","rowCount":"1"}
                ])
            );
            let january = run(s, &id, json!({"within":"1970-01"}))?;
            assert_eq!(january["interval"], "DAY");
            assert_eq!(january["totalRows"], "2");
        }
        let file = state_file(&snapshot)?;
        let detail = layout(&file, &open(&snapshot, &id, &table, &file)?)?;
        assert_eq!(detail["rowCount"], "1");
        assert_eq!(detail["columns"][0]["name"], "__mdb_key");
        assert_eq!(detail["columns"][0]["compression"], "ZSTD");
        for bad in ["../node.yaml", "x.parquet"] {
            assert!(open(&snapshot, &id, &table, bad).is_err());
        }
        id.databases.clear();
        assert!(open(&snapshot, &id, &table, &file).is_err());
        assert!(run(&snapshot, &id, json!({})).is_err());
        Ok(())
    }
    #[test]
    fn files_are_listed_by_start_time_across_pages() -> Result<()> {
        let dir = tempfile::tempdir().unwrap();
        let mut state = State::initial("lab");
        let id = Identity {
            id: "reader".into(),
            role: Access::Reader,
            databases: vec!["lab".into()],
        };
        // One file per checkpoint, written out of time order within a day.
        for (index, second) in [(1, 7200), (2, 90000), (3, 0), (4, 3600)] {
            let line = format!("s v=1 {second}");
            let cmd = crate::ingest::prepare(&state, "lab", &line, "s", 0)?;
            state.apply(&cmd, index)?;
            state = state.checkpoint(dir.path(), false)?.0;
        }
        let table = state.table("lab", "s")?.schema.id.clone();
        let mut args = json!({"tableId": table, "first": 3});
        let mut starts = vec![];
        loop {
            let page = catalog::query(&state, &id, "segments", &args)?;
            for file in page["items"].as_array().unwrap() {
                starts.push(file["minTime"].as_str().unwrap().to_owned());
            }
            if page["pageInfo"]["hasNextPage"] == false {
                break;
            }
            args["after"] = page["pageInfo"]["endCursor"].clone();
        }
        let expected = [0, 3600, 7200, 90000].map(|s| crate::value::timestamp(s * 1_000_000_000));
        assert_eq!(starts, expected);
        Ok(())
    }
    fn state_file(s: &State) -> Result<String> {
        let table = s.table("lab", "s")?;
        Ok(table.segments().next().unwrap().file_name)
    }
}
