//! One audit record and the times it carries. Pure: no I/O, no clock (the
//! caller passes "now").
//!
//! A record is built from this allowlisted struct only: what it does not
//! name (a run's `spec_json`, argv, environment, secret values) can never
//! reach the log.

use serde::Serialize;

/// The version of the record shape (`schema_version` of every line).
pub const SCHEMA_VERSION: u32 = 1;

/// One line of `audit.jsonl`. Absent fields are left out of the line.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize)]
pub struct Record {
    pub schema_version: u32,
    /// UTC, ISO-8601 with milliseconds (`2026-12-11T03:04:05.678Z`).
    pub ts: String,
    pub event: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub os_user: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub host: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub cluster_id: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub run_id: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub task_id: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub attempt_id: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub repo: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub branch: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub commit: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub worker_id: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub outcome: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub exit_code: Option<i64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub signal: Option<i64>,
    /// Why an attempt was retired (an internal reason word such as `steal`).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub reason: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub duration_ms: Option<u64>,
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub reused_from: Vec<String>,
    /// The secret files of a run by name (path in the checkout): never a
    /// value.
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub secret_names: Vec<String>,
}

impl Record {
    /// A record of `event` at `at_ms` (milliseconds since the Unix epoch).
    pub fn new(event: &str, at_ms: u64) -> Self {
        Record {
            schema_version: SCHEMA_VERSION,
            ts: format_ts(at_ms),
            event: event.to_string(),
            ..Record::default()
        }
    }

    /// The record as one line of the log, `\n` included.
    pub fn line(&self) -> String {
        let mut line = serde_json::to_string(self).expect("a record serializes");
        line.push('\n');
        line
    }
}

const DAY_MS: u64 = 86_400_000;

/// Days since 1970-01-01 → (year, month, day), proleptic Gregorian
/// (H. Hinnant's `civil_from_days`).
fn civil_from_days(days: i64) -> (i64, u32, u32) {
    let z = days + 719_468;
    let era = z.div_euclid(146_097);
    let doe = z.rem_euclid(146_097);
    let yoe = (doe - doe / 1460 + doe / 36_524 - doe / 146_096) / 365;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let day = (doy - (153 * mp + 2) / 5 + 1) as u32;
    let month = if mp < 10 { mp + 3 } else { mp - 9 } as u32;
    let year = yoe + era * 400 + i64::from(month <= 2);
    (year, month, day)
}

/// (year, month, day) → days since 1970-01-01 (`days_from_civil`).
fn days_from_civil(year: i64, month: u32, day: u32) -> i64 {
    let y = if month <= 2 { year - 1 } else { year };
    let era = y.div_euclid(400);
    let yoe = y.rem_euclid(400);
    let m = i64::from(month);
    let mp = if m > 2 { m - 3 } else { m + 9 };
    let doy = (153 * mp + 2) / 5 + i64::from(day) - 1;
    let doe = yoe * 365 + yoe / 4 - yoe / 100 + doy;
    era * 146_097 + doe - 719_468
}

/// `at_ms` as `YYYY-MM-DDTHH:MM:SS.mmmZ`.
pub fn format_ts(at_ms: u64) -> String {
    let (year, month, day) = civil_from_days((at_ms / DAY_MS) as i64);
    let in_day = at_ms % DAY_MS;
    let (h, m, s, ms) = (
        in_day / 3_600_000,
        in_day / 60_000 % 60,
        in_day / 1000 % 60,
        in_day % 1000,
    );
    format!("{year:04}-{month:02}-{day:02}T{h:02}:{m:02}:{s:02}.{ms:03}Z")
}

fn number(text: &str, len: usize) -> Option<u32> {
    (text.len() == len && text.bytes().all(|b| b.is_ascii_digit()))
        .then(|| text.parse().ok())
        .flatten()
}

fn days_in_month(year: i64, month: u32) -> u32 {
    let leap = (year % 4 == 0 && year % 100 != 0) || year % 400 == 0;
    match month {
        2 if leap => 29,
        2 => 28,
        4 | 6 | 9 | 11 => 30,
        _ => 31,
    }
}

/// A UTC time: `YYYY-MM-DD`, or `YYYY-MM-DDTHH:MM:SS` with an optional
/// fraction (milliseconds are kept, finer digits dropped) and `Z`. Times
/// before 1970 are refused.
pub fn parse_ts(text: &str) -> Option<u64> {
    let (date, time) = match text.split_once('T') {
        Some((date, time)) => (date, Some(time.strip_suffix('Z')?)),
        None => (text, None),
    };
    let mut parts = date.split('-');
    let year = number(parts.next()?, 4)?;
    let month = number(parts.next()?, 2)?;
    let day = number(parts.next()?, 2)?;
    if parts.next().is_some()
        || !(1..=12).contains(&month)
        || day == 0
        || day > days_in_month(i64::from(year), month)
    {
        return None;
    }
    let days = days_from_civil(i64::from(year), month, day);
    let mut ms = u64::try_from(days).ok()? * DAY_MS;
    if let Some(time) = time {
        let (clock, fraction) = match time.split_once('.') {
            Some((clock, fraction)) => (clock, Some(fraction)),
            None => (time, None),
        };
        let mut hms = clock.split(':');
        let h = number(hms.next()?, 2)?;
        let m = number(hms.next()?, 2)?;
        let s = number(hms.next()?, 2)?;
        if hms.next().is_some() || h > 23 || m > 59 || s > 59 {
            return None;
        }
        ms += u64::from(h * 3600 + m * 60 + s) * 1000;
        if let Some(fraction) = fraction {
            if fraction.is_empty() || !fraction.bytes().all(|b| b.is_ascii_digit()) {
                return None;
            }
            let digits = format!("{:0<3}", &fraction[..fraction.len().min(3)]);
            ms += u64::from(number(&digits, 3)?);
        }
    }
    Some(ms)
}

/// `--since`: a UTC time ([`parse_ts`]) or a duration back from `now_ms`,
/// a whole number with `s`, `m`, `h` or `d` (`90m`, `24h`, `7d`).
pub fn parse_since(text: &str, now_ms: u64) -> Result<u64, String> {
    if let Some(at) = parse_ts(text) {
        return Ok(at);
    }
    let bad = || {
        format!(
            "--since {text:?}: expected an ISO-8601 UTC time (2026-12-01T00:00:00Z) \
             or a duration such as 90m, 24h, 7d"
        )
    };
    let unit_ms = match text.chars().last() {
        Some('s') => 1000,
        Some('m') => 60_000,
        Some('h') => 3_600_000,
        Some('d') => DAY_MS,
        _ => return Err(bad()),
    };
    let count = &text[..text.len() - 1];
    if count.is_empty() || !count.bytes().all(|b| b.is_ascii_digit()) {
        return Err(bad());
    }
    let count: u64 = count.parse().map_err(|_| bad())?;
    let back = count.checked_mul(unit_ms).ok_or_else(bad)?;
    Ok(now_ms.saturating_sub(back))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn formats_utc_with_milliseconds() {
        assert_eq!(format_ts(0), "1970-01-01T00:00:00.000Z");
        // 2026-12-11T03:04:05.678Z
        let at = parse_ts("2026-12-11T03:04:05.678Z").unwrap();
        assert_eq!(format_ts(at), "2026-12-11T03:04:05.678Z");
        assert_eq!(at, 1_796_958_245_678);
        // the last millisecond of a leap day, and the day after
        let leap = parse_ts("2024-02-29T23:59:59.999Z").unwrap();
        assert_eq!(format_ts(leap), "2024-02-29T23:59:59.999Z");
        assert_eq!(format_ts(leap + 1), "2024-03-01T00:00:00.000Z");
        assert_eq!(format_ts(951_782_400_000), "2000-02-29T00:00:00.000Z");
        assert_eq!(format_ts(4_107_542_400_000), "2100-03-01T00:00:00.000Z");
        assert_eq!(format_ts(1_704_067_199_000), "2023-12-31T23:59:59.000Z");
    }

    #[test]
    fn round_trips_every_month_end() {
        for (year, month) in [(2023, 1), (2023, 2), (2024, 2), (1900, 2), (2000, 2)] {
            for month in month..=12 {
                let last = days_in_month(year, month);
                let text = format!("{year:04}-{month:02}-{last:02}T12:00:00.000Z");
                if year < 1970 {
                    assert_eq!(parse_ts(&text), None);
                    continue;
                }
                assert_eq!(format_ts(parse_ts(&text).unwrap()), text);
            }
        }
        assert_eq!(days_in_month(1900, 2), 28);
        assert_eq!(days_in_month(2000, 2), 29);
        assert_eq!(days_in_month(2023, 4), 30);
    }

    #[test]
    fn parses_dates_times_and_fractions() {
        assert_eq!(parse_ts("1970-01-02"), Some(DAY_MS));
        assert_eq!(parse_ts("1970-01-01T00:00:01Z"), Some(1000));
        assert_eq!(parse_ts("1970-01-01T00:00:01.5Z"), Some(1500));
        assert_eq!(parse_ts("1970-01-01T00:00:01.25Z"), Some(1250));
        assert_eq!(parse_ts("1970-01-01T00:00:01.123456Z"), Some(1123));
        assert_eq!(parse_ts("1970-01-01T01:02:03Z"), Some(3_723_000));
        for bad in [
            "",
            "1970-01-01T00:00:00",
            "1970-01-01T00:00:00+00:00",
            "1970-1-01",
            "1970-01-01-01",
            "1970-13-01",
            "1970-00-01",
            "1970-01-00",
            "1970-02-29",
            "1970-01-32",
            "1970-01-01T24:00:00Z",
            "1970-01-01T00:60:00Z",
            "1970-01-01T00:00:60Z",
            "1970-01-01T00:00Z",
            "1970-01-01T00:00:00:00Z",
            "1970-01-01T00:00:00.Z",
            "1970-01-01T00:00:00.1aZ",
            "1969-12-31T23:59:59Z",
            "+970-01-01",
            "1970",
            "1970-01",
        ] {
            assert_eq!(parse_ts(bad), None, "{bad}");
        }
        assert_eq!(parse_ts("2026-12-31"), parse_ts("2026-12-31T00:00:00Z"));
    }

    #[test]
    fn since_is_a_time_or_a_duration_back() {
        let now = 10 * DAY_MS;
        assert_eq!(parse_since("1970-01-03T00:00:00Z", now), Ok(2 * DAY_MS));
        assert_eq!(parse_since("30s", now), Ok(now - 30_000));
        assert_eq!(parse_since("90m", now), Ok(now - 90 * 60_000));
        assert_eq!(parse_since("24h", now), Ok(now - DAY_MS));
        assert_eq!(parse_since("7d", now), Ok(3 * DAY_MS));
        assert_eq!(parse_since("0d", now), Ok(now));
        assert_eq!(parse_since("11d", now), Ok(0));
        for bad in [
            "",
            "d",
            "7",
            "7w",
            "-7d",
            "+7d",
            "7.5h",
            "99999999999999999999d",
            "999999999999999999d",
        ] {
            let error = parse_since(bad, now).unwrap_err();
            assert!(error.contains("--since"), "{bad}: {error}");
        }
    }

    #[test]
    fn a_record_leaves_absent_fields_out() {
        let mut record = Record::new("admin.init", 0);
        assert_eq!(
            record.line(),
            "{\"schema_version\":1,\"ts\":\"1970-01-01T00:00:00.000Z\",\"event\":\"admin.init\"}\n"
        );
        record.exit_code = Some(0);
        record.reused_from = vec!["run_a".into()];
        let value: serde_json::Value = serde_json::from_str(&record.line()).unwrap();
        assert_eq!(value["exit_code"], 0);
        assert_eq!(value["reused_from"], serde_json::json!(["run_a"]));
        assert!(value.get("secret_names").is_none());
    }
}
