//! Metric families as Prometheus text exposition (format 0.0.4) and as JSON.
//! Pure: no clock, no I/O.

use serde_json::{json, Value};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Kind {
    Counter,
    Gauge,
    /// Only the `_sum` and `_count` samples; no quantiles.
    Summary,
}

impl Kind {
    fn word(self) -> &'static str {
        match self {
            Kind::Counter => "counter",
            Kind::Gauge => "gauge",
            Kind::Summary => "summary",
        }
    }
}

#[derive(Debug, Clone, PartialEq)]
pub struct Sample {
    /// Appended to the family name (`""`, `"_sum"`, `"_count"`).
    pub suffix: &'static str,
    pub labels: Vec<(&'static str, String)>,
    pub value: f64,
}

/// The samples of one family are written together, after its `# HELP` and
/// `# TYPE` lines.
#[derive(Debug, Clone, PartialEq)]
pub struct Family {
    pub name: &'static str,
    pub kind: Kind,
    pub help: &'static str,
    pub samples: Vec<Sample>,
}

fn escape_help(text: &str) -> String {
    text.replace('\\', "\\\\").replace('\n', "\\n")
}

fn escape_label(text: &str) -> String {
    text.replace('\\', "\\\\")
        .replace('"', "\\\"")
        .replace('\n', "\\n")
}

/// Rust writes an integral float without a fraction and never with an
/// exponent; the three special values go by their exposition names.
fn number(value: f64) -> String {
    if value.is_nan() {
        "NaN".into()
    } else if value.is_infinite() {
        if value.is_sign_negative() {
            "-Inf"
        } else {
            "+Inf"
        }
        .into()
    } else {
        format!("{value}")
    }
}

fn json_number(value: f64) -> Value {
    if value.fract() == 0.0 && value.abs() < 1e15 {
        json!(value as i64)
    } else {
        serde_json::Number::from_f64(value).map_or(Value::Null, Value::Number)
    }
}

/// The text a scraper reads: every family once, its samples contiguous, a
/// trailing newline.
pub fn prometheus(families: &[Family]) -> String {
    let mut out = String::new();
    for family in families {
        out.push_str(&format!(
            "# HELP {} {}\n# TYPE {} {}\n",
            family.name,
            escape_help(family.help),
            family.name,
            family.kind.word()
        ));
        for sample in &family.samples {
            out.push_str(family.name);
            out.push_str(sample.suffix);
            if !sample.labels.is_empty() {
                let labels: Vec<String> = sample
                    .labels
                    .iter()
                    .map(|(name, value)| format!("{name}=\"{}\"", escape_label(value)))
                    .collect();
                out.push_str(&format!("{{{}}}", labels.join(",")));
            }
            out.push_str(&format!(" {}\n", number(sample.value)));
        }
    }
    out
}

/// `{"metrics":[{"name","type","help","samples":[{"name","labels","value"}]}]}`.
/// `name` of a sample is the full sample name (the family's plus the suffix).
pub fn json(families: &[Family]) -> Value {
    let metrics: Vec<Value> = families
        .iter()
        .map(|family| {
            let samples: Vec<Value> = family
                .samples
                .iter()
                .map(|sample| {
                    let labels: serde_json::Map<String, Value> = sample
                        .labels
                        .iter()
                        .map(|(name, value)| (name.to_string(), json!(value)))
                        .collect();
                    json!({
                        "name": format!("{}{}", family.name, sample.suffix),
                        "labels": labels,
                        "value": json_number(sample.value),
                    })
                })
                .collect();
            json!({
                "name": family.name,
                "type": family.kind.word(),
                "help": family.help,
                "samples": samples,
            })
        })
        .collect();
    json!({ "metrics": metrics })
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;

    fn sample(suffix: &'static str, labels: &[(&'static str, &str)], value: f64) -> Sample {
        Sample {
            suffix,
            labels: labels.iter().map(|(k, v)| (*k, v.to_string())).collect(),
            value,
        }
    }

    fn family(name: &'static str, kind: Kind, samples: Vec<Sample>) -> Family {
        Family {
            name,
            kind,
            help: "help",
            samples,
        }
    }

    fn name_ok(name: &str, colon: bool) -> bool {
        let mut chars = name.chars();
        chars
            .next()
            .is_some_and(|c| c.is_ascii_alphabetic() || c == '_' || (colon && c == ':'))
            && chars.all(|c| c.is_ascii_alphanumeric() || c == '_' || (colon && c == ':'))
    }

    /// `name{k="v",...} value` with the escapes read back: (name, labels, value).
    pub(crate) fn parse_sample(line: &str) -> (String, Vec<(String, String)>, String) {
        let (head, value) = line.rsplit_once(' ').expect("a value");
        let Some((name, body)) = head.split_once('{') else {
            return (head.into(), vec![], value.into());
        };
        let mut chars = body.strip_suffix('}').expect("closing brace").chars();
        let mut labels = Vec::new();
        loop {
            let key: String = chars.by_ref().take_while(|c| *c != '=').collect();
            if key.is_empty() {
                break;
            }
            assert_eq!(chars.next(), Some('"'));
            let mut text = String::new();
            loop {
                match chars.next().expect("closing quote") {
                    '\\' => text.push(match chars.next().expect("an escape") {
                        'n' => '\n',
                        c => c,
                    }),
                    '"' => break,
                    c => {
                        assert_ne!(c, '\n');
                        text.push(c);
                    }
                }
            }
            labels.push((key, text));
            if let Some(c) = chars.next() {
                assert_eq!(c, ',');
            }
        }
        (name.into(), labels, value.into())
    }

    #[test]
    fn a_family_has_help_and_type_before_its_samples() {
        let text = prometheus(&[
            family(
                "belt_a",
                Kind::Gauge,
                vec![
                    sample("", &[("state", "x")], 2.0),
                    sample("", &[("state", "y")], 0.0),
                ],
            ),
            family("belt_b", Kind::Counter, vec![sample("", &[], 7.0)]),
        ]);
        assert_eq!(
            text,
            "# HELP belt_a help\n# TYPE belt_a gauge\nbelt_a{state=\"x\"} 2\nbelt_a{state=\"y\"} 0\n\
             # HELP belt_b help\n# TYPE belt_b counter\nbelt_b 7\n"
        );
        assert_eq!(
            parse_sample("belt_b 7"),
            ("belt_b".into(), vec![], "7".into())
        );
    }

    #[test]
    fn a_summary_has_only_sum_and_count_samples() {
        let text = prometheus(&[family(
            "belt_d",
            Kind::Summary,
            vec![sample("_sum", &[], 12.5), sample("_count", &[], 3.0)],
        )]);
        assert_eq!(
            text,
            "# HELP belt_d help\n# TYPE belt_d summary\nbelt_d_sum 12.5\nbelt_d_count 3\n"
        );
    }

    #[test]
    fn an_empty_family_still_declares_itself() {
        assert_eq!(
            prometheus(&[family("belt_e", Kind::Gauge, vec![])]),
            "# HELP belt_e help\n# TYPE belt_e gauge\n"
        );
        assert_eq!(prometheus(&[]), "");
    }

    #[test]
    fn help_and_label_values_are_escaped() {
        let hostile = "a\"b\\c\nd";
        let text = prometheus(&[Family {
            name: "belt_h",
            kind: Kind::Gauge,
            help: "back\\slash \"quoted\"\nnext",
            samples: vec![sample("", &[("worker", hostile)], 1.0)],
        }]);
        // HELP escapes backslash and newline only; label values also the quote.
        assert_eq!(
            text,
            "# HELP belt_h back\\\\slash \"quoted\"\\nnext\n# TYPE belt_h gauge\n\
             belt_h{worker=\"a\\\"b\\\\c\\nd\"} 1\n"
        );
        assert_eq!(text.lines().count(), 3, "no raw newline leaks");
    }

    #[test]
    fn every_sample_line_parses_and_round_trips_hostile_labels() {
        let hostile = [
            "plain",
            "q\"uote",
            "back\\slash",
            "new\nline",
            "}{,=\" x",
            "日本語",
        ];
        let samples: Vec<Sample> = hostile
            .iter()
            .enumerate()
            .map(|(i, w)| sample("", &[("worker", w), ("state", "up")], i as f64))
            .collect();
        let text = prometheus(&[family("belt_w", Kind::Gauge, samples)]);
        let lines: Vec<&str> = text.lines().filter(|l| !l.starts_with('#')).collect();
        assert_eq!(lines.len(), hostile.len());
        for (i, line) in lines.iter().enumerate() {
            let (name, labels, value) = parse_sample(line);
            assert_eq!(name, "belt_w");
            assert!(name_ok(&name, true));
            assert_eq!(labels[0], ("worker".into(), hostile[i].into()), "{line}");
            assert_eq!(labels[1], ("state".into(), "up".into()));
            assert_eq!(value, i.to_string());
        }
        assert!(text.ends_with('\n'));
    }

    #[test]
    fn numbers_are_written_as_the_format_reads_them() {
        assert_eq!(number(0.0), "0");
        assert_eq!(number(42.0), "42");
        assert_eq!(number(-3.0), "-3");
        assert_eq!(number(0.25), "0.25");
        assert_eq!(number(f64::NAN), "NaN");
        assert_eq!(number(f64::INFINITY), "+Inf");
        assert_eq!(number(f64::NEG_INFINITY), "-Inf");
        assert_eq!(number(1e15), "1000000000000000");
        assert_eq!(number(17_179_869_184.0), "17179869184");
        assert_eq!(number(0.1 + 0.2), "0.30000000000000004");
        assert_eq!(number(999_999_999_999_999.0), "999999999999999");
    }

    #[test]
    fn json_keeps_the_structure_and_integers() {
        let families = [
            family(
                "belt_a",
                Kind::Gauge,
                vec![sample("", &[("worker", "w\"1")], 3.0)],
            ),
            family(
                "belt_d",
                Kind::Summary,
                vec![sample("_sum", &[], 1.5), sample("_count", &[], 2.0)],
            ),
        ];
        let value = json(&families);
        assert_eq!(
            value,
            json!({"metrics": [
                {"name":"belt_a","type":"gauge","help":"help","samples":[
                    {"name":"belt_a","labels":{"worker":"w\"1"},"value":3}]},
                {"name":"belt_d","type":"summary","help":"help","samples":[
                    {"name":"belt_d_sum","labels":{},"value":1.5},
                    {"name":"belt_d_count","labels":{},"value":2}]},
            ]})
        );
        assert!(value["metrics"][0]["samples"][0]["value"].is_i64());
        assert_eq!(json_number(f64::NAN), Value::Null);
        assert!(json_number(999_999_999_999_999.0).is_i64());
        assert!(json_number(1e15).is_f64());
        assert!(json_number(-1e15).is_f64());
        assert!(json_number(0.5).is_f64());
        assert_eq!(json(&[]), json!({"metrics": []}));
    }

    #[test]
    fn the_counter_type_is_named() {
        assert_eq!(Kind::Counter.word(), "counter");
        assert!(prometheus(&[family("belt_c", Kind::Counter, vec![])])
            .contains("# TYPE belt_c counter"));
    }
}
