//! What a version manager's listing of installable versions says (spec
//! 22.1): the stable versions in the output of `mise ls-remote <tool>`. Pure.
use super::versions::{Constraint, Match, VersionObservation};
use node_semver::Version;

/// Versions one listing keeps at most (Python's has about 1,100 lines).
pub const MAX_LISTED: usize = 4096;

/// The stable versions of a listing, one a line, in its order: `X.Y.Z` of
/// digits only, a leading `v` dropped. Other lines (`3.13-dev`,
/// `anaconda-2.4.0`, `27.0.0-alpha.0.1.0`, `3.3.0-rc1`, a warning) are left
/// out. At most [`MAX_LISTED`].
pub fn parse(output: &str) -> Vec<Version> {
    output
        .lines()
        .filter_map(|line| {
            let text = line.trim();
            let text = text.strip_prefix('v').unwrap_or(text);
            let parts: Vec<&str> = text.split('.').collect();
            let plain = parts.len() == 3
                && parts
                    .iter()
                    .all(|p| !p.is_empty() && p.bytes().all(|b| b.is_ascii_digit()));
            plain.then(|| Version::parse(text).ok()).flatten()
        })
        .take(MAX_LISTED)
        .collect()
}

/// The version an installer gives `constraints`, as setup-* actions choose
/// (spec 22.1): the highest stable version it already installed
/// (`installed`) that meets every constraint, else the highest stable one
/// it lists (`listed`). `None` when nothing meets them.
pub fn choose(
    constraints: &[Constraint],
    installed: &[Version],
    listed: &[Version],
) -> Option<Version> {
    let fits = |v: &&Version| {
        let seen = VersionObservation::Known((*v).clone());
        !v.is_prerelease() && constraints.iter().all(|c| c.matches(&seen) == Match::Match)
    };
    installed
        .iter()
        .filter(fits)
        .max()
        .or_else(|| listed.iter().filter(fits).max())
        .cloned()
}

#[cfg(test)]
mod tests {
    use super::*;

    fn v(text: &str) -> Version {
        Version::parse(text).unwrap()
    }

    #[test]
    fn only_plain_stable_versions_are_taken_in_order() {
        let output = "anaconda-2.4.0\n3.13.0\n3.13-dev\n  3.13.1  \nv22.1.0\n27.0.0-alpha.0.1.0\n\
                      3.3.0-rc1\n1.22\n1.2.3.4\n1..3\nmise WARN 3 newer releases hidden\n\
                      1.2.x\n.1.2\n";
        assert_eq!(parse(output), [v("3.13.0"), v("3.13.1"), v("22.1.0")]);
    }

    #[test]
    fn a_listing_is_bounded() {
        let output: String = (0..MAX_LISTED + 5).map(|i| format!("1.0.{i}\n")).collect();
        let parsed = parse(&output);
        assert_eq!(parsed.len(), MAX_LISTED);
        assert_eq!(
            parsed[MAX_LISTED - 1],
            v(&format!("1.0.{}", MAX_LISTED - 1))
        );
    }

    #[test]
    fn nothing_listed_is_nothing() {
        assert!(parse("").is_empty());
        assert!(parse("vv1.2.3\n").is_empty());
    }

    #[test]
    fn an_installed_version_in_range_wins_else_the_highest_listed() {
        let range = [Constraint::parse(">=3.13.0-0 <3.14.0-0").unwrap()];
        let listed = [
            v("3.12.9"),
            v("3.13.1"),
            v("3.13.4"),
            v("3.14.0"),
            v("3.13.5-rc.1"),
        ];
        assert_eq!(choose(&range, &[], &listed), Some(v("3.13.4")));
        // A prerelease the range admits is still not chosen.
        let next = [Constraint::parse(">=3.14.0-0 <3.15.0-0").unwrap()];
        assert_eq!(
            choose(&next, &[v("3.14.0-rc.1")], &[v("3.14.0-rc.2")]),
            None
        );
        assert_eq!(
            choose(
                &range,
                &[v("3.14.1"), v("3.13.1"), v("3.13.0-rc.1")],
                &listed
            ),
            Some(v("3.13.1"))
        );
        assert_eq!(choose(&range, &[v("3.14.1")], &listed), Some(v("3.13.4")));
        assert_eq!(choose(&range, &[], &[v("3.12.9")]), None);
        assert_eq!(choose(&range, &[], &[]), None);
        // Every constraint counts.
        let both = [range[0].clone(), Constraint::parse("<3.13.2").unwrap()];
        assert_eq!(choose(&both, &[], &listed), Some(v("3.13.1")));
    }
}
