/// Parses `YYYYMMDDTHHMMSSZ` into seconds since 1970. Refuses dates that do
/// not exist, such as 30 February.
pub(crate) fn parse_amz_date(s: &str) -> Option<i64> {
    let b: &[u8; 16] = s.as_bytes().try_into().ok()?;
    if b[8] != b'T' || b[15] != b'Z' {
        return None;
    }
    let num = |range: std::ops::Range<usize>| {
        b[range].iter().try_fold(0i64, |n, c| {
            c.is_ascii_digit().then(|| n * 10 + i64::from(c - b'0'))
        })
    };
    let (year, month, day) = (num(0..4)?, num(4..6)?, num(6..8)?);
    let (hour, minute, second) = (num(9..11)?, num(11..13)?, num(13..15)?);
    if year < 1970 || hour > 23 || minute > 59 || second > 59 {
        return None;
    }
    let leap = year % 4 == 0 && (year % 100 != 0 || year % 400 == 0);
    let month_len = match month {
        1 | 3 | 5 | 7 | 8 | 10 | 12 => 31,
        4 | 6 | 9 | 11 => 30,
        2 if leap => 29,
        2 => 28,
        _ => return None,
    };
    if !(1..=month_len).contains(&day) {
        return None;
    }
    Some(days_since_1970(year, month, day) * 86400 + hour * 3600 + minute * 60 + second)
}

/// Counts days with the year starting in March, so that a leap day comes last.
fn days_since_1970(year: i64, month: i64, day: i64) -> i64 {
    let y = if month <= 2 { year - 1 } else { year };
    let day_of_year = (153 * ((month + 9) % 12) + 2) / 5 + day - 1;
    y * 365 + y / 4 - y / 100 + y / 400 + day_of_year - 719_468
}

#[cfg(test)]
mod tests {
    use super::parse_amz_date;

    #[test]
    fn known_dates() {
        for (s, want) in [
            ("19700101T000000Z", 0),
            ("20000229T000000Z", 951_782_400),
            ("20130524T000000Z", 1_369_353_600),
            ("20241231T235959Z", 1_735_689_599),
        ] {
            assert_eq!(parse_amz_date(s), Some(want), "{s}");
        }
        for s in [
            "20230229T000000Z",
            "20130524T240000Z",
            "20131301T000000Z",
            "",
            "20130524T000000",
        ] {
            assert_eq!(parse_amz_date(s), None, "{s}");
        }
    }
}
