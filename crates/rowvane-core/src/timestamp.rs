const MONTH_START: [i64; 13] = [0, 31, 59, 90, 120, 151, 181, 212, 243, 273, 304, 334, 365];

pub(crate) fn parse(input: &str) -> Option<i64> {
    if !(20..=32).contains(&input.len()) {
        return None;
    }
    let (date, time) = input.split_once('T')?;
    let [year @ .., b'-', m1, m2, b'-', d1, d2] = date.as_bytes() else {
        return None;
    };
    if year.len() != 4 {
        return None;
    }
    let year = digits(year)?;
    let month = usize::try_from(digits(&[*m1, *m2])?).ok()?;
    let day = digits(&[*d1, *d2])?;
    if year == 0 || !(1..=12).contains(&month) || day == 0 {
        return None;
    }
    let leap = year % 4 == 0 && (year % 100 != 0 || year % 400 == 0);
    let february = i64::from(leap && month == 2);
    if day > MONTH_START[month] - MONTH_START[month - 1] + february {
        return None;
    }
    let days = days_before_year(year) - days_before_year(1970)
        + MONTH_START[month - 1]
        + i64::from(leap && month > 2)
        + day
        - 1;

    let [h1, h2, b':', m1, m2, b':', s1, s2, suffix @ ..] = time.as_bytes() else {
        return None;
    };
    let seconds = clock(
        digits(&[*h1, *h2])?,
        digits(&[*m1, *m2])?,
        digits(&[*s1, *s2])?,
    )?;
    let (fraction, zone) = if let [b'.', rest @ ..] = suffix {
        let end = rest.iter().position(|b| !b.is_ascii_digit())?;
        if !(1..=6).contains(&end) {
            return None;
        }
        let (fraction, zone) = rest.split_at(end);
        (digits(fraction)? * 10_i64.pow((6 - end) as u32), zone)
    } else {
        (0, suffix)
    };
    let offset = match zone {
        [b'Z'] => 0,
        [sign @ (b'+' | b'-'), h1, h2, b':', m1, m2] => {
            let seconds = clock(digits(&[*h1, *h2])?, digits(&[*m1, *m2])?, 0)?;
            if *sign == b'-' {
                // The ISO 8601 offset profile excludes negative zero.
                if seconds == 0 {
                    return None;
                }
                -seconds
            } else {
                seconds
            }
        }
        _ => return None,
    };
    // A four-digit year bounds the entire calculation within i64 microseconds.
    Some((days * 86_400 + seconds - offset) * 1_000_000 + fraction)
}

fn days_before_year(year: i64) -> i64 {
    let previous = year - 1;
    previous * 365 + previous / 4 - previous / 100 + previous / 400
}

fn digits(bytes: &[u8]) -> Option<i64> {
    bytes.iter().try_fold(0, |value, byte| {
        byte.is_ascii_digit()
            .then(|| value * 10 + i64::from(byte - b'0'))
    })
}

fn clock(hour: i64, minute: i64, second: i64) -> Option<i64> {
    (hour < 24 && minute < 60 && second < 60).then_some(hour * 3600 + minute * 60 + second)
}
