//! UTC civil days as 10 ASCII bytes (`YYYY-MM-DD`). No clock.

use crate::ContractError;

/// Length of `YYYY-MM-DD`.
pub const UTC_DAY_LEN: usize = 10;

const MIN_YEAR: i32 = 1970;
const MAX_YEAR: i32 = 9999;

/// Reject anything other than a real UTC calendar day in `1970-01-01`..=`9999-12-31`.
pub fn validate_utc_day(day: &str) -> Result<(), ContractError> {
    let (year, month, day_of_month) = parse_utc_day(day)?;
    let back = civil_from_days(days_from_civil(year, month, day_of_month));
    if back == (year, month, day_of_month) {
        Ok(())
    } else {
        Err(ContractError::Invalid("utc_day"))
    }
}

/// Format the UTC day that contains `unix_ms`.
pub fn utc_day_from_unix_ms(unix_ms: u64) -> Result<String, ContractError> {
    let days =
        i64::try_from(unix_ms / 86_400_000).map_err(|_| ContractError::Invalid("utc_day"))?;
    format_parts(civil_from_days(days))
}

/// Return the UTC day `delta_days` away from `day`.
pub fn shift_utc_day(day: &str, delta_days: i32) -> Result<String, ContractError> {
    let (year, month, day_of_month) = parse_utc_day(day)?;
    if civil_from_days(days_from_civil(year, month, day_of_month)) != (year, month, day_of_month) {
        return Err(ContractError::Invalid("utc_day"));
    }
    let shifted = days_from_civil(year, month, day_of_month)
        .checked_add(i64::from(delta_days))
        .filter(|days| *days >= 0)
        .ok_or(ContractError::Invalid("utc_day"))?;
    format_parts(civil_from_days(shifted))
}

fn parse_utc_day(day: &str) -> Result<(i32, u32, u32), ContractError> {
    let bytes = day.as_bytes();
    if bytes.len() != UTC_DAY_LEN || bytes[4] != b'-' || bytes[7] != b'-' {
        return Err(ContractError::Invalid("utc_day"));
    }
    let year = parse_digits(&bytes[0..4])?;
    let month = parse_digits(&bytes[5..7])?;
    let day_of_month = parse_digits(&bytes[8..10])?;
    if !(MIN_YEAR..=MAX_YEAR).contains(&year)
        || !(1..=12).contains(&month)
        || !(1..=31).contains(&day_of_month)
    {
        return Err(ContractError::Invalid("utc_day"));
    }
    Ok((year, month as u32, day_of_month as u32))
}

fn parse_digits(bytes: &[u8]) -> Result<i32, ContractError> {
    let mut value = 0i32;
    for byte in bytes {
        if !byte.is_ascii_digit() {
            return Err(ContractError::Invalid("utc_day"));
        }
        value = value * 10 + i32::from(byte - b'0');
    }
    Ok(value)
}

fn format_parts(parts: (i32, u32, u32)) -> Result<String, ContractError> {
    let (year, month, day) = parts;
    if !(MIN_YEAR..=MAX_YEAR).contains(&year) {
        return Err(ContractError::Invalid("utc_day"));
    }
    Ok(format!("{year:04}-{month:02}-{day:02}"))
}

/// Howard Hinnant's `days_from_civil`, for years this crate accepts (so the era is non-negative).
const fn days_from_civil(year: i32, month: u32, day: u32) -> i64 {
    let shifted = year as i64 - if month <= 2 { 1 } else { 0 };
    let era = shifted / 400;
    let year_of_era = (shifted - era * 400) as u64;
    let month_index = if month > 2 { month - 3 } else { month + 9 };
    let day_of_year = (153 * month_index as u64 + 2) / 5 + day as u64 - 1;
    let day_of_era = year_of_era * 365 + year_of_era / 4 - year_of_era / 100 + day_of_year;
    era * 146097 + day_of_era as i64 - 719468
}

const fn civil_from_days(days: i64) -> (i32, u32, u32) {
    let z = days + 719468;
    let era = z / 146097;
    let day_of_era = (z - era * 146097) as u64;
    let year_of_era =
        (day_of_era - day_of_era / 1460 + day_of_era / 36524 - day_of_era / 146096) / 365;
    let year = year_of_era as i64 + era * 400;
    let day_of_year = day_of_era - (365 * year_of_era + year_of_era / 4 - year_of_era / 100);
    let month_part = (5 * day_of_year + 2) / 153;
    let day = day_of_year - (153 * month_part + 2) / 5 + 1;
    let month = if month_part < 10 {
        month_part + 3
    } else {
        month_part - 9
    };
    let year = if month <= 2 { year + 1 } else { year };
    (year as i32, month as u32, day as u32)
}

const fn day_is(days: i64, year: i32, month: u32, day: u32) -> bool {
    let civil = civil_from_days(days);
    civil.0 == year && civil.1 == month && civil.2 == day
}

const _: () = {
    assert!(days_from_civil(1970, 1, 1) == 0);
    assert!(days_from_civil(1970, 1, 2) == 1);
    assert!(days_from_civil(2020, 1, 1) == 18_262);
    assert!(days_from_civil(2020, 2, 29) == 18_321);
    assert!(days_from_civil(2020, 3, 1) == 18_322);
    assert!(days_from_civil(2021, 1, 1) == 18_628);
    assert!(day_is(0, 1970, 1, 1));
    assert!(day_is(18_321, 2020, 2, 29));
    assert!(day_is(18_628, 2021, 1, 1));
    assert!(day_is(days_from_civil(2020, 2, 28) + 1, 2020, 2, 29));
    assert!(day_is(days_from_civil(2020, 12, 31) + 1, 2021, 1, 1));
};
