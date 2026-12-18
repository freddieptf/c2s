//! Positions in the write-ahead log, written the way Postgres does: `16/B374D848`.

pub fn parse(text: &str) -> Option<u64> {
    let (high, low) = text.split_once('/')?;
    let high = u32::from_str_radix(high, 16).ok()?;
    let low = u32::from_str_radix(low, 16).ok()?;
    Some((u64::from(high) << 32) | u64::from(low))
}

pub fn format(lsn: u64) -> String {
    format!("{:X}/{:X}", lsn >> 32, lsn as u32)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_position_survives_the_round_trip() {
        assert_eq!(parse("16/B374D848"), Some(0x16_B374_D848));
        assert_eq!(format(0x16_B374_D848), "16/B374D848");
        assert_eq!(parse("0/0"), Some(0));
        assert_eq!(format(0), "0/0");
    }

    #[test]
    fn what_is_not_a_position_is_refused() {
        assert_eq!(parse("0"), None);
        assert_eq!(parse("a/b/c"), None);
        assert_eq!(parse("{\"at\":1}"), None);
        assert_eq!(parse("G/1"), None);
    }
}
