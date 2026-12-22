//! Full, uncapped RISEx local order book and its exact CRC32 checksum.
//!
//! The venue hashes the entire book after each update, scaling every price and
//! quantity to an 18-decimal integer. A depth-capped feed book cannot validate
//! that checksum, so this module owns the full book and the exact decimal
//! scaling. The scaled integers come from the original wire strings; no `f64`
//! round-trip is used on the checksum path.

use super::parse::BookLevel;
use anyhow::{Result, ensure};
use monte_core::Side;
use std::collections::BTreeMap;

const SCALE: u128 = 1_000_000_000_000_000_000;

/// Parse a non-negative decimal string into `value * 10^18` exactly.
///
/// Accepts up to 18 fractional digits. More digits are rejected rather than
/// rounded, since the checksum is defined on exact venue decimal values.
pub fn parse_scaled_1e18(raw: &str) -> Result<u128> {
    let raw = raw.trim();
    ensure!(!raw.is_empty(), "empty RISEx decimal");
    ensure!(!raw.starts_with('-'), "negative RISEx decimal {raw:?}");
    let (whole, frac) = raw.split_once('.').unwrap_or((raw, ""));
    ensure!(
        !whole.is_empty() || !frac.is_empty(),
        "invalid RISEx decimal {raw:?}"
    );
    ensure!(
        whole.bytes().all(|b| b.is_ascii_digit()),
        "invalid RISEx decimal {raw:?}"
    );
    ensure!(
        frac.bytes().all(|b| b.is_ascii_digit()),
        "invalid RISEx decimal {raw:?}"
    );
    ensure!(
        frac.len() <= 18,
        "RISEx decimal {raw:?} has more than 18 fractional digits"
    );
    let whole_value: u128 = if whole.is_empty() {
        0
    } else {
        whole
            .parse::<u128>()
            .map_err(|_| anyhow::anyhow!("RISEx decimal {raw:?} overflows 1e18 scaling"))?
    };
    let mut frac_value = 0u128;
    for (index, byte) in frac.bytes().enumerate() {
        frac_value = frac_value * 10 + u128::from(byte - b'0');
        if index + 1 == frac.len() {
            break;
        }
    }
    for _ in frac.len()..18 {
        frac_value *= 10;
    }
    let whole_scaled = whole_value
        .checked_mul(SCALE)
        .ok_or_else(|| anyhow::anyhow!("RISEx decimal {raw:?} overflows 1e18 scaling"))?;
    whole_scaled
        .checked_add(frac_value)
        .ok_or_else(|| anyhow::anyhow!("RISEx decimal {raw:?} overflows 1e18 scaling"))
}

/// Render an already scaled value the way RISEx's checksum does: the base-10
/// integer with no leading zeros.
fn push_scaled_decimal(out: &mut Vec<u8>, value: u128) {
    let mut buf = [0u8; 39];
    let mut index = buf.len();
    let mut value = value;
    loop {
        index -= 1;
        buf[index] = b'0' + (value % 10) as u8;
        value /= 10;
        if value == 0 {
            break;
        }
    }
    out.extend_from_slice(&buf[index..]);
}

/// Append one `value` (as its exact 1e18 integer) to the checksum input.
pub fn append_checksum_bytes(out: &mut Vec<u8>, value: u128, first: &mut bool) {
    if !*first {
        out.push(b':');
    }
    *first = false;
    push_scaled_decimal(out, value);
}

fn append_level(out: &mut Vec<u8>, price_scaled: u128, size_scaled: u128, first: &mut bool) {
    append_checksum_bytes(out, price_scaled, first);
    append_checksum_bytes(out, size_scaled, first);
}

/// CRC32-IEEE of the venue's interleaved full-book representation.
///
/// Inputs are best-first `(price, quantity)` decimal strings exactly as the
/// venue sent them. The interleave is `bid[0], ask[0], bid[1], ask[1], ...`;
/// when one side is shorter, its absent slots are skipped.
pub fn checksum_levels(
    bids_best_first: &[(&str, &str)],
    asks_best_first: &[(&str, &str)],
) -> Result<u32> {
    let mut bytes = Vec::with_capacity((bids_best_first.len() + asks_best_first.len()) * 48);
    let mut first = true;
    for index in 0..bids_best_first.len().max(asks_best_first.len()) {
        if let Some((price, quantity)) = bids_best_first.get(index) {
            append_level(
                &mut bytes,
                parse_scaled_1e18(price)?,
                parse_scaled_1e18(quantity)?,
                &mut first,
            );
        }
        if let Some((price, quantity)) = asks_best_first.get(index) {
            append_level(
                &mut bytes,
                parse_scaled_1e18(price)?,
                parse_scaled_1e18(quantity)?,
                &mut first,
            );
        }
    }
    Ok(crc32fast::hash(&bytes))
}

/// A price level as the venue sent it: exact scaled values plus `f64` for the
/// normalized feed.
#[derive(Clone, Copy, Debug, PartialEq)]
struct ExactLevel {
    price: f64,
    size: f64,
    price_scaled: u128,
    size_scaled: u128,
    order_count: u32,
}

impl ExactLevel {
    fn from_wire(level: &BookLevel) -> Result<Self> {
        ensure!(
            level.price.is_finite() && level.price > 0.0,
            "invalid RISEx price {}",
            level.price
        );
        ensure!(
            level.size.is_finite() && level.size >= 0.0,
            "invalid RISEx quantity {}",
            level.size
        );
        Ok(Self {
            price: level.price,
            size: level.size,
            price_scaled: level.price_scaled,
            size_scaled: level.size_scaled,
            order_count: level.order_count,
        })
    }
}

/// Full book keyed by exact scaled price so ordering and checksum never depend
/// on binary float comparison. Bids and asks are separate maps; iteration is
/// best-first for the venue checksum.
#[derive(Clone, Debug, Default)]
pub struct ChecksumBook {
    bids: BTreeMap<u128, ExactLevel>,
    asks: BTreeMap<u128, ExactLevel>,
}

impl ChecksumBook {
    pub fn insert_snapshot(&mut self, bids: &[BookLevel], asks: &[BookLevel]) -> Result<()> {
        self.bids.clear();
        self.asks.clear();
        for level in bids {
            let level = ExactLevel::from_wire(level)?;
            if level.size_scaled > 0 {
                self.bids.insert(level.price_scaled, level);
            }
        }
        for level in asks {
            let level = ExactLevel::from_wire(level)?;
            if level.size_scaled > 0 {
                self.asks.insert(level.price_scaled, level);
            }
        }
        Ok(())
    }

    pub fn apply(&mut self, side: Side, level: &BookLevel) -> Result<()> {
        let level = ExactLevel::from_wire(level)?;
        let book = match side {
            Side::Buy => &mut self.bids,
            Side::Sell => &mut self.asks,
        };
        if level.size_scaled == 0 {
            book.remove(&level.price_scaled);
        } else {
            book.insert(level.price_scaled, level);
        }
        Ok(())
    }

    pub fn checksum(&self) -> u32 {
        let mut bytes = Vec::with_capacity((self.bids.len() + self.asks.len()) * 48);
        let mut first = true;
        let mut bids = self.bids.values().rev();
        let mut asks = self.asks.values();
        loop {
            let bid = bids.next();
            let ask = asks.next();
            if bid.is_none() && ask.is_none() {
                break;
            }
            if let Some(level) = bid {
                append_level(
                    &mut bytes,
                    level.price_scaled,
                    level.size_scaled,
                    &mut first,
                );
            }
            if let Some(level) = ask {
                append_level(
                    &mut bytes,
                    level.price_scaled,
                    level.size_scaled,
                    &mut first,
                );
            }
        }
        crc32fast::hash(&bytes)
    }

    pub fn levels(&self) -> (Vec<BookLevel>, Vec<BookLevel>) {
        let bids = self
            .bids
            .values()
            .rev()
            .map(|level| BookLevel {
                price: level.price,
                size: level.size,
                order_count: level.order_count,
                price_scaled: level.price_scaled,
                size_scaled: level.size_scaled,
            })
            .collect();
        let asks = self
            .asks
            .values()
            .map(|level| BookLevel {
                price: level.price,
                size: level.size,
                order_count: level.order_count,
                price_scaled: level.price_scaled,
                size_scaled: level.size_scaled,
            })
            .collect();
        (bids, asks)
    }

    pub fn best_bid(&self) -> Option<f64> {
        self.bids.values().next_back().map(|level| level.price)
    }

    pub fn best_ask(&self) -> Option<f64> {
        self.asks.values().next().map(|level| level.price)
    }

    pub fn is_empty(&self) -> bool {
        self.bids.is_empty() && self.asks.is_empty()
    }
}

/// The recorder's full book. Before a snapshot it is unseeded; after an unseed
/// it stays that way until a fresh snapshot arrives.
#[derive(Clone, Debug, Default)]
pub struct LocalBook {
    seeded: bool,
    book: ChecksumBook,
}

impl LocalBook {
    pub fn from_snapshot(bids: &[BookLevel], asks: &[BookLevel]) -> Result<Self> {
        let mut previous = None;
        for level in bids {
            ensure!(
                level.price.is_finite() && level.price > 0.0,
                "RISEx bid price must be positive, got {}",
                level.price
            );
            if let Some(prev) = previous {
                ensure!(
                    level.price < prev,
                    "RISEx bids are not strictly descending: {} after {prev}",
                    level.price
                );
            }
            previous = Some(level.price);
        }
        let mut previous = None;
        for level in asks {
            ensure!(
                level.price.is_finite() && level.price > 0.0,
                "RISEx ask price must be positive, got {}",
                level.price
            );
            if let Some(prev) = previous {
                ensure!(
                    level.price > prev,
                    "RISEx asks are not strictly ascending: {} after {prev}",
                    level.price
                );
            }
            previous = Some(level.price);
        }
        if let (Some(bid), Some(ask)) = (bids.first(), asks.first()) {
            ensure!(
                bid.price < ask.price,
                "RISEx snapshot is locked/crossed: bid {} >= ask {}",
                bid.price,
                ask.price
            );
        }
        let mut book = ChecksumBook::default();
        book.insert_snapshot(bids, asks)?;
        Ok(Self { seeded: true, book })
    }

    pub fn is_seeded(&self) -> bool {
        self.seeded
    }

    pub fn unseed(&mut self) {
        self.seeded = false;
        self.book = ChecksumBook::default();
    }

    pub fn apply_updates(
        &mut self,
        bids: &[BookLevel],
        asks: &[BookLevel],
    ) -> Result<Vec<(Side, f64, f64, u32)>> {
        ensure!(self.seeded, "RISEx book is unseeded");
        let mut changes = Vec::with_capacity(bids.len() + asks.len());
        for level in bids {
            self.book.apply(Side::Buy, level)?;
            changes.push((Side::Buy, level.price, level.size, level.order_count));
        }
        for level in asks {
            self.book.apply(Side::Sell, level)?;
            changes.push((Side::Sell, level.price, level.size, level.order_count));
        }
        if let (Some(bid), Some(ask)) = (self.book.best_bid(), self.book.best_ask()) {
            ensure!(
                bid < ask,
                "RISEx book is locked/crossed after update: bid {bid} >= ask {ask}"
            );
        }
        Ok(changes)
    }

    pub fn checksum(&self) -> u32 {
        self.book.checksum()
    }

    pub fn level_vectors(&self) -> (Vec<BookLevel>, Vec<BookLevel>) {
        self.book.levels()
    }

    pub fn bids(&self) -> Vec<BookLevel> {
        self.book.levels().0
    }

    pub fn asks(&self) -> Vec<BookLevel> {
        self.book.levels().1
    }

    pub fn best_bid(&self) -> Option<f64> {
        self.book.best_bid()
    }

    pub fn best_ask(&self) -> Option<f64> {
        self.book.best_ask()
    }

    pub fn is_empty(&self) -> bool {
        self.book.is_empty()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn level(price: &str, size: &str) -> BookLevel {
        BookLevel {
            price: price.parse().unwrap(),
            size: size.parse().unwrap(),
            order_count: 1,
            price_scaled: parse_scaled_1e18(price).unwrap(),
            size_scaled: parse_scaled_1e18(size).unwrap(),
        }
    }

    #[test]
    fn scales_decimals_exactly_to_1e18() {
        for (raw, expected) in [
            ("0", 0),
            ("1", 1_000_000_000_000_000_000),
            ("0.1", 100_000_000_000_000_000),
            ("0.000000000000000001", 1),
            ("63218.5", 63_218_500_000_000_000_000_000),
            ("1.317053", 1_317_053_000_000_000_000),
            ("1.", 1_000_000_000_000_000_000),
            (".5", 500_000_000_000_000_000),
        ] {
            assert_eq!(parse_scaled_1e18(raw).unwrap(), expected, "{raw}");
        }
        for bad in ["", "-1", "1.2.3", "1.0000000000000000001", "abc", " 1 . 2 "] {
            assert!(parse_scaled_1e18(bad).is_err(), "accepted {bad:?}");
        }
    }

    #[test]
    fn checksum_matches_official_python_algorithm() {
        // Generated with binascii.crc32 over the venue's exact ":"
        // concatenation.
        let bids = [("63218.5", "1.317053"), ("63215.2", "0.004744")];
        let asks = [("63220", "1.317053"), ("63222.6", "0.004744")];
        assert_eq!(checksum_levels(&bids, &asks).unwrap(), 3_176_633_503);

        let bids = [("100.1", "2.5")];
        let asks = [("100.2", "3.5"), ("100.3", "1")];
        assert_eq!(checksum_levels(&bids, &asks).unwrap(), 2_399_277_323);

        let asks = [("1", "2")];
        assert_eq!(checksum_levels(&[], &asks).unwrap(), 1_414_651_194);
    }

    #[test]
    fn book_deletes_zero_levels_and_validates_crossing() {
        let mut book = LocalBook::from_snapshot(
            &[level("100", "1"), level("99", "2")],
            &[level("101", "1"), level("102", "2")],
        )
        .unwrap();
        let changes = book
            .apply_updates(&[level("100", "0.5")], &[level("101", "0")])
            .unwrap();
        assert_eq!(changes.len(), 2);
        assert_eq!(book.best_bid(), Some(100.0));
        assert_eq!(book.best_ask(), Some(102.0));
        assert_eq!(book.bids()[0].size, 0.5);
        assert!(book.asks().iter().all(|level| level.price != 101.0));
        let err = book.apply_updates(&[level("103", "1")], &[]).unwrap_err();
        assert!(format!("{err:#}").contains("locked/crossed"));
    }

    #[test]
    fn unseed_drops_full_book() {
        let mut book = LocalBook::from_snapshot(&[level("1", "1")], &[level("2", "1")]).unwrap();
        assert!(book.is_seeded());
        book.unseed();
        assert!(!book.is_seeded());
        assert!(book.is_empty());
        assert!(book.apply_updates(&[], &[]).is_err());
    }

    #[test]
    fn checksum_from_exact_wire_strings_agrees_with_local_book() {
        let bids = vec![level("100.1", "2.5"), level("100.0", "1.0")];
        let asks = vec![level("100.2", "3.5"), level("100.3", "1")];
        let mut exact = ChecksumBook::default();
        exact.insert_snapshot(&bids, &asks).unwrap();
        let bid_strings = [("100.1", "2.5"), ("100.0", "1.0")];
        let ask_strings = [("100.2", "3.5"), ("100.3", "1")];
        assert_eq!(
            exact.checksum(),
            checksum_levels(&bid_strings, &ask_strings).unwrap()
        );
    }

    #[test]
    fn repeated_application_is_deterministic() {
        let mut a = ChecksumBook::default();
        let mut b = ChecksumBook::default();
        a.insert_snapshot(&[level("10", "1")], &[level("11", "1")])
            .unwrap();
        b.insert_snapshot(&[level("10", "1")], &[level("11", "1")])
            .unwrap();
        for _ in 0..100 {
            a.apply(Side::Buy, &level("9.99", "3")).unwrap();
            b.apply(Side::Buy, &level("9.99", "3")).unwrap();
            a.apply(Side::Sell, &level("11.01", "0")).unwrap();
            b.apply(Side::Sell, &level("11.01", "0")).unwrap();
        }
        assert_eq!(a.checksum(), b.checksum());
        assert_eq!(a.levels(), b.levels());
    }

    #[test]
    fn wrong_checksum_is_detected() {
        let mut book =
            LocalBook::from_snapshot(&[level("100", "1")], &[level("101", "1")]).unwrap();
        let before = book.checksum();
        book.apply_updates(&[level("100", "2")], &[]).unwrap();
        assert_ne!(book.checksum(), before);
    }
}
