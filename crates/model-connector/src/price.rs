//! Per-model token pricing in micro-USD per million tokens, plus pure-integer
//! UTC calendar math for banded rates and monthly spend keys.
//!
//! Pricing exists solely for cost visibility on receipts and the communal usage
//! readout (`Q4`). Nothing in the connector compares a cost or monthly total
//! to refuse, delay, retry, or reorder a request.

use std::collections::HashSet;

use schemars::JsonSchema;
use serde::{Deserialize, Serialize};

use crate::contract::{ContractError, Usage};

const MICRO_USD_SCALE: u128 = 1_000_000;
const SECS_PER_DAY: u64 = 86_400;
const SECS_PER_HOUR: u64 = 3_600;

/// Day of week in UTC.
#[derive(
    Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize, JsonSchema,
)]
pub enum Weekday {
    Mon,
    Tue,
    Wed,
    Thu,
    Fri,
    Sat,
    Sun,
}

/// Decomposed UTC calendar fields for a `unix_ms` timestamp.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct UtcParts {
    pub year: i64,
    pub month: u8,
    pub day: u8,
    pub weekday: Weekday,
    pub hour: u8,
}

/// Pure-integer UTC calendar decomposition from Unix milliseconds (proleptic
/// Gregorian calendar, no external date crate).
pub fn utc_parts(unix_ms: u64) -> UtcParts {
    let total_secs = unix_ms / 1_000;
    let total_days = total_secs / SECS_PER_DAY;
    let sec_of_day = total_secs % SECS_PER_DAY;
    let hour = (sec_of_day / SECS_PER_HOUR) as u8;
    // 1970-01-01 was a Thursday (index 3 when Mon=0..Sun=6).
    let weekday = match (total_days + 3) % 7 {
        0 => Weekday::Mon,
        1 => Weekday::Tue,
        2 => Weekday::Wed,
        3 => Weekday::Thu,
        4 => Weekday::Fri,
        5 => Weekday::Sat,
        _ => Weekday::Sun,
    };

    // Howard Hinnant's `civil_from_days` algorithm.
    let z = (total_days as i64) + 719_468;
    let era = z.div_euclid(146_097);
    let doe = z.rem_euclid(146_097);
    let yoe = (doe - doe / 1_460 + doe / 36_524 - doe / 146_096) / 365;
    let y = yoe + era * 400;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let day = (doy - (153 * mp + 2) / 5 + 1) as u8;
    let month = (mp + if mp < 10 { 3 } else { -9 }) as u8;
    let year = y + if month <= 2 { 1 } else { 0 };

    UtcParts {
        year,
        month,
        day,
        weekday,
        hour,
    }
}

/// Formats the UTC calendar month of `unix_ms` as `YYYY-MM`.
pub fn utc_month_string(unix_ms: u64) -> String {
    let parts = utc_parts(unix_ms);
    format!("{:04}-{:02}", parts.year, parts.month)
}

/// Per-million-token rates in micro-USD (`1 USD = 1_000_000 micro-USD`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct TokenRates {
    pub input: u64,
    pub cache_read: u64,
    pub cache_write: u64,
    pub output: u64,
}

impl TokenRates {
    /// Computes `ceil(sum(tokens * rate) / 1_000_000)` in `u128`, clamping at
    /// `u64::MAX`. `reasoning_tokens` is already included in `output_tokens`
    /// and is never double-counted.
    pub fn cost_micro_usd(&self, usage: &Usage) -> u64 {
        let weighted = (u128::from(usage.input_tokens) * u128::from(self.input))
            .saturating_add(u128::from(usage.cache_read_tokens) * u128::from(self.cache_read))
            .saturating_add(u128::from(usage.cache_write_tokens) * u128::from(self.cache_write))
            .saturating_add(u128::from(usage.output_tokens) * u128::from(self.output));
        let micro_usd = weighted.div_ceil(MICRO_USD_SCALE);
        u64::try_from(micro_usd).unwrap_or(u64::MAX)
    }
}

/// Time-of-week UTC pricing band overriding [`PriceRow::base`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct PriceBand {
    pub weekdays: Vec<Weekday>,
    pub utc_hours: Vec<u8>,
    pub rates: TokenRates,
}

/// Per-model pricing table entry: base rates plus ordered UTC time bands
/// (first matching band wins, otherwise `base`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct PriceRow {
    pub base: TokenRates,
    pub bands: Vec<PriceBand>,
}

impl PriceRow {
    pub fn validate(&self) -> Result<(), ContractError> {
        for band in &self.bands {
            if band.weekdays.is_empty() {
                return Err(ContractError::Invalid("price.band.weekdays"));
            }
            let mut seen_days = HashSet::with_capacity(band.weekdays.len());
            for day in &band.weekdays {
                if !seen_days.insert(*day) {
                    return Err(ContractError::Invalid("price.band.weekdays"));
                }
            }
            if band.utc_hours.is_empty() {
                return Err(ContractError::Invalid("price.band.utc_hours"));
            }
            let mut seen_hours = HashSet::with_capacity(band.utc_hours.len());
            for &hour in &band.utc_hours {
                if hour >= 24 || !seen_hours.insert(hour) {
                    return Err(ContractError::Invalid("price.band.utc_hours"));
                }
            }
        }
        Ok(())
    }

    pub fn rates_at(&self, unix_ms: u64) -> &TokenRates {
        let parts = utc_parts(unix_ms);
        self.bands
            .iter()
            .find(|band| {
                band.weekdays.contains(&parts.weekday) && band.utc_hours.contains(&parts.hour)
            })
            .map_or(&self.base, |band| &band.rates)
    }

    pub fn cost_micro_usd(&self, usage: &Usage, unix_ms: u64) -> u64 {
        self.rates_at(unix_ms).cost_micro_usd(usage)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn deepseek_price() -> PriceRow {
        PriceRow {
            base: TokenRates {
                input: 270_000,
                cache_read: 27_000,
                cache_write: 0,
                output: 1_100_000,
            },
            bands: vec![PriceBand {
                weekdays: vec![
                    Weekday::Mon,
                    Weekday::Tue,
                    Weekday::Wed,
                    Weekday::Thu,
                    Weekday::Fri,
                ],
                utc_hours: vec![1, 2, 3, 6, 7, 8, 9],
                rates: TokenRates {
                    input: 540_000,
                    cache_read: 54_000,
                    cache_write: 0,
                    output: 2_200_000,
                },
            }],
        }
    }

    #[test]
    fn peak_and_off_peak_and_utc_calendar_math() {
        assert_eq!(
            utc_parts(0),
            UtcParts {
                year: 1970,
                month: 1,
                day: 1,
                weekday: Weekday::Thu,
                hour: 0,
            }
        );
        assert_eq!(utc_month_string(0), "1970-01");

        // All seven weekdays in order starting 1970-01-01 (Thu).
        let expected_weekdays = [
            Weekday::Thu,
            Weekday::Fri,
            Weekday::Sat,
            Weekday::Sun,
            Weekday::Mon,
            Weekday::Tue,
            Weekday::Wed,
        ];
        for (offset, expected) in expected_weekdays.into_iter().enumerate() {
            assert_eq!(
                utc_parts((offset as u64) * 86_400 * 1_000).weekday,
                expected
            );
        }

        // 400-year leap boundary (2000-02-29, 2000-03-01) and 100-year non-leap boundary (2100-03-01).
        assert_eq!(
            utc_parts(11_016 * 86_400 * 1_000),
            UtcParts {
                year: 2000,
                month: 2,
                day: 29,
                weekday: Weekday::Tue,
                hour: 0,
            }
        );
        assert_eq!(
            utc_parts(11_017 * 86_400 * 1_000),
            UtcParts {
                year: 2000,
                month: 3,
                day: 1,
                weekday: Weekday::Wed,
                hour: 0,
            }
        );
        assert_eq!(
            utc_parts(47_541 * 86_400 * 1_000),
            UtcParts {
                year: 2100,
                month: 3,
                day: 1,
                weekday: Weekday::Mon,
                hour: 0,
            }
        );

        // Non-zero cache_write rate and tokens.
        let cache_write_rates = TokenRates {
            input: 0,
            cache_read: 0,
            cache_write: 3_000,
            output: 0,
        };
        assert_eq!(
            cache_write_rates.cost_micro_usd(&Usage {
                input_tokens: 0,
                cache_read_tokens: 0,
                cache_write_tokens: 500,
                output_tokens: 0,
                reasoning_tokens: None,
            }),
            2
        );

        // 2024-02-29T23:59:59Z (leap day, Thursday)
        let leap_day_ms = (19_782 * 86_400 + 23 * 3_600 + 59 * 60 + 59) * 1_000;
        assert_eq!(
            utc_parts(leap_day_ms),
            UtcParts {
                year: 2024,
                month: 2,
                day: 29,
                weekday: Weekday::Thu,
                hour: 23,
            }
        );
        assert_eq!(utc_month_string(leap_day_ms), "2024-02");

        // 2026-12-08T02:30:00Z (Tuesday 02:30 UTC -> peak band)
        let tue_peak_ms = (20_795 * 86_400 + 2 * 3_600 + 30 * 60) * 1_000;
        assert_eq!(
            utc_parts(tue_peak_ms),
            UtcParts {
                year: 2026,
                month: 12,
                day: 8,
                weekday: Weekday::Tue,
                hour: 2,
            }
        );
        assert_eq!(utc_month_string(tue_peak_ms), "2026-12");

        // 2026-12-08T12:00:00Z (Tuesday 12:00 UTC -> off-peak base)
        let tue_off_peak_ms = (20_795 * 86_400 + 12 * 3_600) * 1_000;
        assert_eq!(
            utc_parts(tue_off_peak_ms),
            UtcParts {
                year: 2026,
                month: 12,
                day: 8,
                weekday: Weekday::Tue,
                hour: 12,
            }
        );

        // 2026-12-12T02:30:00Z (Saturday 02:30 UTC -> off-peak base despite peak hour)
        let sat_ms = (20_799 * 86_400 + 2 * 3_600 + 30 * 60) * 1_000;
        assert_eq!(utc_parts(sat_ms).weekday, Weekday::Sat);

        let price = deepseek_price();
        assert_eq!(price.validate(), Ok(()));

        let usage = Usage {
            input_tokens: 1_500,
            cache_read_tokens: 4_000,
            cache_write_tokens: 0,
            output_tokens: 750,
            reasoning_tokens: Some(300),
        };
        // Peak: (1500*540_000 + 4000*54_000 + 750*2_200_000) / 1_000_000
        // = (810_000_000 + 216_000_000 + 1_650_000_000) / 1_000_000
        // = 2_676_000_000 / 1_000_000 = 2_676 micro-USD.
        assert_eq!(price.cost_micro_usd(&usage, tue_peak_ms), 2_676);

        // Off-peak (half rates): 1_338 micro-USD.
        assert_eq!(price.cost_micro_usd(&usage, tue_off_peak_ms), 1_338);
        assert_eq!(price.cost_micro_usd(&usage, sat_ms), 1_338);

        // reasoning_tokens is a detail inside output_tokens and never double-counted.
        let without_detail = Usage {
            reasoning_tokens: None,
            ..usage.clone()
        };
        assert_eq!(
            price.cost_micro_usd(&without_detail, tue_peak_ms),
            price.cost_micro_usd(&usage, tue_peak_ms)
        );
    }

    #[test]
    fn ceiling_rounding_saturation_and_band_validation() {
        let unit = TokenRates {
            input: 1,
            cache_read: 0,
            cache_write: 0,
            output: 0,
        };
        let usage_for = |input_tokens| Usage {
            input_tokens,
            cache_read_tokens: 0,
            cache_write_tokens: 0,
            output_tokens: 0,
            reasoning_tokens: None,
        };
        assert_eq!(unit.cost_micro_usd(&usage_for(0)), 0);
        assert_eq!(unit.cost_micro_usd(&usage_for(1)), 1);
        assert_eq!(unit.cost_micro_usd(&usage_for(1_000_000)), 1);
        assert_eq!(unit.cost_micro_usd(&usage_for(1_000_001)), 2);

        let huge_rates = TokenRates {
            input: u64::MAX,
            cache_read: u64::MAX,
            cache_write: u64::MAX,
            output: u64::MAX,
        };
        let huge_usage = Usage {
            input_tokens: u64::MAX,
            cache_read_tokens: u64::MAX,
            cache_write_tokens: u64::MAX,
            output_tokens: u64::MAX,
            reasoning_tokens: Some(u64::MAX),
        };
        assert_eq!(huge_rates.cost_micro_usd(&huge_usage), u64::MAX);

        // First matching band wins.
        let base_rates = TokenRates {
            input: 100,
            cache_read: 0,
            cache_write: 0,
            output: 0,
        };
        let first_rates = TokenRates {
            input: 200,
            ..base_rates.clone()
        };
        let second_rates = TokenRates {
            input: 300,
            ..base_rates.clone()
        };
        let overlapping = PriceRow {
            base: base_rates,
            bands: vec![
                PriceBand {
                    weekdays: vec![Weekday::Thu],
                    utc_hours: vec![0],
                    rates: first_rates.clone(),
                },
                PriceBand {
                    weekdays: vec![Weekday::Thu],
                    utc_hours: vec![0],
                    rates: second_rates,
                },
            ],
        };
        assert_eq!(overlapping.validate(), Ok(()));
        assert_eq!(overlapping.rates_at(0), &first_rates);

        // Validation failures.
        let mut bad = deepseek_price();
        bad.bands[0].weekdays.clear();
        assert_eq!(
            bad.validate(),
            Err(ContractError::Invalid("price.band.weekdays"))
        );

        let mut bad = deepseek_price();
        bad.bands[0].weekdays = vec![Weekday::Mon, Weekday::Mon];
        assert_eq!(
            bad.validate(),
            Err(ContractError::Invalid("price.band.weekdays"))
        );

        let mut bad = deepseek_price();
        bad.bands[0].utc_hours.clear();
        assert_eq!(
            bad.validate(),
            Err(ContractError::Invalid("price.band.utc_hours"))
        );

        let mut bad = deepseek_price();
        bad.bands[0].utc_hours = vec![24];
        assert_eq!(
            bad.validate(),
            Err(ContractError::Invalid("price.band.utc_hours"))
        );

        let mut bad = deepseek_price();
        bad.bands[0].utc_hours = vec![1, 1];
        assert_eq!(
            bad.validate(),
            Err(ContractError::Invalid("price.band.utc_hours"))
        );
    }
}
