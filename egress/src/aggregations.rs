/*!
This file currently attempts to replace aggregations as they were in KDVH.
Aggregations in kvalobs serve different purposes that might need to be covered by
something else in the future, i.e. sending aggregated data to GTS.

According to Ketil, to meet the needs of climate users, KDVH imposed
some restrictions on how aggregations are calculated:
    - source data for an aggregation should have no gaps in that aggregation's time bucket
    - the data must be not be early or late
    - monthly and yearly aggregations are based on daily aggregations
This is to avoid sampling bias where some parts of the day are more heavily sampled in the dataset.
We have replicated this approach here, but Ketil was open to removing these constraints if we could
find another way to enforce/quantify sampling bias.
*/
use std::{
    ops::Deref,
    sync::{Arc, RwLock},
};

use chrono::{DateTime, Datelike, Duration, NaiveDate, NaiveTime, TimeZone, Timelike, Utc};
use futures::{StreamExt, stream::FuturesOrdered};
use itertools::Itertools;
use pg_interval::Interval;
use serde::{Deserialize, Deserializer, Serialize};
use std::str::FromStr;
use tracing::warn;

use crate::{
    Error,
    patchwork::{self, Patchwork, SourceTs, Truncated, get_patchwork},
};
use ::util::{
    PermitId, PooledPgConn,
    timerange::{Closed, closed},
};

/// Other aggregations ------------------------
/// Integral_of_excess and integral_of_deficit:
/// These aggregations should fit neatly in with the others:
/// Count values matching logical operation: < num | <= num | > num | >= num | IN(num1,num2,...)
/// Sum values exceeding threshold (integral_of_excess, integral_of_deficit)
/// That would complete the normal aggregators Ketil had reproduced in ODA.
/// It includes GD17 which Ketil believes we are required to deliver for use in the building industry.
///
/// Over_time elements:
/// Ketil has noted that he is unsure how important these are, and that we might survive without them for a bit?
/// SLAG: 10051, over_time(precipitation_type P1D)
/// SLAGV: 10052, over_time(precipitation_class1 P1D)
/// SLAGW: 10053, over_time(precipitation_type_visual P1D)
/// SLAGWA: 10054, over_time(precipitation_type_automatic P1D)
/// The SLAGs are all diurnal summaries of the most important precipitation code value. For example, SLAGWA will check all
/// automatic observations of coded weather type over the day, and return the code for hail if hail was seen during the day.
/// If not, it will check whether both rain and snow were seen during the day and return the code for mixed precipitation.
/// And so on. The logical structure can get verbose:
/// https://gitlab.met.no/oda/oda/-/blob/main/internal/pkg/abakus/scanners.go?ref_type=heads#L219
///
/// Importantly, the SLAGs do not usually care if some values are missing during the day. They will check whatever is available
/// (which often varies from station to station). The trigger SQLs may be more useful than the ODA code in determining how to
/// do this in SQL.
#[derive(Debug, Serialize, Deserialize)]
pub struct Aggregation {
    pub value: Option<f64>,
    pub bin_end: DateTime<Utc>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Metadata {
    pub sources: Patchwork,
    pub permit: PermitId,
    pub aggregation_period: String,
}

#[derive(Debug, Clone)]
pub struct AggregationSpec {
    pub label: patchwork::Label,
    pub period: AggregationPeriod,
    pub agg_type: AggregationTypeNested,
    pub offset_hours: i64,
    pub accepted_qc: Vec<i32>,
    pub count_cutoff: bool,
    pub threshold_type: Option<ThresholdTypeNested>,
}

// TODO: Will we actually stop doing the aggregations in the sql, and rather pull these
// out into rust so as to keep the SQL part more generic / simpler?
#[derive(Debug, PartialEq, Deserialize, Clone, Copy)]
pub enum AggregationType {
    Max,
    Min,
    Avg,
    Sum,
}

// TODO: deal with over_time (but these will be exceptions since they are coded values)
// In addition need to support: integral_of_excess, integral_of_deficit?
// When using triggers these were calculated together with the max/min/avg,
// and appear to rely on avg for the calculation, for example I believe GD17 would be something like:
// GREATEST(0, 17 - AVG(COALESCE(data.corrected, data.original)))
#[derive(Debug, PartialEq, Deserialize, Clone, Copy)]
pub enum ThresholdType {
    IntegralOfExcess,
    IntegralOfDeficit,
    Less,
    LessEqual,
    Greater,
    GreaterEqual,
}

#[derive(Debug, PartialEq, Clone, Copy)]
pub struct AggregationTypeNested {
    pub outer: Option<AggregationType>, // wrapping for monthyly / yearly
    pub inner: AggregationType,         // sql level
}

#[derive(Debug, PartialEq, Clone, Copy)]
pub struct ThresholdTypeNested {
    pub threshold_type: ThresholdType,
    pub threshold: i64, // the threshold
}

impl FromStr for AggregationType {
    type Err = String;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        match s.to_lowercase().as_str() {
            "max" => Ok(Self::Max),
            "min" => Ok(Self::Min),
            "avg" | "mean" => Ok(Self::Avg), // also allow mean as alias?
            "sum" => Ok(Self::Sum),
            _ => Err(format!("Unknown aggregation: {s}")),
        }
    }
}

impl FromStr for ThresholdType {
    type Err = String;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        match s.to_lowercase().as_str() {
            "integral_of_deficit" => Ok(Self::IntegralOfDeficit),
            "integral_of_excess" => Ok(Self::IntegralOfExcess),
            "less" => Ok(Self::Less),
            "less_equal" => Ok(Self::LessEqual),
            "greater" => Ok(Self::Greater),
            "greater_equal" => Ok(Self::GreaterEqual),
            _ => Err(format!("Unknown threshold: {s}")),
        }
    }
}

impl FromStr for AggregationTypeNested {
    type Err = String;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        if let Some((outer, inner)) = s.split_once('(') {
            let inner = inner
                .strip_suffix(')')
                .ok_or("Missing closing parenthesis")?;

            if inner.contains(['(', ')']) {
                return Err("Only one level of nesting is supported".into());
            }

            Ok(Self {
                outer: Some(outer.trim().parse()?),
                inner: inner.trim().parse()?,
            })
        } else {
            Ok(Self {
                outer: None,
                inner: s.trim().parse()?,
            })
        }
    }
}

impl FromStr for ThresholdTypeNested {
    type Err = String;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        let (threshold_type, threshold) = s
            .split_once('(')
            .ok_or("Expected threshold in format type(value)")?;

        let threshold = threshold
            .strip_suffix(')')
            .ok_or("Missing closing parenthesis")?;

        if threshold.contains(['(', ')']) {
            return Err("Nesting thresholds is not supported".into());
        }

        if threshold_type.trim().is_empty() || threshold.trim().is_empty() {
            return Err("Threshold type and/or value cannot be empty".into());
        }

        Ok(Self {
            threshold_type: threshold_type.trim().parse()?,
            threshold: threshold
                .trim()
                .parse::<i64>()
                .map_err(|e| format!("Invalid threshold value: {e}"))?,
        })
    }
}

// TODO: can this be moved to util (deserialize.rs)? Unsure since then have to import a type from here...
pub fn aggregation_type_nested<'de, D>(des: D) -> Result<AggregationTypeNested, D::Error>
where
    D: Deserializer<'de>,
{
    let s = String::deserialize(des)?;
    s.parse()
        .map_err(|_| serde::de::Error::custom("invalid nested aggregation type"))
}

pub fn optional_threshold_type_nested<'de, D>(
    des: D,
) -> Result<Option<ThresholdTypeNested>, D::Error>
where
    D: Deserializer<'de>,
{
    match Option::<String>::deserialize(des)? {
        Some(s) => s.parse().map(Some).map_err(serde::de::Error::custom),
        None => Ok(None),
    }
}

impl AggregationType {
    pub fn agg_str(&self) -> &str {
        match self {
            AggregationType::Max => "max",
            AggregationType::Min => "min",
            AggregationType::Avg => "avg",
            AggregationType::Sum => "sum",
        }
    }

    fn sql_expression(self, threshold_type: Option<ThresholdTypeNested>) -> String {
        match (self, threshold_type) {
            (_, Some(threshold_type)) => {
                match (threshold_type.threshold_type, threshold_type.threshold) {
                    (ThresholdType::IntegralOfDeficit, threshold) => {
                        format!(
                            "{threshold} - LEAST({}(COALESCE(data.corrected, data.original)), {threshold})",
                            self.agg_str()
                        )
                    }
                    (ThresholdType::IntegralOfExcess, threshold) => {
                        format!(
                            "GREATEST({}(COALESCE(data.corrected, data.original)), {threshold}) - {threshold}",
                            self.agg_str()
                        )
                    }
                    // NOTE: by casting to int these should give 1 when true, and 0 when false
                    // but un(fortunately we still need to handle it as a float, since other values are floats
                    // could be handled differently?
                    (ThresholdType::Less, threshold) => {
                        format!(
                            "({}(COALESCE(data.corrected, data.original)) < {threshold})::int::double precision",
                            self.agg_str()
                        )
                    }
                    (ThresholdType::LessEqual, threshold) => {
                        format!(
                            "({}(COALESCE(data.corrected, data.original)) <= {threshold})::int::double precision",
                            self.agg_str()
                        )
                    }
                    (ThresholdType::Greater, threshold) => {
                        format!(
                            "({}(COALESCE(data.corrected, data.original)) > {threshold})::int::double precision",
                            self.agg_str()
                        )
                    }
                    (ThresholdType::GreaterEqual, threshold) => {
                        format!(
                            "({}(COALESCE(data.corrected, data.original)) >= {threshold})::int::double precision",
                            self.agg_str()
                        )
                    }
                }
            }
            // just a plain aggregation (without threshold)
            _ => format!(
                "{}(COALESCE(data.corrected, data.original))",
                self.agg_str()
            ),
        }
    }

    fn reduce(&self, values: impl Iterator<Item = Option<f64>>) -> Option<(f64, usize)> {
        let mut acc: Option<f64> = None;
        let mut count = 0;

        // iterate through the non-none values
        for v in values.flatten() {
            acc = Some(match (acc, self) {
                (None, _) => v,
                (Some(a), AggregationType::Max) => a.max(v),
                (Some(a), AggregationType::Min) => a.min(v),
                (Some(a), AggregationType::Avg | AggregationType::Sum) => a + v,
            });
            count += 1;
        }

        let acc = acc?; // check if no values
        match self {
            AggregationType::Avg => Some((acc / count as f64, count)),
            _ => Some((acc, count)),
        }
    }
}

/// Monthly - P1M and Yearly - P1Y ----------------------
/// Based on daily aggregations, be able to calculate monthly and yearly aggregations. At least for avg, max, min, but the
/// full list would possibly require checking all the triggers from KDVH or looking at what Ketil did here:
/// https://gitlab.met.no/oda/oda/-/blob/main/tools/metproducts/productsfull_add.txt?ref_type=heads
#[derive(Debug, Deserialize, Clone, Copy, PartialEq, Eq, Hash)]
pub enum AggregationPeriod {
    Hourly,
    ThreeHours,
    SixHours,
    TwelveHours,
    Daily,
    Monthly,
    Yearly,
}

impl AggregationPeriod {
    pub fn as_str(&self) -> &str {
        match self {
            AggregationPeriod::Hourly => "PT1H",
            AggregationPeriod::ThreeHours => "PT13H",
            AggregationPeriod::SixHours => "PT6H",
            AggregationPeriod::TwelveHours => "PT12H",
            AggregationPeriod::Daily => "P1D",
            AggregationPeriod::Monthly => "P1M",
            AggregationPeriod::Yearly => "P1Y",
        }
    }
    fn stage1_hours(&self) -> i64 {
        match self {
            AggregationPeriod::Hourly => 1,
            AggregationPeriod::ThreeHours => 3,
            AggregationPeriod::SixHours => 6,
            AggregationPeriod::TwelveHours => 12,
            AggregationPeriod::Daily | AggregationPeriod::Monthly | AggregationPeriod::Yearly => 24,
        }
    }
    // used to check if the time passed in by the user makes sense with the period given
    pub fn time_aligned(&self, t: DateTime<Utc>) -> bool {
        let midnight = t.time() == NaiveTime::MIN;
        match self {
            // should be on the first day of the year
            AggregationPeriod::Yearly => midnight && t.month() == 1 && t.day() == 1,
            // should be on the first day of the month
            AggregationPeriod::Monthly => midnight && t.day() == 1,
            // for these just check the minutes and seconds
            // could check daily is also at 0 for hours (aka midnight)?
            AggregationPeriod::Daily
            | AggregationPeriod::TwelveHours
            | AggregationPeriod::SixHours
            | AggregationPeriod::ThreeHours
            | AggregationPeriod::Hourly => t.minute() == 0 && t.second() == 0,
        }
    }
    fn stage2_expected_days(&self, t: DateTime<Utc>) -> u32 {
        // shift back so lands on the day the data actually is from (instead of midnight the next day)
        // binning has already adjusted for offset...
        let date = t - Duration::seconds(1);
        match self {
            AggregationPeriod::Yearly => NaiveDate::from_ymd_opt(date.year(), 12, 31)
                .unwrap()
                .ordinal(),
            AggregationPeriod::Monthly => {
                let first_day_next_month = if date.month() == 12 {
                    NaiveDate::from_ymd_opt(date.year() + 1, 1, 1).unwrap()
                } else {
                    NaiveDate::from_ymd_opt(date.year(), date.month() + 1, 1).unwrap()
                };
                first_day_next_month.pred_opt().unwrap().day() // goes back one day (last of current month), then uses that to return the number of days
            }
            _ => unreachable!(),
        }
    }
    fn stage2_bin_end(&self, t: DateTime<Utc>, offset_hours: i64) -> DateTime<Utc> {
        // shift back so lands on the day the data actually is from (instead of midnight the next day)
        // Note: shifting is actually only correct / needed when offset is 0, if offset is plus, that should also be subtracted...
        // and if offset its minus it is not necessary since the bin end time will already be ont he right day
        let date = if offset_hours >= 0 {
            t - Duration::hours(offset_hours) - Duration::seconds(1)
        } else {
            t
        };
        match self {
            AggregationPeriod::Yearly => Utc
                .with_ymd_and_hms(date.year() + 1, 1, 1, 0, 0, 0)
                .unwrap(),
            AggregationPeriod::Monthly => {
                let (year, month) = if date.month() == 12 {
                    (date.year() + 1, 1)
                } else {
                    (date.year(), date.month() + 1)
                };
                Utc.with_ymd_and_hms(year, month, 1, 0, 0, 0).unwrap()
            }
            _ => unreachable!(),
        }
    }
}

// need to have time resolution to be able to check the number of expected data points
// create a sort of map of aggregation periods to minimums for certain timeresolutions?
// currently have these marked in the database: P1D, PT12H, PT6H, PT3H, PT1H, PT10M, PT1M
pub fn get_min_count(hours: i64, interval: Interval) -> Option<usize> {
    let interval = interval.to_iso_8601();
    match (hours, interval.as_str()) {
        (1, "PT1M") => Some(60),
        (1, "PT10M") => Some(6),
        // this is already of the timeresolution that is being requested - so we should not make an aggregation!
        // it could be returned if requesting avg or sum perhaps (depending on the element), but not other equations?
        // TODO: but this means another element might exist that already contains the max/min?
        //(1, "PT1H") => Some(1),
        (3, "PT1M") => Some(180),
        (3, "PT10M") => Some(18),
        (3, "PT1H") => Some(3),
        //(3, "PT3H") => Some(1),
        (6, "PT1M") => Some(360),
        (6, "PT10M") => Some(36),
        (6, "PT1H") => Some(6),
        (6, "PT3H") => Some(2),
        //(6, "PT6H") => Some(1),
        (12, "PT10M") => Some(72),
        (12, "PT1H") => Some(12),
        (12, "PT3H") => Some(4),
        (12, "PT6H") => Some(2),
        //(12, "PT12H") => Some(1),
        (24, "PT1M") => Some(1440),
        (24, "PT10M") => Some(144),
        (24, "PT1H") => Some(24),
        (24, "PT3H") => Some(8),
        (24, "PT6H") => Some(4),
        (24, "PT12H") => Some(2),
        //(24, "P1D") => Some(1),
        _ => None,
    }
}

fn get_binning(stage1_hours: i64) -> String {
    let time_binning = match stage1_hours {
        1 => "date_trunc('hour', data.obstime - $6::interval, 'UTC') + $6",
        3 => {
            "date_bin('3 hours', data.obstime - $6::interval, TIMESTAMP '2000-01-01 00:00:00') + $6"
        }
        6 => {
            "date_bin('6 hours', data.obstime - $6::interval, TIMESTAMP '2000-01-01 00:00:00') + $6"
        }
        12 => {
            "date_bin('12 hours', data.obstime - $6::interval, TIMESTAMP '2000-01-01 00:00:00') + $6"
        }
        24 => "date_trunc('day', data.obstime - $6::interval, 'UTC') + $6",
        _ => unreachable!("unsupported stage 1 interval"),
    };
    time_binning.to_string()
}

fn get_patchwork_offset(
    timerange: Closed,
    aggregation_spec: AggregationSpec,
    patchwork_table: Arc<RwLock<patchwork::Table>>,
    roles_permit: &[i32],
    roles_station: &[i32],
) -> Result<Option<(PermitId, Truncated)>, Error> {
    let Some((permit, mut truncated)) = get_patchwork(
        timerange,
        aggregation_spec.label,
        roles_permit,
        roles_station,
        patchwork_table.read().unwrap().deref(),
    ) else {
        return Ok(None);
    };

    // post process the patch boundaries if aggregating above hourly
    if matches!(
        aggregation_spec.period,
        AggregationPeriod::Daily
            | AggregationPeriod::TwelveHours
            | AggregationPeriod::SixHours
            | AggregationPeriod::ThreeHours
    ) {
        let offset_hours = aggregation_spec.offset_hours;
        let hours_in_period = aggregation_spec.period.stage1_hours();
        let hours = if offset_hours < 0 {
            offset_hours + hours_in_period
        } else {
            offset_hours
        };
        let offset_time: NaiveTime = NaiveTime::from_hms_opt(hours as u32, 0, 0).unwrap();
        // NOTE: move the time forward since assume more likely to have continuation of older timeseries
        for p in truncated.patchwork.iter_mut() {
            p.from = p.from.date_naive().and_time(offset_time).and_utc();
        }
        // only trucate the to time if offset is negative
        if offset_hours < 0 {
            truncated.to = truncated.to.date_naive().and_time(offset_time).and_utc();
        }
    }
    Ok(Some((permit, truncated)))
}

pub async fn get_aggregation(
    conn: &PooledPgConn<'_>,
    timerange: Closed,
    aggregation_spec: AggregationSpec,
    patchwork_table: Arc<RwLock<patchwork::Table>>,
    roles_permit: &[i32],
    roles_station: &[i32],
) -> Result<Option<(PermitId, Vec<Aggregation>, Patchwork)>, Error> {
    // get patchwork and process the edges between patches
    let Some((permit, truncated)) = get_patchwork_offset(
        timerange,
        aggregation_spec.clone(),
        patchwork_table,
        roles_permit,
        roles_station,
    )?
    else {
        return Ok(None);
    };

    let mut futures = truncated
        .patchwork
        .iter()
        .zip(
            truncated
                .patchwork
                .iter()
                .map(|patch| patch.from)
                .chain(std::iter::once(truncated.to))
                .skip(1),
        )
        .map(|(patch, to)| {
            get_aggregation_sql(
                closed(patch.from, to),
                patch.source,
                aggregation_spec.clone(),
                conn,
            )
        })
        .collect::<FuturesOrdered<_>>();

    let mut aggregations = Vec::new();

    while let Some(result) = futures.next().await {
        let mut agg = result?;
        aggregations.append(&mut agg);
    }

    if aggregation_spec.period == AggregationPeriod::Monthly
        || aggregation_spec.period == AggregationPeriod::Yearly
    {
        // aggregate up to monthly or yearly from the daily data
        // here we use the outer_agg_type, which we have checked exists in the http handler
        let aggregations_monthly_or_yearly = get_aggregation_yearly_or_monthly(
            aggregation_spec.period,
            aggregation_spec.agg_type.outer.unwrap(),
            aggregation_spec.offset_hours,
            aggregations,
        )
        .await?;

        return Ok(Some((
            permit,
            aggregations_monthly_or_yearly,
            truncated.patchwork,
        )));
    }

    Ok(Some((permit, aggregations, truncated.patchwork)))
}

pub async fn get_aggregation_yearly_or_monthly(
    period: AggregationPeriod,
    outer_agg_type: AggregationType,
    offset_hours: i64,
    daily_agg: Vec<Aggregation>,
) -> Result<Vec<Aggregation>, Error> {
    // need to return empty to get a 404 if there is no data to aggregate!!
    if daily_agg.is_empty() {
        return Ok(daily_agg);
    }
    // chunk based on the aggregation period
    let chunks = daily_agg
        .into_iter()
        .chunk_by(|a| period.stage2_bin_end(a.bin_end, offset_hours));

    /*
    // printouts to check the chunking is correct
    chunks.into_iter().for_each(|(bin_end, group)| {
        println!("bin_end {:?}", bin_end);
        for c in group {
            println!("chunk insides {:?}", c.bin_end);
        }
        println!();
    });
    */

    let data: Vec<Aggregation> = chunks
        .into_iter()
        .map(|(end, days)| {
            let expected = period.stage2_expected_days(end) as usize;
            let value = outer_agg_type
                .reduce(days.map(|d| d.value))
                .and_then(|(res, count)| (count == expected).then_some(res));
            Aggregation {
                value,
                bin_end: (end + Duration::hours(offset_hours)),
            }
        })
        .collect();

    Ok(data)
}

async fn get_aggregation_sql(
    timerange: Closed,
    source: Option<SourceTs>,
    aggregation_spec: AggregationSpec,
    conn: &tokio_postgres::Client,
) -> Result<Vec<Aggregation>, Error> {
    // help the user by adjusting if they have used an offset and not adjusted their time inputs
    // so as not to get partially filled aggregations (for the first and last)
    let offset_duration = Duration::hours(aggregation_spec.offset_hours);
    let to = match timerange.to {
        t if t.time() == NaiveTime::MIN => t + offset_duration,
        t => t,
    };
    let from = match timerange.from {
        f if f.time() == NaiveTime::MIN => f + offset_duration,
        f => f,
    };
    let timerange = Closed { from, to };

    // calculate how many aggregations we should be able to create and preallocate the array
    let period_loop = Duration::hours(aggregation_spec.period.stage1_hours());
    let num_aggregations = (timerange.to - timerange.from).num_seconds()
        / (aggregation_spec.period.stage1_hours() * 3600);
    //eprintln!("num_aggregations: {}", num_aggregations);

    // We populate with Nones since we cannot be sure that when we get the data we will have an aggregation
    // for each time step, so this way we return a regularlized timeseries with empty values where we are missing
    // enough data for an aggregation
    let mut data: Vec<Aggregation> = (0..num_aggregations)
        .map(|i| {
            Aggregation {
                value: None,
                // Bin end is used in the output since that is the way it has been done in the climate division
                // that a time interval is represented by the end of the interval. The +1 is needed to start the count
                // at 1 instead of 0 (as is done in the code).
                bin_end: timerange.from + period_loop * (i as i32 + 1),
            }
        })
        .collect();
    let Some(source) = source else {
        // in case of a hole, we still need the `None`s to have regular output
        return Ok(data);
    };

    let time_binning = get_binning(aggregation_spec.period.stage1_hours());
    let offset_interval =
        pg_interval::Interval::new(0, 0, aggregation_spec.offset_hours * 3_600_000_000);

    // Figure out how to not do the caculation if missing too much data (highly dependent on timeresolution)
    // See Ketil's comment about how it was done in kdvh triggers: https://codeberg.org/metno/lard/pulls/83
    // Have a map of aggregation periods to minimums for certain timeresolutions,
    // construct the query string
    let query_string = {
        let min_count = if aggregation_spec.count_cutoff {
            if let Some(timeresolution) = source.timeresolution
                && let Some(min_count) =
                    get_min_count(aggregation_spec.period.stage1_hours(), timeresolution)
            {
                min_count
            } else {
                return Ok(data);
            }
        } else {
            0
        };
        let agg_expression = aggregation_spec
            .agg_type
            .inner
            .sql_expression(aggregation_spec.threshold_type);
        format!(
            r#"
                SELECT
                    {} AS agg_value,
                    {} AS time_bin
                FROM legacy.data AS data
                WHERE
                    data.timeseries = $1
                     AND data.obstime >= $2::timestamptz
                    AND data.obstime < $3::timestamptz
                    AND COALESCE(data.quality_code, -1) = ANY($4::int[])
                    AND MOD(
                        EXTRACT(EPOCH FROM (data.obstime - $2::timestamptz)),
                        EXTRACT(EPOCH FROM $5::interval)
                    ) = 0
                GROUP BY time_bin
                HAVING COUNT(*) >= {};
                "#,
            agg_expression, time_binning, min_count,
        )
    };
    /*
    eprintln!(
        "tsid: {}, timerange: {:?}, source.timeres: {:?}, offset: {:?}",
        source.tsid, timerange, source.timeresolution, offset_interval
    );
    */
    //println!("{}", query_string);

    let agg_results = conn
        .query(
            query_string.as_str(),
            &[
                &source.tsid,
                &timerange.from,
                &timerange.to,
                &aggregation_spec.accepted_qc,
                &source.timeresolution,
                &offset_interval,
            ],
        )
        .await;

    let rows = match agg_results {
        Ok(rows) => rows,
        Err(e) => {
            warn!("Error executing aggregation query: {:?}", e);
            return Err(Error::Database(e));
        }
    };

    for row in rows {
        let value = row.get("agg_value");
        let bin_start: DateTime<Utc> = row.get("time_bin");

        let index =
            ((bin_start - timerange.from).num_seconds() / period_loop.num_seconds()) as usize;

        //eprintln!("index: {}, value: {:?}", index, value);

        data[index].value = value;
    }

    Ok(data)
}
