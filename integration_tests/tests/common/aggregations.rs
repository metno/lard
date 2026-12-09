use chrono::{Duration, SecondsFormat, TimeZone, Utc};
use lard_egress::aggregations::{AggregationPeriod, AggregationType};
use lard_egress::http::aggregations::Resp;

pub async fn ensure_aggregations() {
    let t1: String = Utc
        .with_ymd_and_hms(2025, 1, 1, 0, 0, 0)
        .unwrap()
        .to_rfc3339_opts(SecondsFormat::Secs, true);
    let t2: String = Utc
        .with_ymd_and_hms(2025, 1, 3, 0, 0, 0)
        .unwrap()
        .to_rfc3339_opts(SecondsFormat::Secs, true);

    let cases = vec![
        (
            "can get monthly avg air_temperature for a station with hourly data",
            20005,
            211,
            format!(
                "?agg_type=avg(avg)&period={:?}&from={}&to={}",
                AggregationPeriod::Monthly,
                Utc.with_ymd_and_hms(2025, 2, 1, 0, 0, 0)
                    .unwrap()
                    .to_rfc3339_opts(SecondsFormat::Secs, true),
                Utc.with_ymd_and_hms(2026, 1, 1, 0, 0, 0)
                    .unwrap()
                    .to_rfc3339_opts(SecondsFormat::Secs, true),
            ),
            200,
            vec![
                // purposefully skip january get other 11 months
                Some(2.0),
                Some(2.0),
                Some(2.0),
                Some(2.0),
                Some(2.0),
                Some(2.0),
                Some(2.0),
                Some(2.0),
                Some(2.0),
                Some(2.0),
                Some(2.0),
            ],
        ),
        // checking offset interaction with creating monthly aggregations
        (
            "can get monthly avg air_temperature for a station with hourly data, 6 hours offset",
            20005,
            211,
            format!(
                "?agg_type=avg(avg)&period={:?}&offset_hours={:?}&from={}&to={}",
                AggregationPeriod::Monthly,
                Duration::hours(6).num_hours(),
                Utc.with_ymd_and_hms(2025, 2, 1, 0, 0, 0)
                    .unwrap()
                    .to_rfc3339_opts(SecondsFormat::Secs, true),
                Utc.with_ymd_and_hms(2025, 3, 1, 0, 0, 0)
                    .unwrap()
                    .to_rfc3339_opts(SecondsFormat::Secs, true),
            ),
            200,
            vec![Some(2.0)],
        ),
        (
            "can get monthly avg air_temperature for a station with hourly data, -1 hour offset",
            20005,
            211,
            format!(
                "?agg_type=avg(avg)&period={:?}&offset_hours={:?}&from={}&to={}",
                AggregationPeriod::Monthly,
                Duration::hours(-1).num_hours(),
                Utc.with_ymd_and_hms(2025, 2, 1, 0, 0, 0)
                    .unwrap()
                    .to_rfc3339_opts(SecondsFormat::Secs, true),
                Utc.with_ymd_and_hms(2025, 3, 1, 0, 0, 0)
                    .unwrap()
                    .to_rfc3339_opts(SecondsFormat::Secs, true),
            ),
            200,
            vec![Some(2.0)],
        ),
        // check yearly aggregations
        (
            "can get yearly sum avg air_temperature for a station with hourly data",
            20005,
            211,
            format!(
                "?agg_type=sum(avg)&period={:?}&from={}&to={}",
                AggregationPeriod::Yearly,
                t1,
                Utc.with_ymd_and_hms(2026, 1, 1, 0, 0, 0)
                    .unwrap()
                    .to_rfc3339_opts(SecondsFormat::Secs, true),
            ),
            200,
            vec![Some(730.0)],
        ),
        (
            "cannot get yearly sum avg air_temperature for if do not ask for whole year",
            20005,
            211,
            format!(
                "?agg_type=sum(avg)&period={:?}&from={}&to={}",
                AggregationPeriod::Yearly,
                t1,
                Utc.with_ymd_and_hms(2026, 6, 1, 0, 0, 0)
                    .unwrap()
                    .to_rfc3339_opts(SecondsFormat::Secs, true),
            ),
            400,
            vec![None],
        ),
        // note: eventually need to calculate over_time(tendency_of_surface_air_pressure PT3H)
        (
            "can get max 3H air_pressure for a station with hourly data",
            20005,
            173,
            format!(
                "?agg_type={:?}&period={:?}&from={}&to={}",
                AggregationType::Max,
                AggregationPeriod::ThreeHours,
                t1,
                Utc.with_ymd_and_hms(2025, 1, 1, 12, 0, 0)
                    .unwrap()
                    .to_rfc3339_opts(SecondsFormat::Secs, true),
            ),
            200,
            vec![Some(1000.0), Some(1000.0), Some(1000.0), Some(1000.0)],
        ),
        (
            "can get daily GD17 using threshold",
            20005,
            211,
            format!(
                "?agg_type={:?}&threshold_type=integral_of_deficit(17)&period={:?}&from={}&to={}",
                AggregationType::Avg,
                AggregationPeriod::Daily,
                t1,
                t2,
            ),
            200,
            vec![Some(15.0), Some(15.0)],
        ),
        (
            "can get GD17 using threshold, and sum it to monthly",
            20005,
            211,
            format!(
                "?agg_type=sum(avg)&threshold_type=integral_of_deficit(17)&period={:?}&from={}&to={}",
                AggregationPeriod::Monthly,
                t1,
                Utc.with_ymd_and_hms(2025, 3, 1, 0, 0, 0)
                    .unwrap()
                    .to_rfc3339_opts(SecondsFormat::Secs, true),
            ),
            200,
            vec![Some(465.0), Some(420.0)],
        ),
        (
            "can get integral excess threshold of 0 daily",
            20005,
            211,
            format!(
                "?agg_type=avg&threshold_type=integral_of_excess(0)&period={:?}&from={}&to={}",
                AggregationPeriod::Daily,
                t1,
                t2,
            ),
            200,
            vec![Some(2.0), Some(2.0)],
        ),
        (
            "can get greater with threshold of 2, and sum (count) to monthly",
            20005,
            211,
            format!(
                "?agg_type=sum(avg)&threshold_type=greater(2)&period={:?}&from={}&to={}",
                AggregationPeriod::Monthly,
                t1,
                Utc.with_ymd_and_hms(2025, 3, 1, 0, 0, 0)
                    .unwrap()
                    .to_rfc3339_opts(SecondsFormat::Secs, true),
            ),
            200,
            vec![Some(0.0), Some(0.0)],
        ),
        (
            "can get daily min air_temperature for a station with hourly data",
            20005,
            211,
            format!(
                "?agg_type={:?}&period={:?}&from={}&to={}",
                AggregationType::Min,
                AggregationPeriod::Daily,
                t1,
                t2,
            ),
            200,
            vec![Some(2.0), Some(2.0)],
        ),
        (
            "can get daily min air_temperature for a station with hourly data, with an offset of 6 hours",
            20005,
            211,
            format!(
                "?agg_type={:?}&period={:?}&offset_hours={:?}&from={}&to={}",
                AggregationType::Min,
                AggregationPeriod::Daily,
                Duration::hours(6).num_hours(),
                t1,
                t2,
            ),
            200,
            vec![Some(2.0), Some(2.0)],
        ),
        (
            "can get daily min air_temperature for a station with hourly data, with an offset of -6 hours",
            20005,
            211,
            format!(
                "?agg_type={:?}&period={:?}&offset_hours={:?}&from={}&to={}",
                AggregationType::Min,
                AggregationPeriod::Daily,
                Duration::hours(-6).num_hours(),
                t1,
                t2,
            ),
            200,
            vec![Some(2.0), Some(2.0)],
        ),
        (
            "cannot get daily max air_temperature since outside availability",
            20005,
            211,
            format!(
                "?agg_type={:?}&period={:?}&from={}&to={}",
                AggregationType::Max,
                AggregationPeriod::Daily,
                Utc.with_ymd_and_hms(2023, 1, 2, 0, 0, 0)
                    .unwrap()
                    .to_rfc3339_opts(SecondsFormat::Secs, true),
                Utc.with_ymd_and_hms(2023, 1, 3, 0, 0, 0)
                    .unwrap()
                    .to_rfc3339_opts(SecondsFormat::Secs, true),
            ),
            404,
            vec![None],
        ),
        (
            "empty aggregations for daily avg air_temperature since not enough data in that period",
            20006,
            211,
            format!(
                "?agg_type={:?}&period={:?}&offset_hours={:?}&from={}&to={}",
                AggregationType::Avg,
                AggregationPeriod::Daily,
                Duration::hours(0).num_hours(),
                t1,
                t2,
            ),
            200,
            vec![None, None],
        ),
        (
            "can get daily avg air_temperature despite not enough data when minimum-count filtering is disabled",
            20006,
            211,
            format!(
                "?agg_type={:?}&period={:?}&offset_hours={:?}&count_cutoff=false&from={}&to={}",
                AggregationType::Avg,
                AggregationPeriod::Daily,
                Duration::hours(0).num_hours(),
                t1,
                t2,
            ),
            200,
            vec![Some(1.0), Some(1.0)],
        ),
        (
            "cannot get aggregation since some data is 10 min late",
            20007,
            211,
            format!(
                "?agg_type={:?}&period={:?}&offset_hours={:?}&from={}&to={}",
                AggregationType::Max,
                AggregationPeriod::Daily,
                Duration::hours(0).num_hours(),
                t1,
                t2,
            ),
            200, // exist but only nulls
            vec![None, None],
        ),
        (
            "get sum of rainfall for a timeseries PT10M data",
            20007,
            106,
            format!(
                "?agg_type={:?}&period={:?}&offset_hours={:?}&from={}&to={}",
                AggregationType::Sum,
                AggregationPeriod::Daily,
                Duration::hours(0).num_hours(),
                t1,
                t2,
            ),
            200,
            vec![None, Some(864.0)],
        ),
        // TODO: assess what the code should be for this case...
        (
            "cannot daily sum of rainfall for data that is already P1D",
            20007,
            106,
            format!(
                "?agg_type={:?}&period={:?}&offset_hours={:?}&from={}&to={}",
                AggregationType::Sum,
                AggregationPeriod::Daily,
                Duration::hours(0).num_hours(),
                Utc.with_ymd_and_hms(2024, 12, 29, 0, 0, 0)
                    .unwrap()
                    .to_rfc3339_opts(SecondsFormat::Secs, true),
                Utc.with_ymd_and_hms(2024, 12, 30, 0, 0, 0)
                    .unwrap()
                    .to_rfc3339_opts(SecondsFormat::Secs, true),
            ),
            200,
            vec![None],
        ),
        (
            "get gap in time (this should be fixed once the patchwork structure is adapted to explicitly include holes)",
            20007,
            106,
            format!(
                "?agg_type={:?}&period={:?}&offset_hours={:?}&from={}&to={}",
                AggregationType::Max,
                AggregationPeriod::Daily,
                Duration::hours(0).num_hours(),
                Utc.with_ymd_and_hms(2024, 12, 30, 0, 0, 0)
                    .unwrap()
                    .to_rfc3339_opts(SecondsFormat::Secs, true),
                t2,
            ),
            200,
            vec![Some(1.0), None, None, Some(6.0)], // two different timeseries, but a hole between... if holes are marked correctly
        ),
        (
            "in order to get some of this aggregation, the overlapp between two timeseries from patchwork must be shifted",
            20005,
            211,
            format!(
                "?agg_type={:?}&period={:?}&offset_hours={:?}&from={}&to={}",
                AggregationType::Min,
                AggregationPeriod::Daily,
                Duration::hours(18).num_hours(), // asking for something over midnight where there is a switch in the patchwork priorities
                Utc.with_ymd_and_hms(2024, 12, 30, 0, 0, 0)
                    .unwrap()
                    .to_rfc3339_opts(SecondsFormat::Secs, true),
                t2,
            ),
            200,
            // first timeseries, lacking data, second timeseries
            vec![Some(-3.0), None, Some(2.0), Some(2.0)],
        ),
    ];

    for (description, station_id, param_id, params, expected_status, expected_values) in cases {
        let url = format!(
            "http://localhost:3000/aggregations/station/{station_id}/param/{param_id}{params}",
        );
        //println!("{}", description);
        let resp = reqwest::get(url).await.unwrap();
        let status = resp.status().as_u16();
        assert_eq!(
            status, expected_status,
            "Expected status {} but got {} for case: {}",
            expected_status, status, description
        );

        if expected_status == 200 {
            let body: Resp = resp.json().await.unwrap();
            //println!("body: {:?}", body);
            assert!(
                !body.data.is_empty(),
                "Expected at least one aggregation for case: {}",
                description
            );
            assert!(
                expected_values.len() == body.data.len(),
                "Expected length of data {} but got {}, for case: {}",
                expected_values.len(),
                body.data.len(),
                description
            );
            //eprintln!("expect: {:?}, got: {:?}", expected_values, body.data);
            // zip the two vecs
            for (datum, expect) in body.data.iter().zip(expected_values.iter()) {
                assert!(
                    *expect == datum.value,
                    "Expected value {:?} but got {:?} timeseries for case: {}",
                    expect,
                    datum.value,
                    description
                );
            }
        }
    }
    eprintln!("aggregations ok");
}
