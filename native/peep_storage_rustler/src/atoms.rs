//! The atoms the NIFs decode and encode.

rustler::atoms! {
    metric_counter = "Elixir.Telemetry.Metrics.Counter",
    metric_sum = "Elixir.Telemetry.Metrics.Sum",
    metric_last_value = "Elixir.Telemetry.Metrics.LastValue",
    metric_distribution = "Elixir.Telemetry.Metrics.Distribution",
    peep_buckets,
    infinity,
    sum,
    peep_storage_error,
    bad_tags_map,
    bad_argument,
    already_registered,
    not_registered,
    unknown_metric_id,
    bad_tag_index,
    bad_measurement,
    map_build_failed,
}
