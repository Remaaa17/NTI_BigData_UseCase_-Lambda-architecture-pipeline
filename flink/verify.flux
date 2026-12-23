// Newest record of each kind in InfluxDB. Used by finish_project.ps1 -Step verify
from(bucket: "crypto-realtime")
  |> range(start: -30d)
  |> filter(fn: (r) => r._measurement =~ /^(flink|batch)_/)
  |> keep(columns: ["_time", "_measurement"])
  |> group(columns: ["_measurement"])
  |> sort(columns: ["_time"])
  |> last(column: "_time")
