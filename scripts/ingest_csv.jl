#!/usr/bin/env julia
using Pkg
Pkg.activate(joinpath(@__DIR__, ".."))
using MealaCore

function main()
    if length(ARGS) < 2
        println("Usage: julia scripts/ingest_csv.jl <path/to/flight.csv> <FLIGHT-ID> [VehicleUID] [AutopilotStack] [AmbientTempC]")
        exit(1)
    end
    csv_path = ARGS[1]
    flight_id = ARGS[2]
    vehicle_uid = length(ARGS) >= 3 ? ARGS[3] : "TailSitter-VTOL-01"
    stack = length(ARGS) >= 4 ? ARGS[4] : "ArduPilot"
    temp_c = length(ARGS) >= 5 ? parse(Float64, ARGS[5]) : 15.0

    store = TelemetryStore("./data")
    res = ingest_csv!(
        store,
        csv_path;
        flight_id = flight_id,
        vehicle_uid = vehicle_uid,
        autopilot_type = stack,
        ambient_temp_c = temp_c,
    )
    println("Ingested \$(res.flight_id) -> \$(res.parquet_path) (min_v=\$(res.min_battery_v)V, alert=\$(res.had_alert))")
end

main()
