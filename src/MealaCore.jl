module MealaCore

using CSV
using DBInterface
using DSP
using DataFrames
using Dates
using JSON3
using Parquet2
using Random
using SQLite
using Statistics

export CANONICAL_COLUMNS,
       TelemetryStore,
       enforce_canonical_schema,
       generate_synthetic_flight,
       ingest_dataframe!,
       ingest_csv!,
       query_flights,
       load_series,
       compute_vibration_psd,
       seed_demo_store!

const CANONICAL_COLUMNS = [
    :timestamp_ms,
    :lat,
    :lon,
    :alt_m,
    :roll_deg,
    :pitch_deg,
    :yaw_deg,
    :climb_rate_mps,
    :vbat_v,
    :curr_a,
    :vibe_z,
    :throttle_pct,
]

struct TelemetryStore
    db_path::String
    parquet_dir::String
    db::SQLite.DB
end

function TelemetryStore(base_dir::AbstractString = "./data")
    mkpath(base_dir)
    pq_dir = joinpath(base_dir, "parquet_store")
    mkpath(pq_dir)
    db_path = joinpath(base_dir, "meala_flights.db")
    db = SQLite.DB(db_path)
    _init_schema!(db)
    return TelemetryStore(db_path, pq_dir, db)
end

function _init_schema!(db::SQLite.DB)
    DBInterface.execute(
        db,
        """
        CREATE TABLE IF NOT EXISTS flights (
            flight_id TEXT PRIMARY KEY,
            vehicle_uid TEXT NOT NULL,
            battery_uid TEXT,
            autopilot_type TEXT NOT NULL,
            pilot TEXT,
            takeoff_time TEXT NOT NULL,
            duration_sec INTEGER DEFAULT 0,
            takeoff_lat REAL DEFAULT 0.0,
            takeoff_lon REAL DEFAULT 0.0,
            min_battery_v REAL DEFAULT 0.0,
            max_vibe_z REAL DEFAULT 0.0,
            ambient_temp_c REAL DEFAULT 15.0,
            had_alert INTEGER DEFAULT 0,
            notes TEXT DEFAULT '',
            parameters_json TEXT DEFAULT '{}',
            parquet_path TEXT NOT NULL
        )
        """,
    )
    return nothing
end

function enforce_canonical_schema(df::DataFrame)::DataFrame
    out = DataFrame()
    n = nrow(df)

    f64_cols = Set([:timestamp_ms, :lat, :lon])
    for col in CANONICAL_COLUMNS
        T = col in f64_cols ? Float64 : Float32
        if hasproperty(df, col)
            raw = df[!, col]
            out[!, col] = T[ismissing(v) || isnan(Float64(v)) ? zero(T) : T(v) for v in raw]
        else
            out[!, col] = zeros(T, n)
        end
    end

    sort!(out, :timestamp_ms)
    if nrow(out) > 0
        t0 = out.timestamp_ms[1]
        out.timestamp_ms .-= t0
    end
    return out
end

function generate_synthetic_flight(; seed::Int = 42, cold_failure::Bool = false)::DataFrame
    rng = MersenneTwister(seed)
    n = 500
    t = collect(range(0.0, 420_000.0; length = n))
    lat = 43.7764 .+ cumsum(randn(rng, n) .* 0.000025)
    lon = -79.3472 .+ cumsum(randn(rng, n) .* 0.000025)

    climb_seg = collect(range(0.0, 120.0; length = 100))
    cruise_seg = 120.0 .+ randn(rng, 300) .* 1.1
    descent_seg = if cold_failure
        collect(range(120.0, 0.0; length = 100)) .^ 1.04
    else
        collect(range(120.0, 0.0; length = 100))
    end
    alt = vcat(climb_seg, cruise_seg, descent_seg)

    vbat = collect(range(25.2, 22.4; length = n)) .+ randn(rng, n) .* 0.04
    if cold_failure
        vbat[(n - 74):n] .= collect(range(21.6, 18.1; length = 75))
        vbat[(n - 19):n] .= 0.0
    end

    dt_s = (t[2] - t[1]) / 1000.0
    climb_rate = similar(alt)
    climb_rate[1] = (alt[2] - alt[1]) / dt_s
    for i in 2:(n - 1)
        climb_rate[i] = (alt[i + 1] - alt[i - 1]) / (2.0 * dt_s)
    end
    climb_rate[n] = (alt[n] - alt[n - 1]) / dt_s

    throttle = clamp.(54.0 .+ climb_rate .* 4.8 .+ randn(rng, n) .* 1.8, 0.0, 100.0)
    if cold_failure
        throttle[(n - 19):n] .= 0.0
    end

    vibe_base = cold_failure ? 28.2 : 11.5
    raw = DataFrame(
        timestamp_ms = t,
        lat = lat,
        lon = lon,
        alt_m = alt,
        roll_deg = randn(rng, n) .* 3.2,
        pitch_deg = 2.0 .+ randn(rng, n) .* 2.2,
        yaw_deg = mod.(range(0.0, 180.0; length = n), 360.0),
        climb_rate_mps = climb_rate,
        vbat_v = vbat,
        curr_a = throttle .* 0.45 .+ randn(rng, n) .* 0.7,
        vibe_z = vibe_base .+ randn(rng, n) .* 1.9,
        throttle_pct = throttle,
    )
    return enforce_canonical_schema(raw)
end

function ingest_dataframe!(
    store::TelemetryStore,
    df::DataFrame;
    flight_id::AbstractString,
    vehicle_uid::AbstractString = "TailSitter-VTOL-01",
    battery_uid::AbstractString = "BAT-6S-001",
    autopilot_type::AbstractString = "ArduPilot",
    pilot::AbstractString = "Brandon H.",
    takeoff_time::AbstractString = Dates.format(now(UTC), dateformat"yyyy-mm-ddTHH:MM:SSZ"),
    ambient_temp_c::Real = 15.0,
    notes::AbstractString = "",
    parameters::Dict = Dict{String, Any}(),
)::NamedTuple
    canonical = enforce_canonical_schema(df)
    pq_path = joinpath(store.parquet_dir, "$(flight_id).parquet")
    Parquet2.writefile(pq_path, canonical)

    valid_v = filter(v -> v > 1.0f0, canonical.vbat_v)
    min_v = isempty(valid_v) ? 0.0 : round(Float64(minimum(valid_v)); digits = 2)
    max_vibe = nrow(canonical) > 0 ? round(Float64(maximum(canonical.vibe_z)); digits = 2) : 0.0
    dur_sec = nrow(canonical) > 1 ? round(Int, (canonical.timestamp_ms[end] - canonical.timestamp_ms[1]) / 1000.0) : 0
    lat0 = nrow(canonical) > 0 ? canonical.lat[1] : 0.0
    lon0 = nrow(canonical) > 0 ? canonical.lon[1] : 0.0
    had_alert = (min_v < 20.0 || max_vibe > 25.0 || any(==(0.0f0), canonical.vbat_v)) ? 1 : 0

    stmt = SQLite.Stmt(
        store.db,
        """
        INSERT OR REPLACE INTO flights (
            flight_id, vehicle_uid, battery_uid, autopilot_type, pilot,
            takeoff_time, duration_sec, takeoff_lat, takeoff_lon,
            min_battery_v, max_vibe_z, ambient_temp_c, had_alert,
            notes, parameters_json, parquet_path
        ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
        """,
    )
    DBInterface.execute(
        stmt,
        [
            String(flight_id),
            String(vehicle_uid),
            String(battery_uid),
            String(autopilot_type),
            String(pilot),
            String(takeoff_time),
            dur_sec,
            lat0,
            lon0,
            min_v,
            max_vibe,
            Float64(ambient_temp_c),
            had_alert,
            String(notes),
            JSON3.write(parameters),
            pq_path,
        ],
    )

    return (
        flight_id = String(flight_id),
        parquet_path = pq_path,
        min_battery_v = min_v,
        max_vibe_z = max_vibe,
        had_alert = had_alert == 1,
    )
end

function ingest_csv!(store::TelemetryStore, csv_path::AbstractString; kwargs...)
    raw = CSV.read(csv_path, DataFrame)
    return ingest_dataframe!(store, raw; kwargs...)
end

function query_flights(
    store::TelemetryStore;
    autopilot_type::Union{Nothing, AbstractString} = nothing,
    max_temp_c::Union{Nothing, Real} = nothing,
    only_alerts::Bool = false,
)::DataFrame
    clauses = String[]
    params = Any[]

    if autopilot_type !== nothing && !isempty(autopilot_type)
        push!(clauses, "autopilot_type = ?")
        push!(params, String(autopilot_type))
    end
    if max_temp_c !== nothing
        push!(clauses, "ambient_temp_c <= ?")
        push!(params, Float64(max_temp_c))
    end
    if only_alerts
        push!(clauses, "had_alert = 1")
    end

    where_sql = isempty(clauses) ? "" : "WHERE " * join(clauses, " AND ")
    sql = "SELECT * FROM flights $(where_sql) ORDER BY takeoff_time DESC"
    cursor = DBInterface.execute(store.db, sql, params)
    return DataFrame(cursor)
end

function load_series(
    store::TelemetryStore,
    flight_id::AbstractString;
    columns::Union{Nothing, Vector{Symbol}} = nothing,
)::DataFrame
    pq_path = joinpath(store.parquet_dir, "$(flight_id).parquet")
    isfile(pq_path) || error("Parquet telemetry file not found for flight_id=$(flight_id)")

    ds = Parquet2.Dataset(pq_path)
    df = DataFrame(ds; copycols = true)
    if columns !== nothing
        keep = unique(vcat([:timestamp_ms], columns))
        return select(df, keep)
    end
    return df
end

function compute_vibration_psd(df::DataFrame; signal_col::Symbol = :vibe_z)
    nrow(df) >= 16 || error("At least 16 samples required for spectral analysis")
    dt_ms = median(diff(df.timestamp_ms))
    fs = 1000.0 / max(dt_ms, 1e-6)
    sig = Float64.(df[!, signal_col]) .- mean(Float64.(df[!, signal_col]))
    pgram = welch_pgram(sig, min(length(sig), 128), min(length(sig) ÷ 2, 64); fs = fs)
    return (freqs_hz = collect(freq(pgram)), power = collect(power(pgram)), fs_hz = fs)
end

function seed_demo_store!(store::TelemetryStore)
    existing = DataFrame(DBInterface.execute(store.db, "SELECT COUNT(*) AS n FROM flights"))
    if existing.n[1] > 0
        return query_flights(store)
    end

    samples = [
        ("FLT-2019-0114", "TailSitter-VTOL-01", "BAT-6S-002", "ArduPilot", "Fiona M.",
         "2019-01-14T09:42:00Z", -21.5, true, 101,
         "Cold weather electrolytic capacitor voltage spike failure.",
         Dict("BATT_CRT_VOLT" => 21.0, "INS_ACCEL_FILTER" => 20)),
        ("FLT-2019-1219", "TailSitter-VTOL-01", "BAT-6S-005", "ArduPilot", "Tim R.",
         "2019-12-19T10:15:00Z", -20.2, true, 202,
         "Repeated winter shutdown before Christmas.",
         Dict("BATT_CRT_VOLT" => 21.0, "INS_ACCEL_FILTER" => 20)),
        ("FLT-2026-0208", "TailSitter-VTOL-02", "BAT-6S-011", "PX4", "Brandon H.",
         "2026-02-08T14:10:00Z", -17.0, false, 303,
         "Upgraded to solid polymer ESC capacitors. Nominal flight.",
         Dict("BAT1_V_CRIT" => 21.0, "MC_ROLL_P" => 6.5)),
        ("FLT-2026-0514", "Mapper-Quad-04", "BAT-4S-019", "ArduPilot", "Brandon H.",
         "2026-05-14T11:20:00Z", 18.4, false, 404,
         "PID tuning flight; roll/pitch solid, yaw needs slightly more D.",
         Dict("ATC_RAT_RLL_P" => 0.135, "ATC_RAT_YAW_D" => 0.004)),
    ]

    for (fid, veh, bat, stack, pilot, dt, temp, is_cold, seed, notes, params) in samples
        df = generate_synthetic_flight(seed = seed, cold_failure = is_cold)
        ingest_dataframe!(
            store,
            df;
            flight_id = fid,
            vehicle_uid = veh,
            battery_uid = bat,
            autopilot_type = stack,
            pilot = pilot,
            takeoff_time = dt,
            ambient_temp_c = temp,
            notes = notes,
            parameters = params,
        )
    end
    return query_flights(store)
end

end # module MealaCore
