# Meala Julia (`mealadev/meala-julia`)

**Native Julia GNC, aerospace telemetry analysis, and spectral vibration toolkit for the [Meala](https://meala.dev) flight log ecosystem.**

`MealaCore.jl` reads and writes the exact same **SQLite + Apache Parquet** canonical schema used by [`mealadev/meala-jupyter`](https://github.com/mealadev/meala-jupyter) and [`mealadev/meala`](https://github.com/mealadev/meala)—letting flight-dynamics engineers query flight metadata with `SQLite.jl`, load column-selective telemetry into `DataFrames.jl` via `Parquet2.jl`, and run Welch PSD vibration analysis with `DSP.jl`.

---

## Features

* **100% Schema Interoperability:** Point `TelemetryStore("./data")` at any existing Meala `data/` directory to query `meala_flights.db` and `parquet_store/*.parquet` natively in Julia with zero conversion.
* **Column-Selective Parquet Loading:** Load only specific telemetry channels (`[:vbat_v, :vibe_z]`) into typed `Float64`/`Float32` `DataFrames`.
* **Built-In Spectral Analysis (`DSP.jl`):** Compute Welch power spectral density (`compute_vibration_psd`) directly on normalized time-series streams.
* **IJulia / Pluto Ready:** Includes an interactive notebook (`notebooks/01_gnc_spectral_analysis.ipynb`) and CLI CSV ingestor (`scripts/ingest_csv.jl`).

---

## Quickstart

```bash
git clone https://github.com/mealadev/meala-julia.git
cd meala-julia
julia --project=. -e 'using Pkg; Pkg.instantiate(); Pkg.test()'
```

### Usage in Julia

```julia
using MealaCore

store = TelemetryStore("./data")
seed_demo_store!(store)

# Query SQLite flight index
cold_alerts = query_flights(store; max_temp_c = -18.0, only_alerts = true)

# Stream selected Parquet columns into a DataFrame
df = load_series(store, "FLT-2019-0114"; columns = [:vbat_v, :vibe_z])
psd = compute_vibration_psd(df)
```

---

## License

MIT — see [meala.dev](https://meala.dev) for full cross-language architecture documentation.
