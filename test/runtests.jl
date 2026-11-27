using Test
using DataFrames
using MealaCore

@testset "MealaCore Julia Suite" begin
    tmp_dir = mktempdir()
    store = TelemetryStore(tmp_dir)

    seeded = seed_demo_store!(store)
    @test nrow(seeded) == 4

    cold_alerts = query_flights(store; max_temp_c = -18.0, only_alerts = true)
    @test nrow(cold_alerts) == 2
    @test all(<=(-18.0), cold_alerts.ambient_temp_c)

    sub = load_series(store, "FLT-2019-0114"; columns = [:vbat_v, :vibe_z])
    @test names(sub) == ["timestamp_ms", "vbat_v", "vibe_z"]
    @test nrow(sub) == 500
    @test sub.timestamp_ms[1] == 0.0
    @test minimum(sub.vbat_v) == 0.0f0

    psd = compute_vibration_psd(sub; signal_col = :vibe_z)
    @test length(psd.freqs_hz) == length(psd.power)
    @test psd.fs_hz > 0.0
end
