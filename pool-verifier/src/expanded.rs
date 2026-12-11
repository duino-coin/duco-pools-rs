//! Additional runtime scenarios and the injected internal tests.
//!
//! This file extends the scenario registry in `suites` without making
//! production code responsible for test orchestration. `internal` cases each
//! run one test appended under `#[cfg(test)]` (see `injected/`). All other
//! cases run against a separate release pool process, like those in `suites`.

use crate::harness::{ensure_accepted, is_accepted, stat, Harness, Miner, Options, WAIT};
use crate::mock::{Fault, Mock, Upload};
use crate::suites::Case;
use anyhow::{Context, Result};
use serde_json::{json, Value};
use std::{path::Path, time::Duration};
use tokio::time::{sleep, timeout};

pub const CASES: &[Case] = &[
    Case::new("internal", "reward-vectors"),
    Case::new("internal", "difficulty-vectors"),
    Case::new("internal", "sanitizers"),
    Case::new("internal", "seeded-allocator"),
    Case::new("internal", "config-defaults-roundtrip"),
    Case::new("internal", "bans-persistence"),
    // Disabled: "interval-two-counts" and "interval-five-counts" (see the
    // commented-out scenario in `run`).
    Case::new("counters", "interval-two-rewards"),
    Case::new("counters", "interval-five-rewards"),
    Case::new("counters", "partial-disconnect"),
    Case::new("counters", "partial-shutdown"),
    Case::new("counters", "publication-rejection-boundaries"),
    Case::new("counters", "reward-formula-mining"),
    Case::new("counters", "chip-id-mismatch"),
    Case::new("protocol", "fragmented-frames"),
    Case::new("protocol", "frame-boundaries"),
    Case::new("protocol", "empty-frame"),
    Case::new("protocol", "field-count-limits"),
    Case::new("protocol", "nonce-overflow"),
    Case::new("protocol", "motd-version"),
    Case::new("protocol", "invalid-hashrates"),
    Case::new("protocol", "estimated-hashrates"),
    Case::new("protocol", "metadata-sanitization"),
    Case::new("protocol", "metadata-defaults"),
    Case::new("protocol", "iot-boundaries"),
    Case::new("protocol", "password-boundaries"),
    Case::new("protocol", "legacy-key"),
    Case::new("protocol", "hash-chain-block-details"),
    Case::new("kolka", "reverse-mixed-reuse"),
    Case::new("kolka", "overlapping-churn"),
    Case::new("kolka", "worker-limit-recovery"),
    Case::new("kolka", "esp32-downgrade"),
    Case::new("lifecycle", "adaptive-mining-average"),
    Case::new("lifecycle", "dashboard-disabled"),
    Case::new("lifecycle", "dashboard-key-boundary"),
    Case::new("lifecycle", "dashboard-schema"),
    Case::new("lifecycle", "guessed-port"),
    Case::new("lifecycle", "preexisting-ip-ban"),
    Case::new("lifecycle", "ban-reconnect"),
    Case::new("lifecycle", "ip-ban-expiry"),
    Case::new("lifecycle", "localhost-exemption"),
    Case::new("lifecycle", "refreshed-bans"),
    Case::new("lifecycle", "startup-invalid-config"),
    Case::new("lifecycle", "startup-missing-field"),
    Case::new("lifecycle", "startup-ip-disconnect"),
    Case::new("lifecycle", "startup-master-reject"),
    Case::new("lifecycle", "startup-master-disconnect"),
    Case::new("lifecycle", "startup-master-invalid-utf8"),
    Case::new("lifecycle", "startup-master-delay"),
    Case::new("lifecycle", "startup-corrupt-rewards"),
    Case::new("sync", "pending-rewards-reload"),
    Case::new("sync", "rejected-sync-reply"),
    Case::new("sync", "transport-disconnect-retry"),
    Case::new("sync", "transport-timeout-retry"),
    Case::new("sync", "ip-fallback"),
    Case::new("sync", "ip-no-cache"),
    Case::new("sync", "staging-workers-write-failure"),
    Case::new("sync", "staging-rewards-write-failure"),
    Case::new("sync", "shutdown-held-upload"),
    Case::new("curve", "invalid-refresh-rejected"),
    Case::new("curve", "saved-curve-fallback"),
    Case::new("curve", "startup-without-curve"),
    Case::new("curve", "bans-outage"),
    Case::slow("connections", "active-job-timeout"),
    Case::slow("lifecycle", "rate-window-reset"),
];

/// `sync/rewards_verifier.json` as a failed final sync of an earlier run left it.
/// Both values are exact in `f32`.
const PENDING_REWARDS: &str = r#"{"alice":0.25,"carol":1.5}"#;

/// Scenarios that expect the pool to refuse to start. They are launched without
/// waiting for readiness. (`startup-master-delay` starts successfully;
/// `startup-and-auth` lives in `suites`.)
fn is_startup_failure(name: &str) -> bool {
    name.starts_with("startup-") && name != "startup-and-auth" && name != "startup-master-delay"
}

/// Adjusts the shared default [`Options`] where a scenario needs a distinct
/// fixture. A `null` config value removes that key entirely.
pub fn options(case: &Case, o: &mut Options) {
    o.case = case.name;
    match case.name {
        "interval-two-counts" | "interval-two-rewards" | "publication-rejection-boundaries" => {
            o.stats_every = 2
        }
        "interval-five-counts"
        | "interval-five-rewards"
        | "partial-disconnect"
        | "partial-shutdown" => o.stats_every = 5,
        // Keys of 20 characters or fewer disable `/data`; 21 is the shortest
        // accepted key.
        "dashboard-disabled" => {
            o.config["dashboard_key"] = json!("x".repeat(20));
            o.dashboard_disabled = true;
        }
        "dashboard-key-boundary" => o.config["dashboard_key"] = json!("x".repeat(21)),
        "guessed-port" => o.config["guessPort"] = json!(true),
        "worker-limit-recovery" => o.max_workers = 1,
        "preexisting-ip-ban" => o.initial_files.push((
            "config/bans.json".into(),
            json!({"bannedIPs":["127.0.0.2"],"bannedUsernames":[]}).to_string(),
        )),
        "startup-invalid-config" => o
            .initial_files
            .push(("config/config.json".into(), "{".into())),
        "startup-missing-field" => o.config["host"] = Value::Null,
        // left behind by a failed final sync of an earlier run
        "pending-rewards-reload" => o
            .initial_files
            .push(("sync/rewards_verifier.json".into(), PENDING_REWARDS.into())),
        "startup-corrupt-rewards" => o
            .initial_files
            .push(("sync/rewards_verifier.json".into(), "{".into())),
        // every share is a block with the saved curve, not with the master's
        "saved-curve-fallback" => o.initial_files.push((
            "config/curve.json".into(),
            crate::mock::curve(true).to_string(),
        )),
        // `/data` blanks the mining keys; these read them from the sync upload instead
        "password-boundaries" | "legacy-key" => o.sync_secs = 1,
        // the upload is held while miners submit shares; the pool's request timeout
        // must not end it before the scenario releases it
        "inflight-shares"
        | "inflight-rewards"
        | "inflight-failed-retry"
        | "cleanup-missing-rewards"
        | "cleanup-missing-workers" => o.config["timeout"] = json!(30),
        _ => {}
    }
    if is_startup_failure(case.name) {
        o.launch_only = true;
    }
    if matches!(
        case.name,
        "interval-two-rewards"
            | "interval-five-rewards"
            | "partial-disconnect"
            | "partial-shutdown"
            | "hash-chain-block-details"
            | "transport-disconnect-retry"
            | "transport-timeout-retry"
            | "shutdown-held-upload"
            | "invalid-refresh-rejected"
    ) {
        o.blocks = true;
    }
    // partial-disconnect and reward-formula-mining: a closed connection's pending reward is only
    // dropped by an accepted sync
    if matches!(
        case.name,
        "shutdown-held-upload" | "partial-disconnect" | "reward-formula-mining"
    ) {
        o.sync_secs = 1;
    }
}

/// Queues mock faults and fixture changes for scenarios that need them during
/// startup. Called before the pool launches, so its first requests cannot race
/// ahead of scenario setup.
pub fn configure_mock(name: &str, mock: &Mock) {
    let master = || mock.shared.master_reply.lock().unwrap();
    match name {
        // Enough faults to exhaust the pool's IP-lookup retries.
        "startup-ip-disconnect" => {
            for _ in 0..4 {
                mock.fault("/ip", Fault::Disconnect);
            }
        }
        "startup-master-reject" => master().reply = b"LoginRejected".to_vec(),
        "startup-master-disconnect" => master().greeting.clear(),
        "startup-master-invalid-utf8" => master().greeting = vec![255],
        "startup-master-delay" => master().delay_ms = 200,
        "saved-curve-fallback" | "startup-without-curve" => {
            mock.respond("/curve.json", 503, "unavailable")
        }
        "bans-outage" => mock.respond("/bans.json", 503, "unavailable"),
        // The first lookup (during login) succeeds. The second, for the
        // immediate startup sync, times out while no IP has been cached yet.
        "ip-no-cache" => {
            mock.fault("/ip", Fault::Delay(0));
            mock.fault("/ip", Fault::Delay(4000));
        }
        _ => {}
    }
}

/// Runs one injected test from the internal test executable in `dir`.
///
/// Rust test filtering matches substrings. The full path is passed with
/// `--exact`, and the runner must report exactly one test, so a renamed
/// injected test cannot silently pass.
pub async fn run_internal(case: &Case, home: &Path, dir: &Path) -> Result<()> {
    let test = match case.name {
        "reward-vectors" => "kolka::kolka::verifier_tests::reward_vectors",
        "difficulty-vectors" => "kolka::kolka::verifier_tests::difficulty_vectors",
        "sanitizers" => "mining::mining::verifier_tests::sanitizers",
        "seeded-allocator" => "mining::id_allocator::verifier_tests::seeded_sequences",
        "config-defaults-roundtrip" => "cfg::config::verifier_tests::defaults_and_roundtrip",
        "bans-persistence" => "data::data::verifier_tests::bans_persistence",
        _ => anyhow::bail!("Unknown internal case"),
    };
    let binary = std::fs::read_to_string(home.join("work/internal-binary.txt"))?;
    let log_path = dir.join("internal.log");
    let log = std::fs::File::create(&log_path)?;
    let mut child = tokio::process::Command::new(binary.trim())
        .args([test, "--exact", "--nocapture"])
        .current_dir(dir)
        .stdout(log.try_clone()?)
        .stderr(log)
        .kill_on_drop(true)
        .spawn()?;
    let status = match timeout(Duration::from_secs(20), child.wait()).await {
        Ok(status) => status?,
        Err(_) => {
            child.kill().await?;
            anyhow::bail!("Internal test timed out; child killed and reaped");
        }
    };
    let log = std::fs::read_to_string(log_path)?;
    anyhow::ensure!(
        log.contains("running 1 test"),
        "Internal test filter matched no test: {log}"
    );
    anyhow::ensure!(status.success(), "Internal assertion failed: {log}");
    Ok(())
}

/// Runs the scenario named by `case`.
pub async fn run(case: &Case, h: &mut Harness) -> Result<()> {
    match case.name {
        name if is_startup_failure(name) => startup_failure(h, name).await,
        "startup-master-delay" => startup_master_delay(h).await,
        // counters
        // "interval-two-counts" | "interval-five-counts" => interval_counts(case, h).await,
        "interval-two-rewards" | "interval-five-rewards" => interval_rewards(h).await,
        "partial-disconnect" => partial_batch(h, false).await,
        "partial-shutdown" => partial_batch(h, true).await,
        "publication-rejection-boundaries" => publication_rejection_boundaries(h).await,
        "reward-formula-mining" => reward_formula_mining(h).await,
        "chip-id-mismatch" => chip_id_mismatch(h).await,
        // protocol
        "fragmented-frames" => fragmented_frames(h).await,
        "frame-boundaries" => frame_boundaries(h).await,
        "empty-frame" => empty_frame(h).await,
        "field-count-limits" => field_count_limits(h).await,
        "nonce-overflow" => nonce_overflow(h).await,
        "motd-version" => motd_version(h).await,
        "invalid-hashrates" => invalid_hashrates(h).await,
        "estimated-hashrates" => estimated_hashrates(h).await,
        "metadata-sanitization" => metadata(h, Metadata::Sanitized).await,
        "metadata-defaults" => metadata(h, Metadata::Defaults).await,
        "legacy-key" => metadata(h, Metadata::LegacyKey).await,
        "iot-boundaries" => iot_boundaries(h).await,
        "password-boundaries" => password_boundaries(h).await,
        "hash-chain-block-details" => hash_chain_block_details(h).await,
        // kolka
        "reverse-mixed-reuse" => reverse_mixed_reuse(h).await,
        "overlapping-churn" => overlapping_churn(h).await,
        "worker-limit-recovery" => worker_limit_recovery(h).await,
        "esp32-downgrade" => esp32_downgrade(h).await,
        // lifecycle
        "adaptive-mining-average" => adaptive_mining_average(h).await,
        "dashboard-disabled" => dashboard_key(h, false).await,
        "dashboard-key-boundary" => dashboard_key(h, true).await,
        "dashboard-schema" => dashboard_schema(h).await,
        "guessed-port" => guessed_port(h).await,
        "preexisting-ip-ban" => ban(h, Ban::PreexistingIp).await,
        "ban-reconnect" => ban(h, Ban::Reconnect).await,
        "ip-ban-expiry" => ban(h, Ban::Expired).await,
        "localhost-exemption" => ban(h, Ban::LocalhostExempt).await,
        "refreshed-bans" => ban(h, Ban::Refreshed).await,
        "rate-window-reset" => rate_window_reset(h).await,
        // sync
        "pending-rewards-reload" => pending_rewards_reload(h).await,
        "rejected-sync-reply" => rejected_sync_reply(h).await,
        "transport-disconnect-retry" => transport_retry(h, Fault::Disconnect).await,
        "transport-timeout-retry" => transport_retry(h, Fault::Delay(4500)).await,
        "ip-fallback" => ip_fallback(h).await,
        "ip-no-cache" => ip_no_cache(h).await,
        "staging-workers-write-failure" => staging_write_failure(h, "workers_verifier.json").await,
        "staging-rewards-write-failure" => staging_write_failure(h, "rewards_verifier.json").await,
        "shutdown-held-upload" => shutdown_held_upload(h).await,
        // curve
        "invalid-refresh-rejected" => invalid_refresh_rejected(h).await,
        "saved-curve-fallback" => saved_curve_fallback(h).await,
        "bans-outage" => bans_outage(h).await,
        // connections
        "active-job-timeout" => active_job_timeout(h).await,
        _ => anyhow::bail!("Unimplemented scenario {}", case.name),
    }
}

// ---- Shared assertions --------------------------------------------------------

/// Float equality with a 2e-5 relative tolerance (at least 1e-6 absolute).
fn near(actual: f64, expected: f64, label: &str) -> Result<()> {
    anyhow::ensure!(
        actual.is_finite() && (actual - expected).abs() <= 1e-6f64.max(expected.abs() * 2e-5),
        "{label}: {actual} != {expected}"
    );
    Ok(())
}

/// The closed connection of `user` keeps its stats entry while its rw is pending; rw equals the
/// pending balance, an accepted sync uploads it and only then is the entry removed
async fn pending_until_sync(h: &Harness, user: &str) -> Result<()> {
    let s = h
        .wait_state(
            "connection closed, entry kept for its pending reward",
            |s| {
                s["connections"] == 0
                    && s["workers"].as_object().is_some_and(|m| m.is_empty())
                    && s["miner_stats"]
                        .as_object()
                        .is_some_and(|m| m.len() == 1 && m.values().all(|e| e["u"] == user))
            },
        )
        .await?;
    // compared as f32; /data writes them widened to f64, the upload in their short f32 form
    let as_f32 = |v: &Value| v.as_f64().map(|v| v as f32);
    let entry = s["miner_stats"]
        .as_object()
        .unwrap()
        .values()
        .next()
        .unwrap();
    let rw = as_f32(&entry["rw"]);
    anyhow::ensure!(
        rw.is_some_and(|rw| rw > 0.0) && rw == as_f32(&s["balances"][user]),
        "rw of the closed entry must equal the pending balance: {s}"
    );
    let start = h.mock.uploads().len();
    h.mock.status(200);
    let synced = h
        .upload_after(start, |u| {
            u.completed
                && u.status == 200
                && u.parts.get("workers").is_some_and(|p| {
                    p.json.as_object().is_some_and(|m| {
                        m.values().any(|e| e["u"] == user && as_f32(&e["rw"]) == rw)
                    })
                })
        })
        .await;
    // rejected again, so the work of a later miner stays pending
    h.mock.status(503);
    synced?;
    h.empty().await
}

/// Waits for the mining observation of `user` with exactly these counters and
/// returns it. Observations are recorded at the end of each share iteration,
/// so this is a stable point to compare counters and rewards.
async fn observation(h: &Harness, user: &str, accepted: u64, rejected: u64) -> Result<Value> {
    let matches =
        |v: &Value| v["user"] == user && v["accepted"] == accepted && v["rejected"] == rejected;
    let s = h
        .wait_state("completed mining observation", |s| {
            s["verify"]["observations"]
                .as_object()
                .is_some_and(|m| m.values().any(matches))
        })
        .await?;
    Ok(s["verify"]["observations"]
        .as_object()
        .unwrap()
        .values()
        .find(|v| matches(v))
        .unwrap()
        .clone())
}

/// Reads the `PoolLogin` JSON the pool sent to the fake master.
fn master_login(h: &Harness) -> Result<Value> {
    let requests = h.mock.diagnostics();
    let login = requests["master_requests"]
        .as_array()
        .unwrap()
        .iter()
        .find_map(|v| v.as_str().and_then(|s| s.strip_prefix("PoolLogin,")))
        .context("login")?;
    Ok(serde_json::from_str(login)?)
}

// ---- Startup -------------------------------------------------------------------

/// Invalid config, IP lookup, master login or no curve at all must stop startup
/// with a recognizable diagnostic.
async fn startup_failure(h: &mut Harness, name: &str) -> Result<()> {
    let diagnostic = match name {
        "startup-ip-disconnect" | "startup-master-invalid-utf8" => "failed to login",
        "startup-master-reject" => "Unknown error",
        // no greeting at all doesn't start with the server version either
        "startup-master-disconnect" => "Server version mismatch",
        "startup-without-curve" => "failed to load the saved curve",
        "startup-corrupt-rewards" => "failed to load pending rewards",
        // startup-invalid-config, startup-missing-field
        _ => "panicked",
    };
    h.expect_startup_failure(diagnostic).await
}

/// A slow master greeting delays startup but does not break it.
async fn startup_master_delay(h: &Harness) -> Result<()> {
    h.miner("alice", "AVR", "delayed").await?.share().await?;
    Ok(())
}

// ---- counters ------------------------------------------------------------------

// Disabled scenario, kept for reference. Unlike `interval_rewards`, it expects
// the pending counter to rise on every share even when stats are only
// published every N shares.
//
// async fn interval_counts(case: &Case, h: &Harness) -> Result<()> {
//     let interval = if case.name.contains("two") { 2 } else { 5 };
//     let mut m = h.miner("alice", "AVR", "batch").await?;
//     let mut errors = vec![];
//     for i in 1..=interval * 2 + 1 {
//         m.share().await?;
//         observation(h, "alice", i, 0).await?;
//         let s = h.state().await?;
//         for key in ["shares_total", "shares_pending"] {
//             if s["verify"][key] != i {
//                 errors.push(format!("after {i} accepted: {key}={}", s["verify"][key]));
//             }
//         }
//     }
//     anyhow::ensure!(
//         errors.is_empty(),
//         "Reporting interval loses accepted work: {}",
//         errors.join("; ")
//     );
//     Ok(())
// }

/// With stats published only every 2 or 5 shares, every per-share reward
/// still accrues to the balance.
async fn interval_rewards(h: &Harness) -> Result<()> {
    let mut m = h.miner("alice", "AVR", "rewards").await?;
    let mut earned = 0.0;
    for i in 1..=12 {
        m.share().await?;
        earned += observation(h, "alice", i, 0).await?["reward"]
            .as_f64()
            .context("reward")?;
    }
    let s = h.state().await?;
    near(
        s["verify"]["balances"]["alice"].as_f64().unwrap_or(0.0),
        earned,
        "All per-share rewards must accrue between publications",
    )
}

/// Three shares, fewer than the publication interval of 5, must not be lost
/// when the miner disconnects (`partial-disconnect`) or when the pool shuts
/// down (`partial-shutdown`, checked in the final upload). Every share is a
/// block worth 2.0.
async fn partial_batch(h: &mut Harness, shutdown: bool) -> Result<()> {
    let mut m = h.miner("alice", "AVR", "partial").await?;
    for i in 1..=3 {
        m.share().await?;
        observation(h, "alice", i, 0).await?;
    }
    if shutdown {
        let index = h.mock.uploads().len();
        h.mock.status(200);
        h.stop().await?;
        let (_, u) = h.upload_after(index, |u| u.completed).await?;
        anyhow::ensure!(
            u.query["blockIncrease"] == "3" && u.parts["rewards"].json["alice"] == 6.0,
            "Shutdown lost partial batch: {u:?}"
        );
    } else {
        m.close().await?;
        let s = h.state().await?;
        anyhow::ensure!(
            s["verify"]["shares_total"] == 3
                && s["verify"]["shares_pending"] == 3
                && s["verify"]["balances"]["alice"] == 6.0,
            "Disconnected partial batch lost: {}",
            s["verify"]
        );
        pending_until_sync(h, "alice").await?;
    }
    Ok(())
}

/// With a publication interval of 2, rejected shares on both sides of a
/// publication boundary change no totals or balances.
async fn publication_rejection_boundaries(h: &Harness) -> Result<()> {
    let mut m = h.miner("alice", "AVR", "boundaries").await?;
    let mut rejects = 0;
    for i in 1..=6 {
        m.share().await?;
        observation(h, "alice", i, rejects).await?;
        let before = h.state().await?;
        let job = m.job().await?;
        anyhow::ensure!(
            m.answer(&job, false).await? == "BAD,Incorrect result",
            "Wrong rejection"
        );
        rejects += 1;
        observation(h, "alice", i, rejects).await?;
        let after = h.state().await?;
        for key in ["shares_total", "shares_pending", "balances"] {
            anyhow::ensure!(
                before["verify"][key] == after["verify"][key],
                "Rejected share changed {key}"
            );
        }
    }
    Ok(())
}

/// The 11th share's reward matches an independent evaluation of the reward
/// curve (see [`curve_reward`]) at the observed hashrate and the solved job's
/// difficulty, plus 2.0 for a block. The balance must equal earlier block
/// rewards plus that reward. A PC and an ESP32 (half-step worker ID) are checked.
async fn reward_formula_mining(h: &Harness) -> Result<()> {
    let curve = h.mock.shared.curve.lock().unwrap().clone();
    for (index, tier) in ["LOW", "ESP32"].iter().enumerate() {
        let user = format!("formula{index}");
        let mut m = h.miner(&user, tier, "formula").await?;
        // The first ten shares only earn block rewards (reward warmup).
        let mut block_extra = 0.0;
        for _ in 0..10 {
            if m.share().await? == "BLOCK" {
                block_extra += 2.0;
            }
        }
        let job = m.job().await?;
        let reply = m.answer(&job, true).await?;
        ensure_accepted(&reply)?;
        let o = observation(h, &user, 11, 0).await?;
        let hashrate = o["hashrate_calc"].as_f64().context("calculated hashrate")?;
        let worker = o["worker"].as_f64().context("worker ID")?;
        let block_reward = if reply == "BLOCK" { 2.0 } else { 0.0 };
        let expected = curve_reward(&curve, hashrate, job.difficulty, worker)? + block_reward;
        near(
            o["reward"].as_f64().context("reward")?,
            expected,
            "independent mining reward",
        )?;
        near(
            h.state().await?["verify"]["balances"][&user]
                .as_f64()
                .context("balance")?,
            block_extra + expected,
            "reward ledger",
        )?;
        m.close().await?;
        pending_until_sync(h, &user).await?;
    }
    Ok(())
}

/// Reward of one share, from the curve parameters served by the mock.
///
/// The daily reward is a PC/microcontroller step with a slow-device boost, an
/// Arduino bonus and a low-end cutoff, handed over to a logarithmic GPU branch
/// at `pc_gpu_crossover_h`. A share earns the part of a day it represents
/// (`difficulty * 50` expected hashes at that hashrate), reduced by the Kolka
/// drop for every worker before this one. Hashrates below 1 count as 1.
fn curve_reward(curve: &Value, hashrate: f64, difficulty: u64, worker: f64) -> Result<f64> {
    let p = |key: &str| curve[key].as_f64().with_context(|| format!("curve {key}"));
    let h = hashrate.max(1.0);

    let gpu_start = p("gpu_growth_start")? * p("pc_gpu_crossover_h")?;
    let softness = p("gpu_growth_softness")?;
    let gpu = p("gpu_base")?
        * (1.0 + p("gpu_growth")? * (1.0 + (h / gpu_start).powf(softness)).log2() / softness);

    let step = p("pc_base")?
        + (p("mcu_base")? - p("pc_base")?)
            / (1.0 + (h / p("mcu_pc_step_h")?).powf(p("mcu_pc_step_sharpness")?));
    let boost = 1.0 + p("slow_boost_h")? / h;
    let sharpness = p("cutoff_sharpness")?;
    let cutoff = (1.0 + (p("arduino_h")? / h).powf(sharpness)).powf(p("cutoff_slope")? / sharpness);
    let octaves = (h / p("arduino_h")?).log2() / p("arduino_bonus_width")?;
    let bonus = 1.0 + p("arduino_bonus")? / (1.0 + octaves * octaves);
    let pc = step * boost * cutoff * bonus;

    let handover =
        1.0 / (1.0 + (h / p("pc_gpu_crossover_h")?).powf(p("pc_gpu_crossover_sharpness")?));
    let daily = gpu + (pc - gpu) * handover;

    let drop = if h > p("h_ref")? {
        p("drop_high")?
    } else {
        p("drop_low")?
    };
    // the exponent is the whole number of workers before this one
    let previous_workers = (worker - 1.0).trunc();
    let share_seconds = difficulty as f64 * 50.0 / h;
    Ok(daily * share_seconds / 86_400.0 * drop.powf(previous_workers))
}

/// At or below `mcu_pc_step_h`, a share after the warmup earns a regular reward
/// only with the chip ID the miner sent with its first share. A changed or empty
/// one still gets its feedback, but counts as rejected and earns nothing beyond
/// a block. A miner that sent none with its first share is not rejected, but
/// paid by the curve without the microcontroller pay (`mcu_base` = `pc_base`,
/// no Arduino bonus, no slow boost). Above the limit the chip ID doesn't matter.
async fn chip_id_mismatch(h: &mut Harness) -> Result<()> {
    // No loopback hashrate reaches this limit, so every miner counts as a microcontroller.
    h.mock.shared.curve.lock().unwrap()["mcu_pc_step_h"] = json!(1e30);
    h.refresh().await?;
    // alice sends a chip ID with her first share, bob an empty one; both warm up in parallel
    let warmup = |mut m: Miner, chip: &'static str| {
        tokio::spawn(async move {
            for _ in 0..10 {
                chip_share(&mut m, chip).await?;
            }
            Ok::<_, anyhow::Error>(m)
        })
    };
    let alice = warmup(h.miner("alice", "AVR", "chip").await?, "chip-verifier");
    let bob = warmup(h.miner("bob", "AVR", "no-chip").await?, "");
    let (mut alice, mut bob) = (alice.await??, bob.await??);

    let (reward, block) = chip_reward(h, &mut alice, "chip-verifier", 11, 0).await?;
    anyhow::ensure!(
        reward > block,
        "Matching chip ID earned no reward: {reward}"
    );
    let (reward, block) = chip_reward(h, &mut alice, "other-chip", 12, 1).await?;
    near(reward, block, "changed chip ID earned a regular reward")?;
    let (reward, block) = chip_reward(h, &mut alice, "", 13, 2).await?;
    near(reward, block, "empty chip ID earned a regular reward")?;
    // bob never sent a chip ID: no rejection, and the curve without the microcontroller pay
    let job = bob.job().await?;
    let reply = bob
        .answer_fields(job.nonce.to_string(), "1000", "")
        .await?;
    ensure_accepted(&reply)?;
    let o = observation(h, "bob", 11, 0).await?;
    let mut pc_curve = h.mock.shared.curve.lock().unwrap().clone();
    pc_curve["mcu_base"] = pc_curve["pc_base"].clone();
    pc_curve["arduino_bonus"] = json!(0.0);
    pc_curve["slow_boost_h"] = json!(0.0);
    let hashrate = o["hashrate_calc"].as_f64().context("calculated hashrate")?;
    let worker = o["worker"].as_f64().context("worker ID")?;
    let block = if reply == "BLOCK" { 2.0 } else { 0.0 };
    near(
        o["reward"].as_f64().context("reward")?,
        curve_reward(&pc_curve, hashrate, job.difficulty, worker)? + block,
        "reward without a chip ID on the first share",
    )?;

    // Every measured hashrate exceeds this limit, from the very next share on.
    h.mock.shared.curve.lock().unwrap()["mcu_pc_step_h"] = json!(1.0);
    h.refresh().await?;
    let (reward, block) = chip_reward(h, &mut alice, "other-chip", 14, 2).await?;
    anyhow::ensure!(
        reward > block,
        "Chip ID checked above mcu_pc_step_h: {reward}"
    );
    Ok(())
}

/// Solves one job and answers it with `chip` as the chip ID; the share must be accepted.
async fn chip_share(m: &mut Miner, chip: &str) -> Result<String> {
    let job = m.job().await?;
    let reply = m.answer_fields(job.nonce.to_string(), "1000", chip).await?;
    ensure_accepted(&reply)?;
    Ok(reply)
}

/// Mines one share with `chip`, waits for the counters it should leave, and
/// returns its reward and the block reward (2.0 for a block) included in it.
async fn chip_reward(
    h: &Harness,
    m: &mut Miner,
    chip: &str,
    accepted: u64,
    rejected: u64,
) -> Result<(f64, f64)> {
    let reply = chip_share(m, chip).await?;
    let o = observation(h, &m.username, accepted, rejected).await?;
    let block = if reply == "BLOCK" { 2.0 } else { 0.0 };
    Ok((o["reward"].as_f64().context("reward")?, block))
}

// ---- protocol ------------------------------------------------------------------

/// Requests and answers split into tiny TCP writes are reassembled.
async fn fragmented_frames(h: &Harness) -> Result<()> {
    let mut m = h.miner("alice", "AVR", "fragments").await?;
    for chunk in [b"JO".as_slice(), b"B,alice,", b"AVR\r", b"\n"] {
        m.send(chunk).await?;
        tokio::task::yield_now().await;
    }
    let job = m.read_job().await?;
    let answer = format!("{},1000,Verifier,fragments,chip,wallet\r\n", job.nonce);
    for chunk in answer.as_bytes().chunks(3) {
        m.send(chunk).await?;
        tokio::task::yield_now().await;
    }
    ensure_accepted(&m.line().await?)?;
    m.share().await?;
    Ok(())
}

/// Frames of 1023 and 1024 bytes (including the newline) are accepted. A
/// 1025-byte frame closes the connection.
async fn frame_boundaries(h: &Harness) -> Result<()> {
    for (i, size) in [1023usize, 1024, 1025].into_iter().enumerate() {
        let mut m = h.miner("alice", "AVR", &format!("size{i}")).await?;
        // Pad the IoT field so the whole line is exactly `size` bytes.
        let prefix = "JOB,alice,AVR,,";
        let frame = format!("{prefix}{}\n", "x".repeat(size - prefix.len() - 1));
        m.send(frame.as_bytes()).await?;
        if size <= 1024 {
            let job = m.read_job().await?;
            ensure_accepted(&m.answer(&job, true).await?)?;
            m.close().await?;
        } else {
            m.expect_closed(WAIT).await?;
        }
        h.empty().await?;
    }
    Ok(())
}

/// An empty line closes the connection.
async fn empty_frame(h: &Harness) -> Result<()> {
    let mut m = h.miner("alice", "AVR", "empty").await?;
    m.send(b"\r\n").await?;
    m.expect_closed(WAIT).await?;
    h.empty().await
}

/// A job request with 6 fields is accepted. 7 or 9 fields get
/// `BAD,Incorrect data` and a disconnect.
async fn field_count_limits(h: &Harness) -> Result<()> {
    for fields in [6, 7, 9] {
        let mut m = h.miner("alice", "AVR", "fields").await?;
        let frame = format!("JOB,alice,AVR{}\n", ",x".repeat(fields - 3));
        m.send(frame.as_bytes()).await?;
        if fields == 6 {
            let job = m.read_job().await?;
            ensure_accepted(&m.answer(&job, true).await?)?;
            m.close().await?;
        } else {
            anyhow::ensure!(m.line().await? == "BAD,Incorrect data", "field-count limit");
            m.expect_closed(WAIT).await?;
        }
        h.empty().await?;
    }
    Ok(())
}

/// A nonce one above `u64::MAX` is treated as a malformed answer.
async fn nonce_overflow(h: &Harness) -> Result<()> {
    let mut m = h.miner("alice", "AVR", "overflow").await?;
    m.job().await?;
    let reply = m
        .answer_fields("18446744073709551616".into(), "1000", "chip")
        .await?;
    anyhow::ensure!(reply == "BAD,No response to job", "overflow feedback");
    m.expect_closed(WAIT).await?;
    h.empty().await
}

/// MOTD can be repeated, and `DEBG_VERSION` returns the pool's crate version
/// (raw bytes, no newline).
async fn motd_version(h: &Harness) -> Result<()> {
    let mut m = h.miner("alice", "AVR", "version").await?;
    for _ in 0..3 {
        m.send(b"MOTD\n").await?;
        anyhow::ensure!(m.line().await? == "verifier-motd", "MOTD");
    }
    let manifest =
        std::fs::read_to_string(Path::new(env!("CARGO_MANIFEST_DIR")).join("../Cargo.toml"))?;
    let version = manifest
        .lines()
        .find_map(|l| l.strip_prefix("version = \""))
        .context("package version")?
        .trim_end_matches('"');
    m.send(b"DEBG_VERSION\n").await?;
    anyhow::ensure!(
        m.bytes(version.len()).await? == version.as_bytes(),
        "Version bytes"
    );
    m.share().await?;
    Ok(())
}

/// Zero, negative, NaN and infinite hashrates get `BAD,Invalid data`, do not
/// change difficulty, and leave the connection usable. All five values are
/// checked before failing, to report every problem at once.
async fn invalid_hashrates(h: &Harness) -> Result<()> {
    let mut errors = vec![];
    for (i, rate) in ["0", "-1", "NaN", "inf", "-inf"].iter().enumerate() {
        let user = format!("invalid{i}");
        let mut m = h.miner(&user, "AVR", "hashrate").await?;
        m.share().await?;
        let job = m.job().await?;
        let before = job.difficulty;
        let reply = m
            .answer_fields(job.nonce.to_string(), rate, "chip-verifier")
            .await?;
        if reply != "BAD,Invalid data" {
            errors.push(format!("{rate}: {reply}"));
        }
        let job = m.job().await?;
        if job.difficulty != before {
            errors.push(format!(
                "{rate} changed difficulty from {before} to {}",
                job.difficulty
            ));
        }
        ensure_accepted(&m.answer(&job, true).await?)?;
        m.close().await?;
        h.empty().await?;
    }
    anyhow::ensure!(
        errors.is_empty(),
        "Invalid-rate handling: {}",
        errors.join("; ")
    );
    Ok(())
}

/// When the hashrate is missing or not a number, the pool uses its own
/// positive estimate.
async fn estimated_hashrates(h: &Harness) -> Result<()> {
    for (i, rate) in [None, Some("not-a-number")].iter().enumerate() {
        let user = format!("estimate{i}");
        let mut m = h.miner(&user, "AVR", "estimate").await?;
        let job = m.job().await?;
        sleep(Duration::from_millis(5)).await;
        let answer = match rate {
            None => format!("{}\n", job.nonce),
            Some(r) => format!("{},{r},Verifier,estimate,chip,wallet\n", job.nonce),
        };
        m.send(answer.as_bytes()).await?;
        ensure_accepted(&m.line().await?)?;
        let o = observation(h, &user, 1, 0).await?;
        let calculated = o["hashrate_calc"]
            .as_f64()
            .context("finite estimated rate")?;
        anyhow::ensure!(calculated > 0.0, "positive estimate");
        near(
            o["hashrate"].as_f64().context("rate")?,
            calculated,
            "estimated rate",
        )?;
        m.close().await?;
        h.empty().await?;
    }
    Ok(())
}

enum Metadata {
    /// Disallowed characters are stripped from software and rig names.
    Sanitized,
    /// Missing fields get placeholder values.
    Defaults,
    /// `rig:key` is split into the rig name and a base64-encoded key.
    LegacyKey,
}

/// How miner-supplied metadata in a share answer is stored in the stats.
async fn metadata(h: &Harness, variant: Metadata) -> Result<()> {
    let mut m = h.miner("alice", "AVR", "metadata").await?;
    let job = m.job().await?;
    let payload = match variant {
        Metadata::Defaults => format!("{},1000,!!!,!!!\n", job.nonce),
        Metadata::LegacyKey => format!("{},1000,Verifier,rig:legacy,chip,wallet\n", job.nonce),
        Metadata::Sanitized => {
            format!("{},1000,Mi_n!eré.(x)-,ri_g!é.(x)-,chip,wallet\n", job.nonce)
        }
    };
    m.send(payload.as_bytes()).await?;
    ensure_accepted(&m.line().await?)?;
    observation(h, "alice", 1, 0).await?;
    let s = h.state().await?;
    let stats = s["miner_stats"]
        .as_object()
        .unwrap()
        .values()
        .next()
        .unwrap();
    match variant {
        Metadata::Defaults => anyhow::ensure!(
            stats["sft"] == "Unknown miner" && stats["id"] == "None" && stats["wd"] == "None",
            "defaults: {stats}"
        ),
        Metadata::LegacyKey => {
            anyhow::ensure!(
                stats["id"] == "rig" && stats["pw"] == "",
                "legacy key on the dashboard: {stats}"
            );
            let uploaded = uploaded_stat(h, "rig", "bGVnYWN5").await?; // base64("legacy")
            anyhow::ensure!(uploaded["id"] == "rig", "legacy key upload: {uploaded}");
        }
        Metadata::Sanitized => anyhow::ensure!(
            stats["sft"] == "Miner.(x)-" && stats["id"] == "rig.(x)-",
            "sanitization: {stats}"
        ),
    }
    Ok(())
}

/// The IoT field is sanitized, and kept up to 48 characters. At 49 characters
/// it is replaced with an error marker.
async fn iot_boundaries(h: &Harness) -> Result<()> {
    let cases = [
        ("T:21@a_!é".to_owned(), "T:21@a".to_owned()),
        ("x".repeat(48), "x".repeat(48)),
        ("x".repeat(49), "Error:data too long".to_owned()),
    ];
    for (i, (text, expected)) in cases.iter().enumerate() {
        let mut m = h.miner(&format!("iot{i}"), "AVR", "iot").await?;
        m.send(format!("JOB,iot{i},AVR,key,{text}\n").as_bytes())
            .await?;
        let job = m.read_job().await?;
        ensure_accepted(&m.answer(&job, true).await?)?;
        let s = h
            .wait_state("IoT stats", |s| stat(s, "iot").is_some())
            .await?;
        anyhow::ensure!(
            stat(&s, "iot").unwrap()["it"] == expected.as_str(),
            "IoT boundary {i}"
        );
        m.close().await?;
        h.empty().await?;
    }
    Ok(())
}

/// Passwords and legacy `rig:key` keys are accepted up to 96 bytes and stored
/// base64-encoded. At 97 bytes they are rejected with `BAD,Password too long`.
async fn password_boundaries(h: &Harness) -> Result<()> {
    // Password in the job request.
    for size in [96, 97] {
        let mut m = h.miner("alice", "AVR", "password").await?;
        m.send(format!("JOB,alice,AVR,{}\n", "a".repeat(size)).as_bytes())
            .await?;
        if size == 96 {
            let job = m.read_job().await?;
            ensure_accepted(&m.answer(&job, true).await?)?;
            let s = h
                .wait_state("password encoded", |s| stat(s, "password").is_some())
                .await?;
            anyhow::ensure!(
                stat(&s, "password").unwrap()["pw"] == "",
                "password on the dashboard"
            );
            uploaded_stat(h, "password", &"YWFh".repeat(32)).await?; // base64("aaa") x 32
            m.close().await?;
        } else {
            // Over-long passwords get an explicit rejection before the disconnect.
            let line = m.line().await?;
            anyhow::ensure!(
                line == "BAD,Password too long",
                "password rejection: {line:?}"
            );
            m.expect_closed(WAIT).await?;
        }
        h.empty().await?;
    }

    // The legacy `rig:key` key has the same limit. It is only checked when
    // stats are published, which happens after the share feedback was sent.
    for size in [96, 97] {
        let rig = format!("rig:{}", "b".repeat(size));
        let mut m = h.miner("alice", "AVR", &rig).await?;
        let job = m.job().await?;
        ensure_accepted(&m.answer(&job, true).await?)?;
        if size == 96 {
            // `stat` finds the entry by its published rig id, the part before ':'.
            let s = h
                .wait_state("legacy key encoded", |s| stat(s, "rig").is_some())
                .await?;
            anyhow::ensure!(
                stat(&s, "rig").unwrap()["pw"] == "",
                "legacy key on the dashboard"
            );
            uploaded_stat(h, "rig", &"YmJi".repeat(32)).await?; // base64("bbb") x 32
            m.close().await?;
        } else {
            let line = m.line().await?;
            anyhow::ensure!(
                line == "BAD,Password too long",
                "legacy key rejection: {line:?}"
            );
            m.expect_closed(WAIT).await?;
        }
        h.empty().await?;
    }
    Ok(())
}

/// Waits for a sync upload whose workers file has the stats entry of `rig` with
/// mining key `pw`; the master server still gets the keys `/data` blanks
async fn uploaded_stat(h: &Harness, rig: &str, pw: &str) -> Result<Value> {
    let find = |u: &Upload| -> Option<Value> {
        u.parts
            .get("workers")?
            .json
            .as_object()?
            .values()
            .find(|v| v["id"] == rig && v["pw"] == pw)
            .cloned()
    };
    let (_, upload) = h
        .upload_after(0, |u| find(u).is_some())
        .await
        .with_context(|| format!("mining key of {rig} in a sync upload"))?;
    Ok(find(&upload).unwrap())
}

/// The first job builds on the configured initial hash, and the job after a
/// found block builds on the found hash.
async fn hash_chain_block_details(h: &Harness) -> Result<()> {
    let mut m = h.miner("alice", "AVR", "chain").await?;
    let job = m.job().await?;
    anyhow::ensure!(
        job.previous == "05b7406b3909071b2d85b2d2958ad07a0d52bd12",
        "Initial block hash"
    );
    anyhow::ensure!(m.answer(&job, true).await? == "BLOCK", "forced block");
    observation(h, "alice", 1, 0).await?;
    let next = m.job().await?;
    anyhow::ensure!(next.previous == job.hash, "hash chain did not advance");
    ensure_accepted(&m.answer(&next, true).await?)?;
    Ok(())
}

// ---- kolka ---------------------------------------------------------------------

/// The reverse of `suites::mixed_reuse`: a PC moves down into a slot released
/// by an ESP, and IDs restart cleanly afterwards.
async fn reverse_mixed_reuse(h: &Harness) -> Result<()> {
    let mut esp = h.miner("alice", "ESP32", "esp").await?;
    let mut pc = h.miner("alice", "LOW", "pc").await?;
    esp.share().await?;
    pc.share().await?;
    esp.close().await?;
    h.wait_state("ESP released", |s| s["connections"] == 1)
        .await?;
    pc.share().await?;
    h.wait_state("PC takes ESP slot", |s| {
        stat(s, "pc").is_some_and(|v| v["c"] == 0.5)
            && s["workers"]["alice"]["active_half_steps"] == 2
    })
    .await?;
    pc.close().await?;
    h.empty().await?;
    let mut fresh = h.miner("alice", "LOW", "new").await?;
    fresh.share().await?;
    h.wait_state("fresh PC ID", |s| {
        stat(s, "new").is_some_and(|v| v["c"] == 1.0)
    })
    .await?;
    Ok(())
}

/// 32 overlapping ESP/PC miners connect, share and disconnect (mixing resets
/// and closes) concurrently. All state must be cleaned up afterwards.
async fn overlapping_churn(h: &Harness) -> Result<()> {
    let mut tasks = tokio::task::JoinSet::new();
    for i in 0..32 {
        let tier = if i % 2 == 0 { "ESP32" } else { "AVR" };
        let mut m = h.miner("alice", tier, &format!("churn{i}")).await?;
        tasks.spawn(async move {
            m.share().await?;
            if i % 3 == 0 {
                m.reset()?;
            } else {
                m.close().await?;
            }
            Ok::<(), anyhow::Error>(())
        });
    }
    while let Some(result) = tasks.join_next().await {
        result??;
    }
    h.empty().await
}

/// A miner rejected for the worker limit can mine on the same connection once
/// another worker leaves.
async fn worker_limit_recovery(h: &Harness) -> Result<()> {
    let mut first = h.miner("alice", "AVR", "first").await?;
    first.share().await?;
    let mut second = h.miner("alice", "AVR", "second").await?;
    let job = second.job().await?;
    anyhow::ensure!(
        second.answer(&job, true).await? == "BAD,Too many workers",
        "limit not applied"
    );
    first.close().await?;
    h.wait_state("one worker", |s| s["connections"] == 1)
        .await?;
    second.share().await?;
    observation(h, "alice", 1, 1).await?;
    Ok(())
}

/// An ESP32 claim counts as half a worker only while the measured hashrate stays
/// at or below the curve's `mcu_pc_step_h`. After the ten warmup shares, a faster
/// miner moves to a full worker slot, and its disconnect releases the full weight.
async fn esp32_downgrade(h: &mut Harness) -> Result<()> {
    // No loopback hashrate reaches this limit, so the claim holds through the warmup.
    h.mock.shared.curve.lock().unwrap()["mcu_pc_step_h"] = json!(1e30);
    h.refresh().await?;
    let mut m = h.miner("alice", "ESP32", "esp").await?;
    for i in 1..=11 {
        m.share().await?;
        observation(h, "alice", i, 0).await?;
    }
    h.wait_state("ESP32 half slot below the limit", |s| {
        stat(s, "esp").is_some_and(|m| m["c"] == 0.5)
            && s["workers"]["alice"]["active_half_steps"] == 1
    })
    .await?;

    // Every measured hashrate exceeds this limit, from the very next share on.
    h.mock.shared.curve.lock().unwrap()["mcu_pc_step_h"] = json!(1.0);
    h.refresh().await?;
    m.share().await?;
    let o = observation(h, "alice", 12, 0).await?;
    anyhow::ensure!(o["worker"] == 1.0, "ESP32 not moved to a full slot: {o}");
    h.wait_state("full worker weight", |s| {
        stat(s, "esp").is_some_and(|m| m["c"] == 1.0)
            && s["workers"]["alice"]["active_half_steps"] == 2
    })
    .await?;
    m.close().await?;
    h.empty().await
}

// ---- lifecycle -----------------------------------------------------------------

/// Real adaptive difficulty over 55 shares on a LOW tier:
/// * the first five jobs keep the tier difficulty (11);
/// * afterwards the adaptive floor of 5000 applies;
/// * the nonce and share time of each accepted share enter exponential
///   averages (the first share seeds them, later ones weigh 0.2);
/// * the calculated hashrate is the ratio of the two averages.
async fn adaptive_mining_average(h: &Harness) -> Result<()> {
    let expected_sharetime = h.mock.shared.curve.lock().unwrap()["expected_sharetime"]
        .as_f64()
        .context("curve expected_sharetime")?;
    let mut m = h.miner("alice", "LOW", "adaptive").await?;
    // Independent model of the averages.
    let (mut expected_hashes, mut expected_time) = (0.0, 0.0);
    // every first job has difficulty 5; later ones follow the last hashrate
    let mut expected_difficulty = 5;
    for i in 1..=55 {
        let job = m.job().await?;
        anyhow::ensure!(
            job.difficulty == expected_difficulty,
            "share {i}: difficulty {} instead of {expected_difficulty}",
            job.difficulty
        );
        ensure_accepted(&m.answer(&job, true).await?)?;
        let o = observation(h, "alice", i, 0).await?;
        let hashrate = o["hashrate"].as_f64().context("observed hashrate")?;
        expected_difficulty = ((hashrate * expected_sharetime / 50.0).round() as u64).max(1);
        let weight = if i == 1 { 1.0 } else { 0.2 };
        expected_hashes +=
            (o["nonce"].as_f64().context("observed nonce")? - expected_hashes) * weight;
        expected_time +=
            (o["share_time"].as_f64().context("observed share time")? - expected_time) * weight;
        near(
            o["avg_hashes"].as_f64().context("hash average")?,
            expected_hashes,
            "hash average",
        )?;
        near(
            o["avg_share_time"].as_f64().context("share-time average")?,
            expected_time,
            "share-time average",
        )?;
        near(
            o["hashrate_calc"].as_f64().context("calculated hashrate")?,
            expected_hashes / expected_time,
            "averaged hashrate",
        )?;
    }
    Ok(())
}

/// A 20-character key disables `/data` entirely, while a 21-character key
/// works. A wrong key of the same length is always rejected.
async fn dashboard_key(h: &Harness, enabled: bool) -> Result<()> {
    let correct = h
        .client
        .get(format!("{}/data", h.dashboard))
        .query(&[("key", h.key.as_str())])
        .send()
        .await?;
    let expected = if enabled { 200 } else { 404 };
    anyhow::ensure!(correct.status() == expected, "key length boundary");
    let wrong = "y".repeat(h.key.len());
    let response = h
        .client
        .get(format!("{}/data", h.dashboard))
        .query(&[("key", wrong)])
        .send()
        .await?;
    anyhow::ensure!(response.status() == 404, "same-length invalid key accepted");
    Ok(())
}

/// Published miner stats have the expected field types and values. Every
/// first job has difficulty 5.
async fn dashboard_schema(h: &Harness) -> Result<()> {
    let mut m = h.miner("alice", "AVR", "schema").await?;
    let job = m.job().await?;
    // a fixed reported hashrate, the published value is the reported one
    let feedback = m
        .answer_fields(job.nonce.to_string(), "1000", "chip-verifier")
        .await?;
    ensure_accepted(&feedback)?;
    let s = h
        .wait_state("schema published", |s| stat(s, "schema").is_some())
        .await?;
    let v = stat(&s, "schema").unwrap();
    for key in ["u", "sft", "id", "wd", "k", "pw", "it", "ip"] {
        anyhow::ensure!(v[key].is_string(), "{key} string: {v}");
    }
    for key in ["h", "s", "a", "r", "d", "ls", "pg", "rw", "c"] {
        anyhow::ensure!(
            v[key].as_f64().is_some_and(f64::is_finite),
            "{key} finite number: {v}"
        );
    }
    anyhow::ensure!(
        v["h"] == 1000.0
            && v["a"] == 1
            && v["r"] == 0
            && v["d"] == 5
            && v["c"] == 1.0
            && v["ip"] == "127.0.0.1",
        "schema values: {v}"
    );
    Ok(())
}

/// With `guessPort`, the pool picks a port in 1000..9999, serves miners on it,
/// and reports it in the master login.
async fn guessed_port(h: &Harness) -> Result<()> {
    anyhow::ensure!((1000..9999).contains(&h.port), "Guessed port range");
    h.miner("alice", "AVR", "port").await?.share().await?;
    let login = master_login(h)?;
    anyhow::ensure!(login["port"] == h.port, "Guessed port differs from login");
    Ok(())
}

enum Ban {
    /// `config/bans.json` already bans 127.0.0.2, so any user from it is refused.
    PreexistingIp,
    /// After a username ban, the saved IP ban also refuses a different user.
    Reconnect,
    /// A ban refresh drops the saved IP bans, so an unbanned user's IP is free again.
    Expired,
    /// A banned username from 127.0.0.1 is still accepted.
    LocalhostExempt,
    /// A ban added by a reward/ban refresh is persisted and enforced.
    Refreshed,
}

/// Ban enforcement and persistence.
async fn ban(h: &mut Harness, variant: Ban) -> Result<()> {
    let user = match variant {
        Ban::Refreshed => "fresh-ban",
        Ban::PreexistingIp => "alice",
        Ban::Reconnect | Ban::Expired | Ban::LocalhostExempt => "banned-verifier-user",
    };
    if let Ban::Refreshed = variant {
        h.miner("before", "AVR", "before").await?.share().await?;
        *h.mock.shared.bans.lock().unwrap() = json!(["fresh-ban"]);
        h.refresh().await?;
        let persisted: Value =
            serde_json::from_slice(&std::fs::read(h.dir.join("config/bans.json"))?)?;
        anyhow::ensure!(
            persisted["bannedUsernames"]
                .as_array()
                .unwrap()
                .contains(&json!("fresh-ban")),
            "Refreshed ban was not persisted"
        );
    }
    if let Ban::LocalhostExempt = variant {
        h.miner(user, "AVR", "local").await?.share().await?;
        return Ok(());
    }

    let mut m = h.miner_from(user, "AVR", "ban", Some("127.0.0.2")).await?;
    m.send(format!("JOB,{user},AVR\n").as_bytes()).await?;
    anyhow::ensure!(
        m.line().await? == "BAD,User banned",
        "Banned identity accepted"
    );
    m.expect_closed(WAIT).await?;
    if let Ban::Reconnect = variant {
        let mut m = h
            .miner_from("different-user", "AVR", "again", Some("127.0.0.2"))
            .await?;
        m.send(b"JOB,different-user,AVR\n").await?;
        anyhow::ensure!(
            m.line().await? == "BAD,User banned",
            "Saved IP ban not enforced"
        );
        m.expect_closed(WAIT).await?;
    }
    if let Ban::Expired = variant {
        // the master lifts the username ban; the refresh drops the IP ban that followed from it
        *h.mock.shared.bans.lock().unwrap() = json!([]);
        h.refresh().await?;
        let persisted: Value =
            serde_json::from_slice(&std::fs::read(h.dir.join("config/bans.json"))?)?;
        anyhow::ensure!(
            persisted["bannedIPs"] == json!([]),
            "IP ban survived the refresh: {persisted}"
        );
        h.miner_from("different-user", "AVR", "again", Some("127.0.0.2"))
            .await?
            .share()
            .await?;
    }
    Ok(())
}

/// The real 61-second rate window expires, and shares are accepted again (slow).
async fn rate_window_reset(h: &Harness) -> Result<()> {
    let mut m = h.miner("alice", "AVR", "window").await?;
    m.share().await?;
    crate::suites::fill_rate_window(&mut m).await?;
    let job = m.job().await?;
    anyhow::ensure!(
        m.answer(&job, true).await? == "BAD,Too low difficulty",
        "Initial limit"
    );
    sleep(Duration::from_secs(61)).await;
    let job = m.job().await?;
    let reply = m.answer(&job, true).await?;
    anyhow::ensure!(
        is_accepted(&reply),
        "First share after expired rate window was rejected: {reply}"
    );
    m.share().await?;
    Ok(())
}

// ---- sync ----------------------------------------------------------------------

/// Rewards a failed final sync left in `rewards_<pool>.json` are pending again
/// after a restart: the startup upload carries them, and a successful sync
/// acknowledges them exactly once.
async fn pending_rewards_reload(h: &Harness) -> Result<()> {
    let expected: Value = serde_json::from_str(PENDING_REWARDS)?;
    // Upload 0 is the startup sync, answered with the default 503.
    let (_, startup) = h.upload_after(0, |u| u.completed).await?;
    anyhow::ensure!(
        startup.parts["rewards"].json == expected && startup.query["blockIncrease"] == "0",
        "Startup upload without the saved rewards: {startup:?}"
    );
    let state = h.state().await?;
    anyhow::ensure!(
        state["verify"]["balances"] == expected,
        "Saved rewards not pending: {}",
        state["verify"]["balances"]
    );

    let index = h.mock.uploads().len();
    h.mock.status(200);
    let (index, upload) = h
        .upload_after(index, |u| u.completed && u.status == 200)
        .await?;
    anyhow::ensure!(
        upload.parts["rewards"].json == expected,
        "Saved rewards changed before acknowledgement: {}",
        upload.parts["rewards"].json
    );
    h.wait_state("saved rewards acknowledged", |s| {
        s["verify"]["balances"].as_object().unwrap().is_empty()
    })
    .await?;
    let (_, next) = h.upload_after(index + 1, |u| u.completed).await?;
    anyhow::ensure!(
        next.parts["rewards"].json.as_object().unwrap().is_empty(),
        "Saved rewards uploaded again: {}",
        next.parts["rewards"].json
    );
    Ok(())
}

/// The master answers a rejected sync with HTTP 200 and `success: false`; a
/// body that isn't JSON doesn't acknowledge anything either. Both keep all
/// pending work for the next upload, only `success: true` clears it.
async fn rejected_sync_reply(h: &Harness) -> Result<()> {
    let mut m = h.miner("alice", "AVR", "rejected-reply").await?;
    m.share().await?;
    observation(h, "alice", 1, 0).await?;
    // Every upload after this one is built after the share.
    let (index, _) = h
        .upload_after(1, |u| {
            u.completed && u.query.get("blockIncrease").map(String::as_str) == Some("1")
        })
        .await?;
    let before = h.state().await?["verify"].clone();
    h.mock.respond(
        "/pool_sync/",
        200,
        json!({ "success": false, "message": "rejected" }).to_string(),
    );
    h.mock
        .respond("/pool_sync/", 200, "<html>maintenance</html>");

    // The sync loop is sequential, so each upload starts after the previous
    // reply was handled.
    let mut cursor = index + 1;
    for reply in ["success: false", "non-JSON body"] {
        let (rejected, _) = h
            .upload_after(cursor, |u| u.completed && u.status == 200)
            .await?;
        let (next, upload) = h.upload_after(rejected + 1, |_| true).await?;
        anyhow::ensure!(
            upload.query["blockIncrease"] == "1"
                && upload.parts["rewards"].json == before["balances"],
            "200 with {reply} acknowledged work: {upload:?}"
        );
        cursor = next;
    }
    let after = h.state().await?;
    for key in ["shares_total", "shares_pending", "balances"] {
        anyhow::ensure!(
            before[key] == after["verify"][key],
            "Rejected sync reply changed {key}"
        );
    }
    anyhow::ensure!(
        h.dir.join("sync/rewards_verifier.json").exists(),
        "Rejected sync reply removed the staged rewards"
    );

    h.mock.status(200);
    h.wait_state("accepted sync acknowledged", |s| {
        s["verify"]["shares_pending"] == 0
            && s["verify"]["balances"].as_object().unwrap().is_empty()
    })
    .await?;
    Ok(())
}

/// A dropped or timed-out sync connection keeps all pending state. The next
/// successful attempt uploads it and clears it.
async fn transport_retry(h: &Harness, fault: Fault) -> Result<()> {
    let mut m = h.miner("alice", "AVR", "network").await?;
    m.share().await?;
    observation(h, "alice", 1, 0).await?;
    let before = h.state().await?["verify"].clone();
    let index = h.mock.uploads().len();
    h.mock.fault("/pool_sync/", fault);
    h.wait_log("Error while syncing:").await?;
    let after = h.state().await?;
    for key in ["shares_total", "shares_pending", "balances"] {
        anyhow::ensure!(
            before[key] == after["verify"][key],
            "Transport failure lost {key}"
        );
    }
    h.mock.status(200);
    let (_, u) = h
        .upload_after(index, |u| u.completed && u.status == 200)
        .await?;
    anyhow::ensure!(
        u.query["blockIncrease"] == "1" && u.parts["rewards"].json["alice"] == 2.0,
        "retry lost work: {u:?}"
    );
    h.wait_state("retry acknowledged", |s| {
        s["verify"]["shares_pending"] == 0
            && s["verify"]["balances"].as_object().unwrap().is_empty()
    })
    .await?;
    Ok(())
}

/// When the IP lookup times out, sync falls back to the last known IP.
async fn ip_fallback(h: &Harness) -> Result<()> {
    let index = h.mock.uploads().len();
    h.mock.fault("/ip", Fault::Delay(4000));
    h.wait_log("Falling back to last ip collected").await?;
    let (_, u) = h.upload_after(index, |u| u.completed).await?;
    anyhow::ensure!(u.query["host"] == "127.0.0.1", "Cached IP lost");
    Ok(())
}

/// When the IP lookup fails before any IP is cached, no upload carries an
/// invalid host (faults are queued in [`configure_mock`]).
async fn ip_no_cache(h: &Harness) -> Result<()> {
    h.wait_log("Failed to get pool ip").await?;
    anyhow::ensure!(
        !h.mock.shared.fault_log.lock().unwrap().is_empty(),
        "No IP fault injected"
    );
    let uploads = h.mock.uploads();
    anyhow::ensure!(
        uploads.iter().all(|u| u.query["host"] == "127.0.0.1"),
        "Invalid IP uploaded"
    );
    Ok(())
}

/// If a staging file cannot be written (a directory is in the way), sync
/// fails without losing pending work. After the obstruction is removed, a
/// retry succeeds.
async fn staging_write_failure(h: &Harness, file: &str) -> Result<()> {
    let mut m = h.miner("alice", "AVR", "disk").await?;
    m.share().await?;
    observation(h, "alice", 1, 0).await?;
    let path = h.dir.join("sync").join(file);
    if path.is_file() {
        std::fs::remove_file(&path)?;
    }
    std::fs::create_dir(&path)?;
    // Observe a real failed sync. The obstruction is removed before the result
    // is checked, so cleanup happens even if the assertion fails.
    let result = async {
        h.wait_log("Sync failed:").await?;
        let s = h.state().await?;
        anyhow::ensure!(
            s["verify"]["shares_pending"] == 1,
            "Staging failure lost pending share"
        );
        Ok::<(), anyhow::Error>(())
    }
    .await;
    std::fs::remove_dir(&path)?;
    result?;
    let index = h.mock.uploads().len();
    h.mock.status(200);
    h.upload_after(index, |u| u.completed && u.status == 200)
        .await?;
    h.wait_state("disk retry clears", |s| s["verify"]["shares_pending"] == 0)
        .await?;
    Ok(())
}

/// A shutdown during a held upload aborts it and still sends a final snapshot
/// with all pending work, including the share accepted during the upload.
async fn shutdown_held_upload(h: &mut Harness) -> Result<()> {
    let mut m = h.miner("alice", "AVR", "shutdown-held").await?;
    m.share().await?;
    observation(h, "alice", 1, 0).await?;
    h.mock.hold(true);
    let start = h.mock.uploads().len();
    let (index, _) = h.upload_after(start, |u| !u.completed).await?;
    m.share().await?;
    observation(h, "alice", 2, 0).await?;
    h.mock.status(200);
    h.request_shutdown().await?;
    // The aborted request must release the sync lock so a final snapshot is attempted.
    let (last, _) = h.upload_after(index + 1, |u| !u.completed).await?;
    h.mock.hold(false);
    h.mock.shared.gate.add_permits(100);
    h.wait_stopped().await?;
    m.expect_closed(WAIT).await?;
    let uploads = h.mock.uploads();
    let final_upload = &uploads[last];
    anyhow::ensure!(
        final_upload.query["blockIncrease"] == "2"
            && final_upload.parts["rewards"].json["alice"] == 4.0,
        "Final upload lost pending work: {final_upload:?}"
    );
    Ok(())
}

// ---- curve ---------------------------------------------------------------------

/// Every rejected curve leaves the one in use (every share a block) and the saved
/// `config/curve.json` untouched, and the error names what failed. A valid curve
/// afterwards is applied and saved. All variants are checked before failing.
async fn invalid_refresh_rejected(h: &mut Harness) -> Result<()> {
    let path = h.dir.join("config/curve.json");
    let saved = std::fs::read(&path)?;
    // applying any of these would end the blocks
    let valid = crate::mock::curve(false);
    let with = |key: &str, value: Value| {
        let mut curve = valid.clone();
        curve[key] = value;
        curve.to_string()
    };
    let mut without_h_ref = valid.clone();
    without_h_ref.as_object_mut().unwrap().remove("h_ref");
    let positive = "expected_sharetime and block_probability must be positive";
    let mut variants = vec![
        (503, "<html>Service Unavailable</html>".to_owned(), "expected value".to_owned()),
        (200, "{".to_owned(), "EOF while parsing".to_owned()),
        (200, without_h_ref.to_string(), "missing field `h_ref`".to_owned()),
        (200, with("expected_sharetime", json!(256)), "expected u8".to_owned()),
        (200, with("expected_sharetime", json!(0)), positive.to_owned()),
        (200, with("block_probability", json!(0)), positive.to_owned()),
    ];
    for divisor in [
        "mcu_pc_step_h",
        "arduino_h",
        "cutoff_sharpness",
        "arduino_bonus_width",
        "pc_gpu_crossover_h",
        "gpu_growth_start",
        "gpu_growth_softness",
    ] {
        for value in [0.0, -1.0] {
            variants.push((
                200,
                with(divisor, json!(value)),
                format!("curve: {divisor} must be positive"),
            ));
        }
    }

    let mut m = h.miner("alice", "AVR", "curve").await?;
    let mut errors = vec![];
    for (status, body, expected) in variants {
        h.mock.respond("/curve.json", status, body);
        match h.refresh_rejected().await {
            Ok(error) if !error.contains(&expected) => {
                errors.push(format!("expected {expected:?}, got {error:?}"))
            }
            Ok(_) => {}
            Err(err) => errors.push(format!("{expected}: {err}")),
        }
        let reply = m.share().await?;
        if reply != "BLOCK" {
            errors.push(format!("{expected}: curve applied, share got {reply}"));
        }
        if std::fs::read(&path)? != saved {
            errors.push(format!("{expected}: config/curve.json overwritten"));
        }
    }
    anyhow::ensure!(errors.is_empty(), "Curve validation: {}", errors.join("; "));

    *h.mock.shared.curve.lock().unwrap() = valid.clone();
    h.refresh().await?;
    let reply = m.share().await?;
    anyhow::ensure!(reply == "GOOD", "Valid curve not applied: {reply}");
    let saved: Value = serde_json::from_slice(&std::fs::read(&path)?)?;
    anyhow::ensure!(saved == valid, "Valid curve not saved");
    Ok(())
}

/// The master's curve is unavailable at startup, so the pool starts with the saved
/// `config/curve.json` (every share a block) and keeps that file. The next refresh
/// applies and saves the master's curve.
async fn saved_curve_fallback(h: &mut Harness) -> Result<()> {
    h.wait_log("using the saved curve").await?;
    let path = h.dir.join("config/curve.json");
    let mut m = h.miner("alice", "AVR", "saved").await?;
    let reply = m.share().await?;
    anyhow::ensure!(reply == "BLOCK", "Saved curve not in use: {reply}");
    let saved: Value = serde_json::from_slice(&std::fs::read(&path)?)?;
    anyhow::ensure!(saved == crate::mock::curve(true), "Saved curve overwritten");

    h.refresh().await?;
    let reply = m.share().await?;
    anyhow::ensure!(reply == "GOOD", "Master curve not applied: {reply}");
    let saved: Value = serde_json::from_slice(&std::fs::read(&path)?)?;
    anyhow::ensure!(saved == crate::mock::curve(false), "Master curve not saved");
    Ok(())
}

/// The bans list is unavailable at startup and on a later refresh. The pool still
/// starts, and the refreshed curve applies (every share a block afterwards).
async fn bans_outage(h: &mut Harness) -> Result<()> {
    let failures = |h: &Harness| -> Result<usize> {
        Ok(std::fs::read_to_string(h.dir.join("pool.log"))?
            .matches("Failed to sync bans")
            .count())
    };
    h.wait_log("Failed to sync bans").await?;
    let mut m = h.miner("alice", "AVR", "bans-outage").await?;
    let reply = m.share().await?;
    anyhow::ensure!(reply == "GOOD", "Unexpected feedback: {reply}");

    h.mock.shared.curve.lock().unwrap()["block_probability"] = json!(1);
    h.mock.respond("/bans.json", 503, "unavailable");
    h.refresh().await?;
    anyhow::ensure!(failures(h)? == 2, "Refresh didn't hit the bans outage");
    let reply = m.share().await?;
    anyhow::ensure!(reply == "BLOCK", "Curve not applied with the bans outage: {reply}");
    Ok(())
}

// ---- connections ---------------------------------------------------------------

/// An unanswered job hits the real 90-second deadline and is disconnected (slow).
async fn active_job_timeout(h: &Harness) -> Result<()> {
    let mut m = h.miner("alice", "AVR", "job-timeout").await?;
    m.job().await?;
    let start = tokio::time::Instant::now();
    m.expect_closed(Duration::from_secs(100)).await?;
    anyhow::ensure!(
        start.elapsed() >= Duration::from_secs(85),
        "Job timeout early"
    );
    h.empty().await
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Every registered scenario is unique and appears in `coverage.json`, and
    /// every inventory entry names a registered scenario.
    #[test]
    fn registry_and_inventory_are_consistent() {
        let mut ids = std::collections::BTreeSet::new();
        for case in crate::suites::CASES.iter().chain(CASES) {
            assert!(ids.insert(case.id()), "duplicate scenario");
        }
        let inventory: Value = serde_json::from_str(include_str!("../coverage.json")).unwrap();
        let mut mapped = std::collections::BTreeSet::new();
        for behavior in inventory["behaviors"].as_array().unwrap() {
            assert!(["asserted", "partial", "unverified", "excluded"]
                .contains(&behavior["coverage"].as_str().unwrap()));
            for id in behavior["cases"].as_array().unwrap() {
                let id = id.as_str().unwrap();
                assert!(ids.contains(id), "Unknown inventory case {id}");
                mapped.insert(id.to_owned());
            }
        }
        assert_eq!(
            ids, mapped,
            "Every executable scenario needs an inventory entry"
        );
    }

    #[tokio::test]
    async fn scripted_mock_and_transport_faults_are_observable() {
        let mock = Mock::start(false).await.unwrap();
        let client = reqwest::Client::builder()
            .no_proxy()
            .timeout(Duration::from_secs(2))
            .build()
            .unwrap();
        let get_ip = || client.get(format!("{}/ip", mock.http)).send();

        // A scripted response is used once, then the default returns.
        mock.respond("/ip", 503, "unavailable");
        let response = get_ip().await.unwrap();
        assert_eq!(response.status(), 503);
        assert_eq!(response.text().await.unwrap(), "unavailable");
        assert_eq!(get_ip().await.unwrap().text().await.unwrap(), "127.0.0.1");

        // A transport fault drops the connection and is logged.
        mock.fault("/ip", Fault::Disconnect);
        assert!(get_ip().await.is_err());
        assert_eq!(mock.shared.fault_log.lock().unwrap().len(), 1);
    }
}
