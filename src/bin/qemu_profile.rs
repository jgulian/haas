//! Repeatable, untraced hibernate/restore measurements using a prepared image.
#[path = "qemu_profile/qmp.rs"]
mod qmp;

use std::{
    collections::BTreeMap,
    path::{Path, PathBuf},
    time::{Duration, Instant},
};

use anyhow::{Context, Result, ensure};
use clap::Parser;
use haas::workspace::qemu::{Accelerator, Qemu, SshConfig};
use serde_json::{Map, Value, json};
use tokio::{io::AsyncWriteExt, process::Command};

const WORKLOAD: &str = include_str!("qemu_profile/guest.py");

const PROBE: &str = "python3 -c 'import urllib.request; print(urllib.request.urlopen(\"http://127.0.0.1:18767\", timeout=5).read().decode())'";

const READY: Duration = Duration::from_secs(240);

#[derive(Parser)]
#[command(
    name = "qemu-profile",
    version,
    about = "Profile QEMU hibernate/restore with a fixed continuity workload"
)]
struct Options {
    /// Prepared image directory containing disk, seed, metadata and SSH key.
    #[arg(value_name = "IMAGE_DIR")]
    image: PathBuf,

    /// New run directory under an existing parent. All artifacts are retained.
    #[arg(value_name = "NEW_RUN_DIR")]
    output: PathBuf,

    #[arg(long, default_value = "kvm", value_enum)]
    accelerator: Accelerator,

    /// Number of measured trials.
    #[arg(long, default_value_t = 20, value_parser = clap::value_parser!(u32).range(1..))]
    trials: u32,

    /// Untimed-in-summary warm-up trials before measured trials.
    #[arg(long, default_value_t = 2)]
    warmups: u32,
}

async fn manifest(options: &Options) -> Result<Value> {
    let mut environment = BTreeMap::new();

    for (name, program, args) in [
        ("qemu", "qemu-system-x86_64", vec!["--version"]),
        ("qemu_img", "qemu-img", vec!["--version"]),
        ("rust", "rustc", vec!["--version"]),
        ("kernel", "uname", vec!["-a"]),
        ("cpu", "lscpu", vec![]),
        ("revision", "git", vec!["rev-parse", "HEAD"]),
        (
            "storage",
            "findmnt",
            vec![
                "-T",
                options
                    .output
                    .to_str()
                    .context("UTF-8 output path required")?,
            ],
        ),
        (
            "free_space",
            "df",
            vec!["-B1", options.output.to_str().unwrap()],
        ),
    ] {
        let output = Command::new(program).args(args).output().await?;
        ensure!(
            output.status.success(),
            "collect {name}: {}",
            String::from_utf8_lossy(&output.stderr)
        );
        environment.insert(name, String::from_utf8_lossy(&output.stdout).into_owned());
    }

    // Preserve the source delta as well as HEAD; don't record environment secrets or key bytes.
    let diff = Command::new("git")
        .args(["diff", "HEAD", "--", "src", "Cargo.toml", "Cargo.lock"])
        .output()
        .await?;
    ensure!(diff.status.success(), "collect source diff");
    tokio::fs::write(options.output.join("source.diff"), diff.stdout).await?;
    tokio::fs::write(options.output.join("workload.py"), WORKLOAD).await?;

    let hashes = Command::new("sha256sum")
        .args([
            options.image.join("base.qcow2"),
            options.image.join("seed.img"),
            options.image.join("metadata.json"),
            options.output.join("workload.py"),
            options.output.join("source.diff"),
            std::env::current_exe()?,
        ])
        .output()
        .await?;
    ensure!(
        hashes.status.success(),
        "hash inputs: {}",
        String::from_utf8_lossy(&hashes.stderr)
    );

    Ok(json!({
        "schema_version": 1,
        "profile": "fresh-boot-hibernate-v1",
        "environment": environment,
        "hashes": String::from_utf8_lossy(&hashes.stdout),
        "accelerator": options.accelerator,
        "migration_max_bandwidth_bytes_per_second": 134217728,
        "memory_mib": 2048,
        "cpus": 2,
        "machine": "q35",
        "cpu": "qemu64",
        "icount": false,
        "trials": options.trials,
        "warmups": options.warmups,
        "debug_assertions": cfg!(debug_assertions),
        "cache_policy": "uncontrolled host cache; warm-up trials precede measured trials; no cache eviction",
        "durability": "library durable checkpoints; no fsync optimizations",
        "settle_seconds": 1,
        "retention": "all artifacts retained",
        "instrumentation": "host monotonic API timings; no syscall tracing",
        "readiness": "SSH true with library retry cadence; service probe runs after SSH readiness",
    }))
}

async fn probe(vm: &Qemu) -> Result<Value> {
    let output = vm.exec(PROBE).await?;
    ensure!(output.success(), "service probe: {}", output.stderr);

    Ok(serde_json::from_str(&output.stdout)?)
}

async fn trial(options: &Options, directory: &Path, record: &mut Map<String, Value>) -> Result<()> {
    tokio::fs::create_dir(directory).await?;

    let timer = Instant::now();
    let vm = Qemu::builder()
        .memory_mib(2048)
        .cpus(2)
        .disk(options.image.join("base.qcow2"))
        .seed(options.image.join("seed.img"))
        .ssh(SshConfig {
            identity_file: Some(options.image.join("id_ed25519")),
            ..Default::default()
        })
        .accelerator(options.accelerator)
        .spawn(directory.join("initial"), None)
        .await?;
    record.insert("spawn_seconds".into(), json!(timer.elapsed().as_secs_f64()));

    vm.wait_until_ready(READY).await?;
    record.insert(
        "boot_to_ssh_seconds".into(),
        json!(timer.elapsed().as_secs_f64()),
    );
    record.insert(
        "migration_parameters".into(),
        tokio::time::timeout(Duration::from_secs(10), qmp::configure(&vm)).await??,
    );

    let output = vm
        .exec_with_input("cat > /tmp/haas-profile.py", WORKLOAD.as_bytes(), None)
        .await?;
    ensure!(output.success(), "upload workload: {}", output.stderr);

    let output = vm
        .exec("nohup python3 /tmp/haas-profile.py >/tmp/haas-profile.log 2>&1 </dev/null &")
        .await?;
    ensure!(output.success(), "start workload: {}", output.stderr);

    let before = tokio::time::timeout(READY, async {
        loop {
            match probe(&vm).await {
                Ok(value) => return value,
                Err(_) => tokio::time::sleep(Duration::from_secs(1)).await,
            }
        }
    })
    .await
    .context("workload readiness timed out")?;
    record.insert("before".into(), before.clone());

    let timer = Instant::now();
    let flushed = vm.exec("sync").await?;
    ensure!(flushed.success(), "guest sync failed");
    record.insert(
        "guest_flush_seconds".into(),
        json!(timer.elapsed().as_secs_f64()),
    );

    let checkpoint = directory.join("checkpoint");
    let timer = Instant::now();
    vm.hibernate(&checkpoint).await?;
    record.insert(
        "hibernate_seconds".into(),
        json!(timer.elapsed().as_secs_f64()),
    );

    let timer = Instant::now();
    let restored = Qemu::restore(&checkpoint, directory.join("restored"), None).await?;
    record.insert(
        "restore_seconds".into(),
        json!(timer.elapsed().as_secs_f64()),
    );

    restored.wait_until_ready(READY).await?;
    record.insert(
        "restore_to_first_command_seconds".into(),
        json!(timer.elapsed().as_secs_f64()),
    );

    let after = probe(&restored).await?;
    record.insert(
        "restore_to_service_after_ssh_seconds".into(),
        json!(timer.elapsed().as_secs_f64()),
    );
    record.insert("after".into(), after.clone());
    ensure!(
        before == after,
        "guest process, memory or file continuity failed"
    );
    restored.kill().await?;

    use std::os::unix::fs::MetadataExt;
    for name in ["memory.bin", "disk.qcow2"] {
        let metadata = tokio::fs::metadata(checkpoint.join(name)).await?;
        record.insert(
            name.into(),
            json!({
                "logical_bytes": metadata.len(),
                "allocated_bytes": metadata.blocks() * 512,
            }),
        );
    }

    Ok(())
}

fn summary(records: &[Value]) -> Value {
    let measured: Vec<_> = records.iter().filter(|r| r["warmup"] == false).collect();
    let mut metrics = serde_json::Map::new();

    for metric in [
        "hibernate_seconds",
        "restore_seconds",
        "restore_to_first_command_seconds",
        "restore_to_service_after_ssh_seconds",
    ] {
        let mut values: Vec<_> = measured
            .iter()
            .filter(|r| r["success"] == true)
            .filter_map(|r| r[metric].as_f64())
            .collect();
        values.sort_by(f64::total_cmp);

        if !values.is_empty() {
            let n = values.len();
            metrics.insert(
                metric.into(),
                json!({
                    "n": n,
                    "mean": values.iter().sum::<f64>() / n as f64,
                    "median": (values[(n - 1) / 2] + values[n / 2]) / 2.0,
                    "min": values[0],
                    "max": values[n - 1],
                }),
            );
        }
    }

    json!({
        "schema_version": 1,
        "measured_trials": measured.len(),
        "failures": measured.iter().filter(|r| r["success"] != true).count(),
        "metrics_seconds": metrics,
    })
}

#[tokio::main]
async fn main() -> Result<()> {
    let mut options = Options::parse();
    options.image = tokio::fs::canonicalize(&options.image).await?;
    tokio::fs::create_dir(&options.output)
        .await
        .context("run directory must be new under an existing parent")?;
    options.output = tokio::fs::canonicalize(&options.output).await?;

    let metadata = manifest(&options).await?;
    tokio::fs::write(
        options.output.join("manifest.json"),
        serde_json::to_vec_pretty(&metadata)?,
    )
    .await?;

    let mut output = tokio::fs::File::create(options.output.join("trials.jsonl")).await?;
    let mut records = Vec::new();

    for index in 0..options.warmups + options.trials {
        println!("Trial {index}: starting fresh VM ({})", options.accelerator);
        let mut record = Map::from_iter([
            ("index".into(), json!(index)),
            ("warmup".into(), json!(index < options.warmups)),
        ]);
        record.insert(
            "host_io_pressure_before".into(),
            json!(
                tokio::fs::read_to_string("/proc/pressure/io")
                    .await
                    .unwrap_or_default()
            ),
        );

        let result = trial(
            &options,
            &options.output.join(format!("trial-{index}")),
            &mut record,
        )
        .await;
        record.insert("success".into(), json!(result.is_ok()));
        if let Err(error) = result {
            record.insert("error".into(), json!(format!("{error:#}")));
        }

        let mut line = serde_json::to_vec(&record)?;
        line.push(b'\n');
        output.write_all(&line).await?;
        output.sync_all().await?;
        println!("{}", serde_json::to_string(&record)?);
        records.push(Value::Object(record));

        tokio::fs::write(
            options.output.join("summary.json"),
            serde_json::to_vec_pretty(&summary(&records))?,
        )
        .await?;
        tokio::time::sleep(Duration::from_secs(1)).await;
    }

    ensure!(
        records.iter().all(|r| r["success"] == true),
        "profiling trials failed; inspect trials.jsonl"
    );

    Ok(())
}

#[cfg(test)]
#[path = "../../tests/autogen/qemu_profile.rs"]
mod tests;
