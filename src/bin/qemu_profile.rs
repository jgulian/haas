//! Repeatable, untraced hibernate/restore measurements using a prepared image.
#[path = "qemu_profile/qmp.rs"]
mod qmp;
#[path = "qemu_profile/spans.rs"]
mod spans;

use std::{
    collections::BTreeMap,
    os::unix::fs::MetadataExt,
    path::{Path, PathBuf},
    time::{Duration, Instant},
};

use anyhow::{Context, Result, ensure};
use clap::Parser;
use haas::workspace::{Accelerator, CheckpointSlot, Image, Qemu, SshConfig, Vm, VmDirectory};
use serde::Serialize;
use serde_json::{Value, json};
use spans::SpanTimings;
use tokio::{io::AsyncWriteExt, process::Command};
use tracing_subscriber::{EnvFilter, Layer, layer::SubscriberExt, util::SubscriberInitExt};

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
    let output_path = options
        .output
        .to_str()
        .context("UTF-8 output path required")?;

    for (name, program, args) in [
        ("qemu", "qemu-system-x86_64", vec!["--version"]),
        ("qemu_img", "qemu-img", vec!["--version"]),
        ("rust", "rustc", vec!["--version"]),
        ("kernel", "uname", vec!["-a"]),
        ("cpu", "lscpu", vec![]),
        ("revision", "git", vec!["rev-parse", "HEAD"]),
        ("storage", "findmnt", vec!["-T", output_path]),
        ("free_space", "df", vec!["-B1", output_path]),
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

    let image = Image::in_directory(&options.image);
    let hashes = Command::new("sha256sum")
        .args([
            image.disk,
            image.seed,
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
        "retention": "all artifacts retained; the first runtime is renamed to initial-runtime",
        "instrumentation": "host monotonic API and tracing span timings; no syscall tracing",
        "readiness": "SSH true with library retry cadence; service probe runs after SSH readiness",
    }))
}

async fn probe(vm: &Qemu) -> Result<Value> {
    let output = vm.exec(PROBE).await?;
    ensure!(output.success(), "service probe: {}", output.stderr);

    Ok(serde_json::from_str(&output.stdout)?)
}

/// One line of trials.jsonl; fields a failed trial never reached are omitted.
#[derive(Default, Serialize)]
struct TrialRecord {
    index: u32,
    warmup: bool,
    host_io_pressure_before: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    spawn_seconds: Option<f64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    boot_to_ssh_seconds: Option<f64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    migration_parameters: Option<Value>,
    #[serde(skip_serializing_if = "Option::is_none")]
    before: Option<Value>,
    #[serde(skip_serializing_if = "Option::is_none")]
    guest_flush_seconds: Option<f64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    hibernate_seconds: Option<f64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    guest_sync_seconds: Option<f64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    fsfreeze_seconds: Option<f64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    freeze_to_stop_seconds: Option<f64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    migrate_seconds: Option<f64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    copy_disks_seconds: Option<f64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    publish_seconds: Option<f64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    restore_seconds: Option<f64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    unpack_seconds: Option<f64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    load_seconds: Option<f64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    thaw_seconds: Option<f64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    restore_to_first_command_seconds: Option<f64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    restore_to_service_after_ssh_seconds: Option<f64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    after: Option<Value>,
    #[serde(rename = "memory.bin", skip_serializing_if = "Option::is_none")]
    memory: Option<FileSize>,
    #[serde(rename = "disk.qcow2", skip_serializing_if = "Option::is_none")]
    disk: Option<FileSize>,
    success: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    error: Option<String>,
}

#[derive(Serialize)]
struct FileSize {
    logical_bytes: u64,
    allocated_bytes: u64,
}

impl TrialRecord {
    /// Records each measurement as it completes so a failed trial keeps its partial timings.
    async fn run(
        &mut self,
        options: &Options,
        directory: &Path,
        spans: &SpanTimings,
    ) -> Result<()> {
        tokio::fs::create_dir(directory).await?;

        let archive = directory.join("workspace.tar.gz");
        let status = Command::new("tar")
            .arg("-czf")
            .arg(&archive)
            .args(["-T", "/dev/null"])
            .status()
            .await?;
        ensure!(status.success(), "Create empty workspace archive");

        let image = Image::in_directory(&options.image);
        let vm_directory = VmDirectory::new(directory);
        let timer = Instant::now();
        let vm = Qemu::builder(image.disk)
            .memory_mib(2048)
            .cpus(2)
            .seed(image.seed)
            .ssh(SshConfig {
                identity_file: Some(image.identity_file),
                ..Default::default()
            })
            .accelerator(options.accelerator)
            .spawn(&archive, &vm_directory, None)
            .await?;
        self.spawn_seconds = Some(timer.elapsed().as_secs_f64());

        vm.wait_until_ready().await?;
        self.boot_to_ssh_seconds = Some(timer.elapsed().as_secs_f64());
        self.migration_parameters =
            Some(tokio::time::timeout(Duration::from_secs(10), qmp::configure(&vm)).await??);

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
        self.before = Some(before.clone());

        let timer = Instant::now();
        let flushed = vm.exec("sync").await?;
        ensure!(flushed.success(), "guest sync failed");
        self.guest_flush_seconds = Some(timer.elapsed().as_secs_f64());

        let checkpoint = vm_directory.slot(CheckpointSlot::One);
        let timer = Instant::now();
        spans.clear();
        let hibernated = vm.hibernate(CheckpointSlot::One, 1).await;
        self.guest_sync_seconds = spans.seconds("guest_sync");
        self.fsfreeze_seconds = spans.seconds("fsfreeze");
        self.freeze_to_stop_seconds = spans.seconds("stop");
        self.migrate_seconds = spans.seconds("migrate");
        self.copy_disks_seconds = spans.seconds("copy_disks");
        self.publish_seconds = spans.seconds("publish");
        hibernated?;
        vm.kill().await?;
        self.hibernate_seconds = Some(timer.elapsed().as_secs_f64());

        let runtime = vm_directory.runtime();
        tokio::fs::rename(runtime.path(), directory.join("initial-runtime")).await?;

        let timer = Instant::now();
        spans.clear();
        let restored = Qemu::restore(&vm_directory, CheckpointSlot::One).await;
        self.unpack_seconds = spans.seconds("unpack");
        self.load_seconds = spans.seconds("load");
        self.thaw_seconds = spans.seconds("thaw");
        let restored = restored?;
        self.restore_seconds = Some(timer.elapsed().as_secs_f64());

        restored.wait_until_ready().await?;
        self.restore_to_first_command_seconds = Some(timer.elapsed().as_secs_f64());

        let after = probe(&restored).await?;
        self.restore_to_service_after_ssh_seconds = Some(timer.elapsed().as_secs_f64());
        self.after = Some(after.clone());
        ensure!(
            before == after,
            "guest process, memory or file continuity failed"
        );
        restored.kill().await?;

        self.memory = Some(file_size(&checkpoint.memory()).await?);
        self.disk = Some(file_size(&checkpoint.disk()).await?);

        Ok(())
    }
}

async fn file_size(path: &Path) -> Result<FileSize> {
    let metadata = tokio::fs::metadata(path).await?;

    Ok(FileSize {
        logical_bytes: metadata.len(),
        allocated_bytes: metadata.blocks() * 512,
    })
}

type Metric = fn(&TrialRecord) -> Option<f64>;

fn summary(records: &[TrialRecord]) -> Value {
    let measured: Vec<_> = records.iter().filter(|r| !r.warmup).collect();
    let mut metrics = serde_json::Map::new();

    let fields: [(&str, Metric); 13] = [
        ("hibernate_seconds", |r| r.hibernate_seconds),
        ("guest_sync_seconds", |r| r.guest_sync_seconds),
        ("fsfreeze_seconds", |r| r.fsfreeze_seconds),
        ("freeze_to_stop_seconds", |r| r.freeze_to_stop_seconds),
        ("migrate_seconds", |r| r.migrate_seconds),
        ("copy_disks_seconds", |r| r.copy_disks_seconds),
        ("publish_seconds", |r| r.publish_seconds),
        ("restore_seconds", |r| r.restore_seconds),
        ("unpack_seconds", |r| r.unpack_seconds),
        ("load_seconds", |r| r.load_seconds),
        ("thaw_seconds", |r| r.thaw_seconds),
        ("restore_to_first_command_seconds", |r| {
            r.restore_to_first_command_seconds
        }),
        ("restore_to_service_after_ssh_seconds", |r| {
            r.restore_to_service_after_ssh_seconds
        }),
    ];
    for (metric, field) in fields {
        let mut values: Vec<_> = measured
            .iter()
            .filter(|r| r.success)
            .filter_map(|r| field(r))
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
        "failures": measured.iter().filter(|r| !r.success).count(),
        "metrics_seconds": metrics,
    })
}

#[tokio::main]
async fn main() -> Result<()> {
    let spans = SpanTimings::default();
    tracing_subscriber::registry()
        .with(
            tracing_subscriber::fmt::layer()
                .with_writer(std::io::stderr)
                .with_filter(
                    EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("info")),
                ),
        )
        .with(spans.clone())
        .init();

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
        tracing::info!("Trial {index}: starting fresh VM ({})", options.accelerator);
        let mut record = TrialRecord {
            index,
            warmup: index < options.warmups,
            host_io_pressure_before: tokio::fs::read_to_string("/proc/pressure/io")
                .await
                .unwrap_or_default(),
            ..Default::default()
        };

        let result = record
            .run(
                &options,
                &options.output.join(format!("trial-{index}")),
                &spans,
            )
            .await;
        record.success = result.is_ok();
        record.error = result.err().map(|error| format!("{error:#}"));

        let mut line = serde_json::to_vec(&record)?;
        line.push(b'\n');
        output.write_all(&line).await?;
        output.sync_all().await?;
        println!("{}", serde_json::to_string(&record)?);
        records.push(record);

        tokio::fs::write(
            options.output.join("summary.json"),
            serde_json::to_vec_pretty(&summary(&records))?,
        )
        .await?;
        tokio::time::sleep(Duration::from_secs(1)).await;
    }

    ensure!(
        records.iter().all(|r| r.success),
        "profiling trials failed; inspect trials.jsonl"
    );

    Ok(())
}

#[cfg(test)]
#[path = "../../tests/autogen/qemu_profile.rs"]
mod tests;
