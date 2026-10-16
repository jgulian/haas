//! Repeatable, untraced persist/hibernate/restore/recover measurements on a built-in image.
#[path = "qemu_profile/qmp.rs"]
mod qmp;
#[path = "qemu_profile/spans.rs"]
mod spans;
#[cfg(test)]
#[path = "qemu_profile/tests.rs"]
mod tests;

use std::{
    collections::BTreeMap,
    num::{NonZeroU16, NonZeroU32},
    os::unix::fs::MetadataExt,
    path::{Path, PathBuf},
    time::{Duration, Instant},
};

use anyhow::{Context, Result, ensure};
use clap::Parser;
use haas::{
    capabilities::{CapabilityHandles, CapabilityProvider, NetworkManager},
    vm::{
        Resources,
        qemu::{Accelerator, Base, Image, Images, Manifest, Qemu, Recipe},
    },
};
use serde::Serialize;
use serde_json::{Value, json};
use spans::SpanTimings;
use tokio::{io::AsyncWriteExt, process::Command};
use tracing_subscriber::{EnvFilter, Layer, layer::SubscriberExt, util::SubscriberInitExt};

const WORKLOAD: &str = include_str!("qemu_profile/guest.py");

const PROBE: &str = "python3 -c 'import urllib.request; print(urllib.request.urlopen(\"http://127.0.0.1:18767\", timeout=5).read().decode())'";

const READY: Duration = Duration::from_secs(240);

/// The profiled VM's size, fixed so runs stay comparable when the workspace default changes.
const RESOURCES: Resources = Resources {
    cpus: NonZeroU16::new(2).unwrap(),
    memory_mib: NonZeroU32::new(2048).unwrap(),
};

#[derive(Parser)]
#[command(
    name = "qemu-profile",
    version,
    about = "Profile QEMU persist/hibernate/restore/recover with a fixed continuity workload"
)]
struct Options {
    /// The image root, as the workspace service's `--workspace-image-root`; the image is built
    /// there first if it lacks it.
    #[arg(value_name = "IMAGE_ROOT")]
    image_root: PathBuf,

    /// The built-in image the VMs boot.
    #[arg(long, value_enum, default_value_t = Base::default())]
    image: Base,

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

    /// Persists per trial before the hibernation; each adds one overlay to both disk chains.
    #[arg(long, default_value_t = 3)]
    persists: u64,

    /// Migration bandwidth cap in bytes per second; QEMU's default is 128 MiB/s.
    #[arg(long, default_value_t = 134217728)]
    max_bandwidth: u64,
}

async fn manifest(options: &Options, image: &Image) -> Result<Value> {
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

    let hashes = Command::new("sha256sum")
        .args([
            image.disk.clone(),
            image.seed.clone(),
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
        "schema_version": 2,
        "profile": "fresh-boot-persist-hibernate-recover-v2",
        "environment": environment,
        "hashes": String::from_utf8_lossy(&hashes.stdout),
        "image": Recipe::from(options.image).id(),
        "accelerator": options.accelerator,
        "migration_max_bandwidth_bytes_per_second": options.max_bandwidth,
        "persists": options.persists,
        "memory_mib": RESOURCES.memory_mib,
        "cpus": RESOURCES.cpus,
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
    let output = vm.guest().exec(PROBE).await?;
    ensure!(output.success(), "service probe: {}", output.stderr);

    Ok(serde_json::from_str(&output.stdout)?)
}

/// One persist; the pause spans stop, snapshot, migrate and cont.
#[derive(Default, Serialize)]
struct PersistRecord {
    seconds: f64,
    #[serde(skip_serializing_if = "Option::is_none")]
    overlays_seconds: Option<f64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pause_seconds: Option<f64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    stop_seconds: Option<f64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    snapshot_seconds: Option<f64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    migrate_seconds: Option<f64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    cont_seconds: Option<f64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    publish_seconds: Option<f64>,
    memory_bytes: u64,
    frozen_disk_allocated_bytes: u64,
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
    #[serde(skip_serializing_if = "Vec::is_empty")]
    persists: Vec<PersistRecord>,
    #[serde(skip_serializing_if = "Option::is_none")]
    chain_length_after_persists: Option<usize>,
    #[serde(skip_serializing_if = "Option::is_none")]
    disks_after_persists: Option<FileSize>,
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
    flatten_seconds: Option<f64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    publish_seconds: Option<f64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    hibernated_slot: Option<FileSize>,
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
    #[serde(skip_serializing_if = "Option::is_none")]
    recover_seconds: Option<f64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    recover_to_first_command_seconds: Option<f64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    recovered: Option<Value>,
    #[serde(rename = "memory.bin", skip_serializing_if = "Option::is_none")]
    memory: Option<FileSize>,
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
        image: &Image,
        capability_provider: &CapabilityProvider,
        directory: &Path,
        spans: &SpanTimings,
    ) -> Result<()> {
        tokio::fs::create_dir(directory).await?;

        let timer = Instant::now();
        let mut vm = Qemu::builder(&image.disk)
            .resources(RESOURCES)
            .seed(&image.seed)
            .identity(&image.identity_file)
            .accelerator(options.accelerator)
            .spawn(
                None,
                directory,
                1,
                capability_provider,
                &CapabilityHandles::default(),
            )
            .await?;
        self.spawn_seconds = Some(timer.elapsed().as_secs_f64());

        vm.wait_until_ready(capability_provider).await?;
        self.boot_to_ssh_seconds = Some(timer.elapsed().as_secs_f64());
        self.migration_parameters = Some(configure(&vm, options).await?);

        let output = vm
            .guest()
            .exec_with_input("cat > /tmp/haas-profile.py", WORKLOAD.as_bytes(), None)
            .await?;
        ensure!(output.success(), "upload workload: {}", output.stderr);

        let output = vm
            .guest()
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

        let mut generation = 0;
        let mut last = None;
        for _ in 0..options.persists {
            let output = vm.guest().exec(CHURN).await?;
            ensure!(
                output.success(),
                "write between persists: {}",
                output.stderr
            );
            generation += 1;
            let (record, manifest) =
                persist(&mut vm, capability_provider, directory, generation, spans).await?;
            self.persists.push(record);
            last = Some(manifest);
        }
        if let Some(manifest) = &last {
            let chains = chains(manifest)?;
            self.chain_length_after_persists = Some(chains["os"].as_array().map_or(0, Vec::len));
        }
        self.disks_after_persists = Some(directory_size(&directory.join("disks")).await?);

        let timer = Instant::now();
        let flushed = vm.guest().exec("sync").await?;
        ensure!(flushed.success(), "guest sync failed");
        self.guest_flush_seconds = Some(timer.elapsed().as_secs_f64());

        generation += 1;
        let timer = Instant::now();
        spans.clear();
        let hibernated = vm
            .hibernate(&save_name(generation), capability_provider)
            .await;
        self.guest_sync_seconds = spans.seconds("guest_sync");
        self.fsfreeze_seconds = spans.seconds("fsfreeze");
        self.freeze_to_stop_seconds = spans.seconds("stop");
        self.migrate_seconds = spans.seconds("migrate");
        self.flatten_seconds = spans.seconds("flatten");
        self.publish_seconds = spans.seconds("publish");
        let (hibernated, stopped) = hibernated?;
        stopped.kill().await?;
        self.hibernate_seconds = Some(timer.elapsed().as_secs_f64());
        self.hibernated_slot = Some(save_size(directory, &hibernated).await?);
        self.memory = Some(file_size(&directory.join(hibernated.memory())).await?);

        let runtime = directory.join("runtime");
        tokio::fs::rename(&runtime, directory.join("initial-runtime")).await?;

        let timer = Instant::now();
        spans.clear();
        let restored = Qemu::restore(
            hibernated,
            directory,
            2,
            capability_provider,
            &CapabilityHandles::default(),
        )
        .await;
        self.unpack_seconds = spans.seconds("unpack");
        self.load_seconds = spans.seconds("load");
        self.thaw_seconds = spans.seconds("thaw");
        let mut restored = restored?;
        self.restore_seconds = Some(timer.elapsed().as_secs_f64());

        restored.wait_until_ready(capability_provider).await?;
        self.restore_to_first_command_seconds = Some(timer.elapsed().as_secs_f64());

        let after = probe(&restored).await?;
        self.restore_to_service_after_ssh_seconds = Some(timer.elapsed().as_secs_f64());
        self.after = Some(after.clone());
        ensure!(
            before == after,
            "guest process, memory or file continuity failed"
        );

        configure(&restored, options).await?;
        generation += 1;
        let (_, persisted) = persist(
            &mut restored,
            capability_provider,
            directory,
            generation,
            spans,
        )
        .await?;
        restored.kill().await?;
        tokio::fs::rename(&runtime, directory.join("restored-runtime")).await?;

        let timer = Instant::now();
        let mut recovered = Qemu::restore(
            persisted,
            directory,
            3,
            capability_provider,
            &CapabilityHandles::default(),
        )
        .await?;
        self.recover_seconds = Some(timer.elapsed().as_secs_f64());
        recovered.wait_until_ready(capability_provider).await?;
        self.recover_to_first_command_seconds = Some(timer.elapsed().as_secs_f64());
        let state = probe(&recovered).await?;
        self.recovered = Some(state.clone());
        ensure!(before == state, "recovered continuity failed");
        recovered.kill().await?;

        Ok(())
    }
}

const CHURN: &str = "dd if=/dev/urandom of=/workspace/churn bs=1M count=8 status=none && dd if=/dev/urandom of=/home/haas/churn bs=1M count=8 status=none";

/// Where one save's own files go, relative to the VM directory.
fn save_name(generation: u64) -> String {
    format!("saves/{generation}")
}

async fn persist(
    vm: &mut Qemu,
    capability_provider: &CapabilityProvider,
    directory: &Path,
    generation: u64,
    spans: &SpanTimings,
) -> Result<(PersistRecord, Manifest)> {
    spans.clear();
    let timer = Instant::now();
    let manifest = vm
        .persist(&save_name(generation), capability_provider)
        .await?;
    let seconds = timer.elapsed().as_secs_f64();

    let chains = chains(&manifest)?;
    let mut frozen_disk_allocated_bytes = 0;
    for disk in ["os", "workspace"] {
        let top = chains[disk]
            .as_array()
            .and_then(|chain| chain.last())
            .and_then(Value::as_str)
            .context("manifest disk chain")?;
        frozen_disk_allocated_bytes += file_size(&directory.join("disks").join(top))
            .await?
            .allocated_bytes;
    }

    let record = PersistRecord {
        seconds,
        overlays_seconds: spans.seconds("overlays"),
        pause_seconds: spans.seconds("pause"),
        stop_seconds: spans.seconds("stop"),
        snapshot_seconds: spans.seconds("snapshot"),
        migrate_seconds: spans.seconds("migrate"),
        cont_seconds: spans.seconds("cont"),
        publish_seconds: spans.seconds("publish"),
        memory_bytes: file_size(&directory.join(manifest.memory()))
            .await?
            .allocated_bytes,
        frozen_disk_allocated_bytes,
    };

    Ok((record, manifest))
}

async fn configure(vm: &Qemu, options: &Options) -> Result<Value> {
    tokio::time::timeout(
        Duration::from_secs(10),
        qmp::configure(vm, options.max_bandwidth),
    )
    .await?
}

fn chains(manifest: &Manifest) -> Result<Value> {
    Ok(serde_json::to_value(manifest)?["disks"].clone())
}

/// The save's memory and the disk files its manifest references, as earlier runs measured.
async fn save_size(directory: &Path, manifest: &Manifest) -> Result<FileSize> {
    let mut total = file_size(&directory.join(manifest.memory())).await?;
    for file in manifest.files().filter(|file| file.starts_with("disks/")) {
        let size = file_size(&directory.join(file)).await?;
        total.logical_bytes += size.logical_bytes;
        total.allocated_bytes += size.allocated_bytes;
    }

    Ok(total)
}

async fn directory_size(path: &Path) -> Result<FileSize> {
    let mut total = FileSize {
        logical_bytes: 0,
        allocated_bytes: 0,
    };
    let mut entries = tokio::fs::read_dir(path).await?;
    while let Some(entry) = entries.next_entry().await? {
        let size = file_size(&entry.path()).await?;
        total.logical_bytes += size.logical_bytes;
        total.allocated_bytes += size.allocated_bytes;
    }

    Ok(total)
}

async fn file_size(path: &Path) -> Result<FileSize> {
    let metadata = tokio::fs::metadata(path).await?;

    Ok(FileSize {
        logical_bytes: metadata.len(),
        allocated_bytes: metadata.blocks() * 512,
    })
}

type Metric = fn(&TrialRecord) -> Vec<f64>;

fn summary(records: &[TrialRecord]) -> Value {
    let measured: Vec<_> = records.iter().filter(|r| !r.warmup).collect();
    let mut metrics = serde_json::Map::new();

    let fields: [(&str, Metric); 25] = [
        ("persist_seconds", |r| {
            r.persists.iter().map(|p| p.seconds).collect()
        }),
        ("persist_overlays_seconds", |r| {
            r.persists
                .iter()
                .filter_map(|p| p.overlays_seconds)
                .collect()
        }),
        ("persist_pause_seconds", |r| {
            r.persists.iter().filter_map(|p| p.pause_seconds).collect()
        }),
        ("persist_stop_seconds", |r| {
            r.persists.iter().filter_map(|p| p.stop_seconds).collect()
        }),
        ("persist_snapshot_seconds", |r| {
            r.persists
                .iter()
                .filter_map(|p| p.snapshot_seconds)
                .collect()
        }),
        ("persist_migrate_seconds", |r| {
            r.persists
                .iter()
                .filter_map(|p| p.migrate_seconds)
                .collect()
        }),
        ("persist_cont_seconds", |r| {
            r.persists.iter().filter_map(|p| p.cont_seconds).collect()
        }),
        ("persist_publish_seconds", |r| {
            r.persists
                .iter()
                .filter_map(|p| p.publish_seconds)
                .collect()
        }),
        ("persist_memory_bytes", |r| {
            r.persists.iter().map(|p| p.memory_bytes as f64).collect()
        }),
        ("persist_frozen_disk_allocated_bytes", |r| {
            r.persists
                .iter()
                .map(|p| p.frozen_disk_allocated_bytes as f64)
                .collect()
        }),
        ("hibernate_seconds", |r| {
            r.hibernate_seconds.into_iter().collect()
        }),
        ("guest_sync_seconds", |r| {
            r.guest_sync_seconds.into_iter().collect()
        }),
        ("fsfreeze_seconds", |r| {
            r.fsfreeze_seconds.into_iter().collect()
        }),
        ("freeze_to_stop_seconds", |r| {
            r.freeze_to_stop_seconds.into_iter().collect()
        }),
        ("migrate_seconds", |r| {
            r.migrate_seconds.into_iter().collect()
        }),
        ("flatten_seconds", |r| {
            r.flatten_seconds.into_iter().collect()
        }),
        ("publish_seconds", |r| {
            r.publish_seconds.into_iter().collect()
        }),
        ("restore_seconds", |r| {
            r.restore_seconds.into_iter().collect()
        }),
        ("unpack_seconds", |r| r.unpack_seconds.into_iter().collect()),
        ("load_seconds", |r| r.load_seconds.into_iter().collect()),
        ("thaw_seconds", |r| r.thaw_seconds.into_iter().collect()),
        ("restore_to_first_command_seconds", |r| {
            r.restore_to_first_command_seconds.into_iter().collect()
        }),
        ("restore_to_service_after_ssh_seconds", |r| {
            r.restore_to_service_after_ssh_seconds.into_iter().collect()
        }),
        ("recover_seconds", |r| {
            r.recover_seconds.into_iter().collect()
        }),
        ("recover_to_first_command_seconds", |r| {
            r.recover_to_first_command_seconds.into_iter().collect()
        }),
    ];
    for (metric, field) in fields {
        let mut values: Vec<_> = measured
            .iter()
            .filter(|r| r.success)
            .flat_map(|r| field(r))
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
        "schema_version": 2,
        "measured_trials": measured.len(),
        "failures": measured.iter().filter(|r| !r.success).count(),
        "metrics": metrics,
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
    tokio::fs::create_dir(&options.output)
        .await
        .context("run directory must be new under an existing parent")?;
    options.output = tokio::fs::canonicalize(&options.output).await?;

    let capability_provider = CapabilityProvider {
        network: NetworkManager::new()?,
    };
    let image = Images::new(&options.image_root)
        .ensure(
            &Recipe::from(options.image),
            &capability_provider,
            options.accelerator,
        )
        .await?;
    let metadata = manifest(&options, &image).await?;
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
                &image,
                &capability_provider,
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
