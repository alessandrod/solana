use {
    agave_feature_set::FeatureSet,
    clap::Parser,
    serde_json::{Value, json},
    solana_account::Account,
    solana_program_runtime::program_cache::{
        entry::ProgramCacheEntryType, tx_batch::ProgramCacheForTxBatch,
    },
    solana_pubkey::Pubkey,
    solana_sbpf::ebpf::INSN_SIZE,
    solana_svm::conformance::{
        setup::sanitized_message_from_versioned_message,
        txn::{benchmark::TransactionBench, context::TxnContext, effects::TxnEffects},
    },
    solana_transaction::versioned::VersionedTransaction,
    std::{
        error::Error,
        fs,
        num::NonZeroUsize,
        path::{Path, PathBuf},
        process::id,
        time::{Duration, Instant},
    },
};

#[path = "support/perf.rs"]
mod perf;

#[cfg(all(target_os = "linux", target_arch = "x86_64"))]
#[path = "support/jit_perf.rs"]
mod jit_perf;

#[cfg(all(target_os = "linux", target_arch = "x86_64"))]
#[path = "support/jit_replay.rs"]
mod jit_replay;

#[derive(Parser)]
struct Arguments {
    directory: PathBuf,
    #[arg(long)]
    iterations: Option<NonZeroUsize>,
    #[arg(long, default_value = "32")]
    batch_size: NonZeroUsize,
    #[arg(long)]
    record_logs: bool,
    #[arg(long)]
    jit_output: Option<PathBuf>,
    #[cfg(all(target_os = "linux", target_arch = "x86_64"))]
    #[arg(long, requires = "iterations")]
    measure_jit: Option<Pubkey>,
    /// Diagnostic CPU work outside each JIT invocation, used to audit the boundary.
    #[cfg(all(target_os = "linux", target_arch = "x86_64"))]
    #[arg(long, default_value_t = 0)]
    outside_jit_work: u64,
}

fn save_jit_code(
    directory: &Path,
    input: &TxnContext,
    programs: &ProgramCacheForTxBatch,
) -> Result<(), Box<dyn Error>> {
    fs::create_dir_all(directory)?;
    let mut metadata = Vec::new();
    let mut mappings = String::new();
    for (key, _) in &input.accounts {
        let Some(entry) = programs.find(key) else {
            continue;
        };
        let ProgramCacheEntryType::Loaded(executable) = &entry.program else {
            continue;
        };
        let compiled = executable
            .get_compiled_program()
            .expect("program JIT compiled");
        let code = compiled.text_section();
        fs::write(directory.join(format!("{key}.bin")), code)?;
        let offsets = compiled
            .pc_section()
            .iter()
            .flat_map(|offset| offset.to_le_bytes())
            .collect::<Vec<_>>();
        fs::write(directory.join(format!("{key}.pc.bin")), offsets)?;
        let (guest_address, guest_code) = executable.get_text_bytes();
        fs::write(directory.join(format!("{key}.sbpf.bin")), guest_code)?;
        mappings.push_str(&format!(
            "{:x} {:x} sbpf::{key}\n",
            code.as_ptr().addr(),
            code.len()
        ));
        metadata.push(json!({
            "program": key.to_string(),
            "jit_address": code.as_ptr().addr(),
            "jit_bytes": code.len(),
            "guest_address": guest_address,
            "guest_instruction_slots": guest_code.len() / INSN_SIZE,
            "sbpf_version": format!("{:?}", executable.get_sbpf_version()),
        }));
    }
    fs::write(
        directory.join("programs.json"),
        serde_json::to_vec_pretty(&metadata)?,
    )?;
    fs::write(format!("/tmp/perf-{}.map", id()), mappings)?;
    Ok(())
}

fn load_transaction(directory: &Path, fixture: &Value) -> Result<TxnContext, Box<dyn Error>> {
    let mut transaction: VersionedTransaction =
        wincode::deserialize(&fs::read(directory.join("transaction.bin"))?)?;
    transaction.verify_and_hash_message()?;
    assert_eq!(
        transaction.signatures[0].to_string(),
        fixture["signature"]
            .as_str()
            .expect("transaction signature")
    );
    if let Some(blockhash) = fixture["replacement_blockhash"].as_str() {
        transaction.message.set_recent_blockhash(blockhash.parse()?);
    }
    let accounts = fixture["accounts"]
        .as_array()
        .expect("fixture accounts")
        .iter()
        .map(|value| {
            let key = value["address"]
                .as_str()
                .expect("account address")
                .parse()?;
            let account = Account {
                lamports: value["lamports"].as_u64().expect("account balance"),
                data: fs::read(directory.join(value["data_file"].as_str().expect("data file")))?,
                owner: value["owner"].as_str().expect("account owner").parse()?,
                executable: value["executable"].as_bool().expect("executable flag"),
                ..Account::default()
            };
            Ok((key, account))
        })
        .collect::<Result<Vec<(Pubkey, Account)>, Box<dyn Error>>>()?;
    let mut features = FeatureSet::default();
    for feature in fixture["features"].as_array().expect("active features") {
        features.activate(
            &feature["address"]
                .as_str()
                .expect("feature address")
                .parse()?,
            feature["slot"].as_u64().expect("feature activation slot"),
        );
    }
    let message = sanitized_message_from_versioned_message(transaction.message, &accounts);
    let expected_keys = fixture["expected"]["accounts"]
        .as_array()
        .expect("expected accounts")
        .iter()
        .map(|account| account["address"].as_str().expect("expected address"))
        .collect::<Vec<_>>();
    assert_eq!(
        expected_keys,
        message
            .account_keys()
            .iter()
            .map(Pubkey::to_string)
            .collect::<Vec<_>>()
    );
    Ok(TxnContext {
        feature_set: features,
        accounts,
        message,
        nonce_fields: None,
        cu_avail: 1_400_000,
    })
}

fn verify(
    directory: &Path,
    fixture: &Value,
    effects: &TxnEffects,
) -> Result<Vec<String>, Box<dyn Error>> {
    let expected = &fixture["expected"];
    let full_state = fixture["prestate_complete"]
        .as_bool()
        .expect("prestate completeness flag");
    let mut mismatches = Vec::new();
    if effects.status.is_err() {
        mismatches.push(format!("execution failed: {:?}", effects.status));
    }
    if Some(effects.executed_units) != expected["units"].as_u64() {
        mismatches.push(format!(
            "compute units: {} != {}",
            effects.executed_units, expected["units"]
        ));
    }
    let expected_logs: Vec<String> = serde_json::from_value(expected["logs"].clone())?;
    if effects.logs != expected_logs {
        mismatches.push("logs differ".into());
    }
    let expected_return_data: Vec<u8> = serde_json::from_value(expected["return_data"].clone())?;
    if effects.return_data != expected_return_data {
        mismatches.push("return data differs".into());
    }
    for value in expected["accounts"].as_array().expect("expected accounts") {
        let key = value["address"]
            .as_str()
            .expect("expected address")
            .parse()?;
        let account = effects.get_account(&key).expect("expected account exists");
        if Some(account.lamports) != value["lamports"].as_u64() {
            mismatches.push(format!(
                "lamports differ for {key}: {} != {}",
                account.lamports, value["lamports"]
            ));
        }
        let data_file = value["data_file"].as_str();
        assert!(
            !full_state || data_file.is_some(),
            "full post-state required"
        );
        if let Some(file) = data_file {
            if account.data != fs::read(directory.join(file))? {
                mismatches.push(format!("account data differs for {key}"));
            }
            if account.owner.to_string() != value["owner"].as_str().expect("expected owner")
                || Some(account.executable) != value["executable"].as_bool()
            {
                mismatches.push(format!("account metadata differs for {key}"));
            }
        }
        if let Some(amount) = value["token_amount"].as_u64() {
            let actual = u64::from_le_bytes(account.data[64..72].try_into()?);
            if actual != amount {
                mismatches.push(format!(
                    "token amount differs for {key}: {actual} != {amount}"
                ));
            }
        }
    }
    Ok(mismatches)
}

fn main() -> Result<(), Box<dyn Error>> {
    let arguments = Arguments::parse();
    let directory = &arguments.directory;
    let fixture: Value = serde_json::from_slice(&fs::read(directory.join("fixture.json"))?)?;
    let input = load_transaction(directory, &fixture)?;
    let benchmark = TransactionBench::new(&input)?;
    let mut programs = benchmark.load_programs();
    if let Some(directory) = &arguments.jit_output {
        save_jit_code(directory, &input, &programs)?;
    }
    #[cfg(all(target_os = "linux", target_arch = "x86_64"))]
    let mut jit_measurement = if let Some(program) = arguments.measure_jit {
        let entry = programs.find(&program).expect("measured program exists");
        let ProgramCacheEntryType::Loaded(executable) = &entry.program else {
            return Err("measured program is not a loaded sBPF program".into());
        };
        executable
            .get_compiled_program()
            .expect("measured program JIT compiled");
        let mut meter = jit_perf::JitPerf::new()?;
        let overhead = meter.calibrate();
        Some((meter, overhead))
    } else {
        None
    };
    let mut prepared = benchmark.prepare(true);
    prepared.execute(&mut programs)?;
    let effects = prepared.finish();
    let mismatches = verify(directory, &fixture, &effects)?;
    fs::write(directory.join("actual-logs.txt"), effects.logs.join("\n"))?;
    let result = json!({
        "signature": fixture["signature"],
        "slot": fixture["slot"],
        "status": format!("{:?}", effects.status),
        "units": effects.executed_units,
        "expected_units": fixture["expected"]["units"],
        "mismatches": mismatches,
        "matched": mismatches.is_empty(),
        "prestate_complete": fixture["prestate_complete"],
        "reference": fixture["reference"],
    });
    fs::write(
        directory.join("verification.json"),
        serde_json::to_vec_pretty(&result)?,
    )?;
    println!("{result}");
    if !mismatches.is_empty() {
        return Err("replay does not match the reference result".into());
    }
    if let Some(iterations) = arguments.iterations {
        let iterations = iterations.get();
        let batch_size = arguments.batch_size.get();
        assert_eq!(
            fixture["prestate_complete"], true,
            "timing requires a complete captured fixture"
        );
        #[cfg(all(target_os = "linux", target_arch = "x86_64"))]
        let reference_invocations = if let Some((meter, _)) = &mut jit_measurement {
            let mut transaction = benchmark.prepare(true);
            transaction.execute_with(&mut programs, |context, message, units| {
                jit_replay::execute(
                    context,
                    message,
                    units,
                    &arguments.measure_jit.expect("measured program"),
                    meter,
                )
            })?;
            let actual = transaction.finish();
            assert!(
                verify(directory, &fixture, &actual)?.is_empty(),
                "direct invocation replay must match the reference"
            );
            let calls = meter.calls();
            assert!(
                calls != 0,
                "measured program did not run in the reference execution"
            );
            meter.reset();
            Some(calls)
        } else {
            None
        };
        let mut control = perf::PerfControl::from_env();
        let mut elapsed = Duration::ZERO;
        let mut completed = 0;
        while completed < iterations {
            let count = batch_size.min(iterations.saturating_sub(completed));
            let mut batch = (0..count)
                .map(|_| benchmark.prepare(arguments.record_logs))
                .collect::<Vec<_>>();
            if let Some(control) = &mut control {
                control.enable();
            }
            let start = Instant::now();
            for transaction in &mut batch {
                #[cfg(all(target_os = "linux", target_arch = "x86_64"))]
                {
                    let mut value = 0u64;
                    for _ in 0..arguments.outside_jit_work {
                        value = std::hint::black_box(value.wrapping_add(1));
                    }
                    std::hint::black_box(value);
                }
                #[cfg(all(target_os = "linux", target_arch = "x86_64"))]
                if let Some((meter, _)) = &mut jit_measurement {
                    transaction.execute_with(&mut programs, |context, message, units| {
                        jit_replay::execute(
                            context,
                            message,
                            units,
                            &arguments.measure_jit.expect("measured program"),
                            meter,
                        )
                    })?;
                    continue;
                }
                transaction.execute(&mut programs)?;
            }
            elapsed = elapsed.saturating_add(start.elapsed());
            if let Some(control) = &mut control {
                control.disable();
            }
            for transaction in batch {
                let actual = transaction.finish();
                assert_eq!(actual.executed_units, effects.executed_units);
                assert_eq!(actual.resulting_accounts, effects.resulting_accounts);
                if arguments.record_logs {
                    assert_eq!(actual.logs, effects.logs);
                }
                assert_eq!(actual.return_data, effects.return_data);
            }
            completed = completed.saturating_add(count);
        }
        #[cfg(all(target_os = "linux", target_arch = "x86_64"))]
        if let Some((meter, overhead)) = jit_measurement {
            let expected = reference_invocations
                .expect("reference invocation count")
                .checked_mul(completed as u64)
                .expect("measured invocation count");
            assert_eq!(meter.calls(), expected, "measured invocation count");
            println!(
                "SVM_JIT_BENCH {}",
                json!({
                    "program": arguments.measure_jit.expect("measured program").to_string(),
                    "transactions": completed,
                    "measurement": meter.report()?,
                    "probe_overhead": overhead,
                })
            );
        }
        println!(
            "SVM_BENCH {}",
            json!({
                "iterations": completed,
                "batch_size": batch_size,
                "record_logs": arguments.record_logs,
                "elapsed_ns": elapsed.as_nanos(),
                "ns_per_transaction": elapsed.as_secs_f64() * 1e9 / completed as f64,
                "compute_units_per_transaction": effects.executed_units,
            })
        );
    }
    Ok(())
}
