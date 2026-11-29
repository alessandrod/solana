//! Run the captured transaction with counters around its selected JIT invocation.

use {
    super::jit_perf::JitPerf,
    solana_message::SanitizedMessage,
    solana_program_runtime::{
        __private::InstructionError,
        abi::ABI,
        invoke_context::InvokeContext,
        program_cache::entry::ProgramCacheEntryType,
        serialization::{self, SerializationResult},
        stable_log,
        vm::{MEMORY_POOL, set_memory_context},
    },
    solana_pubkey::Pubkey,
    solana_sbpf::{ebpf, elf::Executable, error::ProgramResult, vm::ContextObject},
    solana_svm_log_collector::ic_logger_msg,
    solana_svm_timings::ExecuteTimings,
    solana_svm_transaction::svm_message::SVMStaticMessage,
    solana_transaction_error::{TransactionError, TransactionResult},
    std::{error::Error, mem},
};

pub fn execute<'a, 'ix>(
    context: &mut InvokeContext<'a, 'ix>,
    message: &'ix SanitizedMessage,
    units: &mut u64,
    program: &Pubkey,
    counters: &mut JitPerf,
) -> TransactionResult<()> {
    context
        .prepare_top_level_instructions(message)
        .map_err(|(index, error)| TransactionError::InstructionError(index, error))?;
    for (index, (program_id, instruction)) in
        SVMStaticMessage::program_instructions_iter(message).enumerate()
    {
        let before = context.get_remaining();
        let result = if program_id == program {
            execute_selected(context, counters)
        } else if context.is_precompile(program_id) {
            context.process_precompile(
                program_id,
                instruction.data,
                message
                    .instructions_iter()
                    .map(|instruction| instruction.data),
            )
        } else {
            context.process_instruction(&mut 0, &mut ExecuteTimings::default())
        };
        *units = units.saturating_add(before.saturating_sub(context.get_remaining()));
        result.map_err(|error| TransactionError::InstructionError(index as u8, error))?;
    }
    Ok(())
}

fn execute_selected(
    context: &mut InvokeContext,
    counters: &mut JitPerf,
) -> Result<(), InstructionError> {
    context.push()?;
    let instruction = context
        .transaction_context
        .get_current_instruction_context()?;
    let program_id = *instruction.get_program_key()?;
    let logger = context.get_log_collector();
    context
        .transaction_context
        .set_return_data(program_id, Vec::new())?;
    stable_log::program_invoke(&logger, &program_id, context.get_stack_height());
    let result = invoke(context, counters).map_err(|error| {
        error
            .downcast::<InstructionError>()
            .map(|error| *error)
            .unwrap_or(InstructionError::ProgramFailedToComplete)
    });
    match &result {
        Ok(()) => stable_log::program_success(&logger, &program_id),
        Err(error) => stable_log::program_failure(&logger, &program_id, error),
    }
    result.and(context.pop())
}

fn invoke<'a, 'ix>(
    context: &mut InvokeContext<'a, 'ix>,
    counters: &mut JitPerf,
) -> Result<(), Box<dyn Error>> {
    let instruction = context
        .transaction_context
        .get_current_instruction_context()?;
    let program_id = *instruction.get_program_key()?;
    let entry = context
        .program_cache_for_tx_batch
        .find(&program_id)
        .expect("selected program is cached");
    let ProgramCacheEntryType::Loaded(executable) = &entry.program else {
        return Err("selected program is not a loaded sBPF program".into());
    };
    // SAFETY: the cache erases InvokeContext lifetimes. Reattach the live context's
    // lifetime exactly as the production program-runtime executor does.
    let executable = unsafe {
        mem::transmute::<
            &Executable<InvokeContext<'static, 'static>>,
            &Executable<InvokeContext<'a, 'ix>>,
        >(executable)
    };
    let compiled = executable
        .get_compiled_program()
        .expect("selected program is JIT compiled");
    let abi = context.abi();
    let features = context.get_feature_set();
    let virtual_addresses = features.virtual_address_space_adjustments;
    let direct_mapping = features.account_data_direct_mapping;
    let direct_pointers = features.direct_account_pointers_in_program_input;
    let pass_metadata = features.pass_input_metadata_in_vm_r3_r5;
    let instruction_data_len = instruction.get_instruction_data().len();
    let account_count = instruction.get_number_of_instruction_accounts();
    let SerializationResult {
        parameter_bytes,
        regions,
        accounts_metadata,
        instruction_data_offset,
        account_pointers_offset,
    } = serialization::serialize_parameters(
        &instruction,
        abi,
        virtual_addresses,
        direct_mapping,
        direct_pointers,
    )?;
    // SAFETY: parameter_bytes and the transaction accounts outlive this mapping.
    unsafe {
        set_memory_context(
            regions,
            accounts_metadata,
            context,
            executable,
            virtual_addresses,
            direct_mapping,
        )?;
    }
    let logger = context.get_log_collector();
    let before = context.get_remaining();
    let trace_start = context.transaction_context.get_instruction_trace_length();
    let heap_len = context.get_compute_budget().heap_size as usize;
    let (mut vm, stack, heap) = unsafe {
        // SAFETY: executable, stack and heap remain allocated until the VM returns.
        solana_program_runtime::create_vm!(vm, executable, context);
        vm?
    };
    vm.registers[1] = ebpf::MM_INPUT_START;
    vm.registers[2] = instruction_data_offset as u64;
    if abi == ABI::V1 && pass_metadata {
        vm.registers[3] = instruction_data_len as u64;
        vm.registers[4] =
            account_pointers_offset.expect("account pointers required by metadata feature") as u64;
        vm.registers[5] = account_count as u64;
    }
    let initial_count = vm.prepare_execution(executable)?;
    let registers = vm.registers;

    let start = counters.start();
    compiled.invoke(executable.get_config(), &mut vm, registers);
    counters.stop(start);

    let (consumed, result) = vm.finish_execution(initial_count);
    drop(vm);
    MEMORY_POOL.with_borrow_mut(|pool| {
        pool.put_stack(stack);
        pool.put_heap(heap, heap_len);
    });
    let nested_calls = (trace_start..context.transaction_context.get_instruction_trace_length())
        .filter(|index| {
            context
                .transaction_context
                .get_instruction_context_at_index_in_trace(*index)
                .and_then(|instruction| instruction.get_program_key().copied())
                .is_ok_and(|key| key == program_id)
        })
        .count();
    counters.add_nested_calls(nested_calls as u64);
    ic_logger_msg!(
        logger,
        "Program {} consumed {} of {} compute units",
        program_id,
        consumed,
        before
    );
    let (_, return_data) = context.transaction_context.get_return_data();
    if !return_data.is_empty() {
        stable_log::program_return(&logger, &program_id, return_data);
    }
    match result {
        ProgramResult::Ok(0) => {}
        ProgramResult::Ok(status) => return Err(Box::new(InstructionError::from(status))),
        ProgramResult::Err(error) => return Err(Box::new(error)),
    }
    serialization::deserialize_parameters(
        &context
            .transaction_context
            .get_current_instruction_context()?,
        abi,
        virtual_addresses,
        direct_mapping,
        parameter_bytes.as_slice(),
        &context
            .memory_contexts
            .memory_context_abi_v1()?
            .accounts_metadata,
    )?;
    Ok(())
}
