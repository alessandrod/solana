//! Prepare independent transaction contexts before timing message execution.

use {
    super::{context::TxnContext, effects::TxnEffects},
    crate::{
        account_loader::construct_instructions_account,
        conformance::{
            callback::DefaultCallback,
            programs::{fill_program_cache_from_accounts, new_program_cache_with_builtins},
            setup::{compute_budget, program_runtime_environments, sysvar_cache_from_accounts},
            transaction_meta::TransactionConfiguration,
        },
    },
    solana_account::{Account, AccountSharedData},
    solana_fee_structure::FeeDetails,
    solana_instructions_sysvar::check_id,
    solana_message::SanitizedMessage,
    solana_program_runtime::{
        execution_budget::{SVMTransactionExecutionBudget, SVMTransactionExecutionCost},
        invoke_context::{EnvironmentConfig, InvokeContext},
        program_cache::{env::ProgramRuntimeEnvironments, tx_batch::ProgramCacheForTxBatch},
        sysvar_cache::SysvarCache,
    },
    solana_pubkey::Pubkey,
    solana_svm_feature_set::SVMFeatureSet,
    solana_svm_log_collector::LogCollector,
    solana_svm_timings::ExecuteTimings,
    solana_svm_transaction::svm_message::SVMStaticMessage,
    solana_transaction_context::{
        DropOnBailOut,
        transaction::{ComputeMeter, TransactionContext},
    },
    solana_transaction_error::{TransactionError, TransactionResult},
    std::{cell::RefCell, rc::Rc},
};

pub struct TransactionBench<'a> {
    input: &'a TxnContext,
    accounts: Vec<(Pubkey, AccountSharedData)>,
    features: SVMFeatureSet,
    environments: ProgramRuntimeEnvironments,
    sysvars: SysvarCache,
    budget: SVMTransactionExecutionBudget,
    cost: SVMTransactionExecutionCost,
}

impl<'a> TransactionBench<'a> {
    pub fn new(input: &'a TxnContext) -> TransactionResult<Self> {
        let config = TransactionConfiguration::try_from((&input.message, &input.feature_set))?;
        let features = input.feature_set.runtime_features();
        let compute_budget = compute_budget(&features);
        let budget = SVMTransactionExecutionBudget {
            compute_unit_limit: u64::from(config.compute_unit_limit).min(input.cu_avail),
            heap_size: config.updated_heap_bytes,
            ..SVMTransactionExecutionBudget::new_with_defaults(
                features.raise_cpi_nesting_limit_to_8,
            )
        };
        let accounts = input
            .message
            .account_keys()
            .iter()
            .map(|key| {
                let account = if check_id(key) {
                    construct_instructions_account(&input.message)?
                } else {
                    let account = &input
                        .accounts
                        .iter()
                        .find(|(address, _)| address == key)
                        .expect("transaction account must be provided")
                        .1;
                    AccountSharedData::from(account.clone())
                };
                Ok((*key, account))
            })
            .collect::<TransactionResult<Vec<_>>>()?;
        Ok(Self {
            input,
            accounts,
            environments: program_runtime_environments(&features, &compute_budget),
            sysvars: sysvar_cache_from_accounts(&input.accounts),
            features,
            budget,
            cost: compute_budget.to_cost(),
        })
    }

    pub fn prepare(&self, record_logs: bool) -> PreparedTransaction<'_> {
        let rent = self.sysvars.get_rent().expect("captured rent sysvar");
        let context = TransactionContext::new_with_feature_flags(
            self.accounts.clone(),
            (*rent).clone(),
            self.budget.max_instruction_stack_depth,
            self.budget.max_instruction_trace_length,
            self.input.message.num_instructions(),
            ComputeMeter::new(self.budget.compute_unit_limit),
            DropOnBailOut::Disabled,
        );
        PreparedTransaction {
            context,
            benchmark: self,
            logs: record_logs.then(LogCollector::new_ref),
            executed_units: None,
        }
    }

    pub fn load_programs(&self) -> ProgramCacheForTxBatch {
        let slot = self
            .sysvars
            .get_clock()
            .expect("captured clock sysvar")
            .slot;
        let mut programs = new_program_cache_with_builtins(slot);
        fill_program_cache_from_accounts(
            &mut programs,
            self.environments.get_env_for_execution(),
            &self.input.accounts,
            slot,
        );
        programs
    }
}

pub struct PreparedTransaction<'a> {
    context: TransactionContext<'a>,
    benchmark: &'a TransactionBench<'a>,
    logs: Option<Rc<RefCell<LogCollector>>>,
    executed_units: Option<u64>,
}

impl<'a> PreparedTransaction<'a> {
    /// Includes invocation setup and cleanup, excluding fixture reset and result extraction.
    #[inline(never)]
    pub fn execute(&mut self, programs: &mut ProgramCacheForTxBatch) -> TransactionResult<()> {
        self.execute_with(programs, |context, message, units| {
            context
                .process_message(message, &mut ExecuteTimings::default(), units)
                .map_err(|(index, error)| TransactionError::InstructionError(index, error))
        })
    }

    /// Execute through a harness-owned message runner using the same prepared context.
    pub fn execute_with(
        &mut self,
        programs: &mut ProgramCacheForTxBatch,
        execute: impl FnOnce(
            &mut InvokeContext<'_, 'a>,
            &'a SanitizedMessage,
            &mut u64,
        ) -> TransactionResult<()>,
    ) -> TransactionResult<()> {
        assert!(
            self.executed_units.is_none(),
            "prepare a fresh context for each execution"
        );
        let mut units = 0;
        let benchmark = self.benchmark;
        let (blockhash, fee) = benchmark
            .input
            .nonce_fields
            .as_ref()
            .map(|fields| (fields.blockhash, fields.blockhash_lamports_per_signature))
            .unwrap_or((*benchmark.input.message.recent_blockhash(), 0));
        let environment = EnvironmentConfig::new(
            blockhash,
            fee,
            false,
            &DefaultCallback,
            &benchmark.features,
            &benchmark.environments,
            &benchmark.sysvars,
        );
        let mut context = InvokeContext::new(
            &mut self.context,
            programs,
            environment,
            self.logs.clone(),
            benchmark.budget,
            benchmark.cost,
        );
        execute(&mut context, &benchmark.input.message, &mut units)?;
        self.executed_units = Some(units);
        Ok(())
    }

    pub fn finish(self) -> TxnEffects {
        let units = self
            .executed_units
            .expect("transaction executed successfully");
        let return_data = self.context.get_return_data().1.to_vec();
        let accounts = self
            .context
            .deconstruct_without_keys()
            .expect("completed transaction");
        let resulting_accounts = self
            .benchmark
            .input
            .message
            .account_keys()
            .iter()
            .copied()
            .zip(accounts.into_iter().map(Account::from))
            .collect();
        let logs = self
            .logs
            .map(|logs| {
                Rc::try_unwrap(logs)
                    .ok()
                    .expect("invocation released its log collector")
                    .into_inner()
                    .into_messages()
            })
            .unwrap_or_default();
        TxnEffects {
            executed: true,
            status: Ok(()),
            resulting_accounts,
            rollback_accounts: vec![],
            return_data,
            executed_units: units,
            fee_details: FeeDetails::new(0, 0),
            loaded_accounts_data_size: 0,
            logs,
            cu_avail: self
                .benchmark
                .budget
                .compute_unit_limit
                .saturating_sub(units),
        }
    }
}
