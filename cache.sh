  pid=$1
  symbol='solana_program_runtime::loaded_programs::ProgramCache<solana_runtime::bank_forks::BankForks>::prune<solana_runtime::bank_forks::BankForks>'

  sudo gdb -q -batch /proc/$pid/exe \
    -ex 'set pagination off' \
    -ex 'set print thread-events off' \
    -ex 'set confirm off' \
    -ex 'source scripts/gdb-program-cache.py' \
    -ex "attach $pid" \
    -ex "break '$symbol'" \
    -ex continue \
    -ex dump-program-cache \
    -ex detach
