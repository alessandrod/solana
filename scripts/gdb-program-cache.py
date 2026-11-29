"""Inspect a live validator's ProgramCache while stopped in ProgramCache::prune.

Example (the validator must have debug information):

    pid=12345
    sudo gdb -q -batch /proc/$pid/exe \
      -ex 'set pagination off' \
      -ex 'set print thread-events off' \
      -ex 'set confirm off' \
      -ex 'source scripts/gdb-program-cache.py' \
      -ex "attach $pid" \
      -ex "break 'solana_program_runtime::loaded_programs::ProgramCache<solana_runtime::bank_forks::BankForks>::prune<solana_runtime::bank_forks::BankForks>'" \
      -ex continue \
      -ex dump-program-cache \
      -ex detach

`dump-program-cache ADDRESS` can also be used when GDB cannot resolve the
`self` argument automatically. On x86_64, stopping at the function entry also
allows the command to fall back to $rdi.

This is a read-only diagnostic. It knows the x86_64 layout used by the V1
ProgramCache index and validates that layout before traversing the table.
"""

import gdb
import itertools
import re
import struct
from collections import Counter


ALPHABET = "123456789ABCDEFGHJKLMNPQRSTUVWXYZabcdefghijkmnopqrstuvwxyz"
MAX_REASONABLE_ENTRIES = 10_000_000


def base58(data):
    leading_zeroes = len(data) - len(data.lstrip(b"\x00"))
    number = int.from_bytes(data, "big")
    encoded = ""
    while number:
        number, remainder = divmod(number, 58)
        encoded = ALPHABET[remainder] + encoded
    return "1" * leading_zeroes + encoded


def field_offsets(type_):
    result = {}
    for field in type_.fields():
        if field.name is not None and field.bitpos is not None:
            result[field.name] = field.bitpos // 8
    return result


class DumpProgramCache(gdb.Command):
    """Dump ProgramCache shape and entry types. Usage: dump-program-cache [ADDRESS]"""

    def __init__(self):
        super().__init__("dump-program-cache", gdb.COMMAND_DATA)

    def invoke(self, argument, from_tty):
        del from_tty
        inferior = gdb.selected_inferior()

        def read(address, size):
            return bytes(inferior.read_memory(address, size))

        def u64(address):
            return struct.unpack("<Q", read(address, 8))[0]

        def resolve_self_address():
            if argument.strip():
                return int(gdb.parse_and_eval(argument.strip()))
            for expression in ("self", "$rdi"):
                try:
                    return int(gdb.parse_and_eval(expression))
                except gdb.error:
                    pass
            raise gdb.GdbError(
                "could not resolve ProgramCache self; pass its address explicitly"
            )

        self_address = resolve_self_address()

        # hashbrown::RawTable layout for the V1 entries HashMap:
        # ctrl, bucket_mask, growth_left, items.
        ctrl = u64(self_address)
        bucket_mask = u64(self_address + 8)
        growth_left = u64(self_address + 16)
        items = u64(self_address + 24)
        bucket_count = bucket_mask + 1
        if (
            bucket_count == 0
            or bucket_count > (1 << 30)
            or bucket_count & bucket_mask
            or items > bucket_count
        ):
            raise gdb.GdbError(
                "unexpected ProgramCache/RawTable layout: "
                f"self=0x{self_address:x} ctrl=0x{ctrl:x} "
                f"mask={bucket_mask} growth_left={growth_left} items={items}"
            )

        # Bucket value is (Pubkey, Vec<Arc<ProgramCacheEntry>>): 32 + 24 bytes.
        # hashbrown stores bucket i immediately before ctrl, in reverse order.
        raw_buckets = []
        for index in range(bucket_count):
            control = read(ctrl + index, 1)[0]
            if control & 0x80:
                continue
            bucket = ctrl - (index + 1) * 56
            raw_buckets.append(
                (index, bucket, read(bucket, 32), tuple(u64(bucket + x) for x in (32, 40, 48)))
            )

        if len(raw_buckets) != items:
            raise gdb.GdbError(
                f"RawTable says it has {items} items, but found {len(raw_buckets)} buckets"
            )

        # Vec's three machine words are not a stable public layout. Infer which
        # are capacity, pointer, and length, then validate against every bucket.
        vec_layouts = []
        for capacity_word, pointer_word, length_word in itertools.permutations(range(3)):
            valid = True
            for _, _, _, words in raw_buckets:
                capacity = words[capacity_word]
                pointer = words[pointer_word]
                length = words[length_word]
                if (
                    length > capacity
                    or length > MAX_REASONABLE_ENTRIES
                    or capacity > MAX_REASONABLE_ENTRIES
                    or (length and (pointer < 4096 or pointer % 8))
                ):
                    valid = False
                    break
            if valid:
                vec_layouts.append((capacity_word, pointer_word, length_word))

        # This is the layout produced by the toolchain used for the validator
        # this diagnostic was written against. Prefer it if equal cap/len values
        # make inference ambiguous.
        known_layout = (0, 1, 2)
        if known_layout in vec_layouts:
            capacity_word, pointer_word, length_word = known_layout
        elif len(vec_layouts) == 1:
            capacity_word, pointer_word, length_word = vec_layouts[0]
        else:
            raise gdb.GdbError(f"could not infer Vec layout; candidates={vec_layouts}")

        buckets = []
        for index, _, pubkey_bytes, words in raw_buckets:
            buckets.append(
                {
                    "index": index,
                    "pubkey": base58(pubkey_bytes),
                    "capacity": words[capacity_word],
                    "pointer": words[pointer_word],
                    "length": words[length_word],
                }
            )

        entry_type = gdb.lookup_type(
            "solana_program_runtime::program_cache_entry::ProgramCacheEntry"
        )
        program_type = gdb.lookup_type(
            "solana_program_runtime::program_cache_entry::ProgramCacheEntryType"
        )
        owner_type = gdb.lookup_type(
            "solana_program_runtime::program_cache_entry::ProgramCacheEntryOwner"
        )
        offsets = field_offsets(entry_type)
        required_fields = {
            "program",
            "account_owner",
            "deployment_slot",
            "effective_slot",
            "latest_access_slot",
        }
        if not required_fields.issubset(offsets):
            raise gdb.GdbError(
                f"ProgramCacheEntry DWARF is missing fields: {required_fields - offsets.keys()}"
            )

        records = []
        raw_program_examples = {}
        owner_examples = {}
        for bucket in buckets:
            for version_index in range(bucket["length"]):
                arc_inner = u64(bucket["pointer"] + version_index * 8)
                strong = u64(arc_inner)
                weak = u64(arc_inner + 8)
                if not (0 < strong < (1 << 40) and 0 < weak < (1 << 40)):
                    raise gdb.GdbError(
                        "unexpected Arc layout/refcounts: "
                        f"ptr=0x{arc_inner:x} strong={strong} weak={weak}"
                    )

                # ArcInner has two usize refcounts before its data field.
                entry = arc_inner + 16
                program = entry + offsets["program"]
                raw_program_word = u64(program)
                owner = read(entry + offsets["account_owner"], 1)[0]
                raw_program_examples.setdefault(raw_program_word, program)
                owner_examples.setdefault(owner, entry + offsets["account_owner"])
                records.append(
                    {
                        "pubkey": bucket["pubkey"],
                        "raw_program_word": raw_program_word,
                        "owner": owner,
                        "deployment": u64(entry + offsets["deployment_slot"]),
                        "effective": u64(entry + offsets["effective_slot"]),
                        "latest_access": u64(entry + offsets["latest_access_slot"]),
                    }
                )

        def variant_name(address, type_, enum_name):
            value = gdb.Value(address).cast(type_.pointer()).dereference()
            rendered = str(value)
            match = re.search(rf"{re.escape(enum_name)}::([A-Za-z0-9_]+)", rendered)
            if not match:
                raise gdb.GdbError(
                    f"could not decode {enum_name} at 0x{address:x}: {rendered[:200]}"
                )
            return match.group(1)

        # Loaded uses the enum's data-bearing niche and therefore generally has
        # a different first word for every executable. Decode one representative
        # low word, while decoding each of the small set of high-bit tags.
        program_names = {}
        low_words = [word for word in raw_program_examples if not word & (1 << 63)]
        if low_words:
            representative = low_words[0]
            low_name = variant_name(
                raw_program_examples[representative], program_type, "ProgramCacheEntryType"
            )
            if low_name != "Loaded":
                raise gdb.GdbError(
                    f"unexpected low-word ProgramCacheEntryType variant: {low_name}"
                )
            program_names.update((word, "Loaded") for word in low_words)
        for word, address in raw_program_examples.items():
            if word & (1 << 63):
                program_names[word] = variant_name(
                    address, program_type, "ProgramCacheEntryType"
                )

        owner_names = {
            value: variant_name(address, owner_type, "ProgramCacheEntryOwner")
            for value, address in owner_examples.items()
        }

        lengths = sorted(bucket["length"] for bucket in buckets)
        length_counts = Counter(lengths)
        type_counts = Counter()
        owner_counts = Counter()
        type_owner_counts = Counter()
        slot_ranges = {}
        for record in records:
            type_name = program_names[record["raw_program_word"]]
            owner_name = owner_names[record["owner"]]
            type_counts[type_name] += 1
            owner_counts[owner_name] += 1
            type_owner_counts[(type_name, owner_name)] += 1
            deployment = record["deployment"]
            if type_name in slot_ranges:
                old_min, old_max = slot_ranges[type_name]
                slot_ranges[type_name] = (min(old_min, deployment), max(old_max, deployment))
            else:
                slot_ranges[type_name] = (deployment, deployment)

        def percentile(percent):
            if not lengths:
                return 0
            index = min(len(lengths) - 1, int((len(lengths) - 1) * percent))
            return lengths[index]

        total_versions = len(records)
        print(
            "PROGRAM_CACHE "
            f"self=0x{self_address:x} table_buckets={bucket_count} "
            f"program_ids={len(buckets)} total_versions={total_versions} "
            f"mean_versions={total_versions / max(1, len(buckets)):.3f} "
            f"p50={percentile(0.50)} p90={percentile(0.90)} "
            f"p99={percentile(0.99)} max={max(lengths, default=0)} "
            f"growth_left={growth_left}"
        )
        print(
            "SECOND_LEVEL_LENGTHS "
            + " ".join(f"{length}:{count}" for length, count in sorted(length_counts.items()))
        )
        print(
            "ENTRY_TYPES "
            + " ".join(f"{name}:{count}" for name, count in type_counts.most_common())
        )
        print(
            "OWNERS "
            + " ".join(f"{name}:{count}" for name, count in owner_counts.most_common())
        )
        print("TYPE_OWNERS")
        for (type_name, owner_name), count in type_owner_counts.most_common():
            print(f"  type={type_name} owner={owner_name} count={count}")
        print("DEPLOYMENT_SLOT_RANGES")
        for type_name, (minimum, maximum) in sorted(slot_ranges.items()):
            print(f"  type={type_name} min={minimum} max={maximum}")
        print("LARGEST_SECOND_LEVELS")
        for bucket in sorted(buckets, key=lambda item: item["length"], reverse=True)[:20]:
            print(
                f"  len={bucket['length']} cap={bucket['capacity']} "
                f"pubkey={bucket['pubkey']}"
            )


DumpProgramCache()
