#!/usr/bin/env python3
"""Capture a mainnet transaction and a consistent RPC simulation fixture."""

import argparse
import base64
import hashlib
import json
from pathlib import Path
import re
import struct
import urllib.request


PROGRAM = "pAMMBay6oceH9fJKBRHGP5D4bD4sWpmSwMn52FMfXEA"
UPGRADEABLE_LOADER = "BPFLoaderUpgradeab1e11111111111111111111111"
SYSTEM_PROGRAM = "11111111111111111111111111111111"
SYSVARS = [
    "SysvarC1ock11111111111111111111111111111111",
    "SysvarRent111111111111111111111111111111111",
    "SysvarEpochSchedu1e111111111111111111111111",
    "SysvarS1otHashes111111111111111111111111111",
    "SysvarRecentB1ockHashes11111111111111111111",
    "SysvarS1otHistory11111111111111111111111111",
    "SysvarStakeHistory1111111111111111111111111",
    "SysvarLastRestartS1ot1111111111111111111111",
]


def request(method, params, identifier=1):
    return {"jsonrpc": "2.0", "id": identifier, "method": method, "params": params}


def rpc(url, payload):
    query = urllib.request.Request(
        url,
        data=json.dumps(payload).encode(),
        headers={"Content-Type": "application/json"},
    )
    with urllib.request.urlopen(query, timeout=30) as response:
        result = json.load(response)
    responses = result if isinstance(result, list) else [result]
    for response in responses:
        if "error" in response:
            raise RuntimeError(response["error"])
    return result


def encode58(data):
    alphabet = "123456789ABCDEFGHJKLMNPQRSTUVWXYZabcdefghijkmnopqrstuvwxyz"
    value = int.from_bytes(data, "big")
    digits = ""
    while value:
        value, remainder = divmod(value, 58)
        digits = alphabet[remainder] + digits
    return "1" * (len(data) - len(data.lstrip(b"\0"))) + digits


def transaction_accounts(transaction):
    message = transaction["transaction"]["message"]
    loaded = transaction["meta"].get("loadedAddresses", {})
    return message["accountKeys"] + loaded.get("writable", []) + loaded.get("readonly", [])


def capture(args, transaction, wire):
    message_keys = transaction_accounts(transaction)
    message = transaction["transaction"]["message"]
    keys = list(dict.fromkeys(message_keys + SYSVARS + [
        lookup["accountKey"] for lookup in message.get("addressTableLookups", [])
    ]))
    initial = rpc(args.rpc, request("getMultipleAccounts", [keys, {
        "encoding": "base64", "commitment": "finalized",
    }]))["result"]
    for account in initial["value"]:
        if account and account["executable"] and account["owner"] == UPGRADEABLE_LOADER:
            data = base64.b64decode(account["data"][0])
            assert struct.unpack_from("<I", data)[0] == 2
            keys.append(encode58(data[4:36]))
    keys = list(dict.fromkeys(keys))
    assert len(keys) <= 100, "fixture exceeds getMultipleAccounts limit"
    catalog = Path(__file__).resolve().parents[1] / "feature-set/src/lib.rs"
    feature_ids = list(dict.fromkeys(re.findall(
        r'declare_id!\("([1-9A-HJ-NP-Za-km-z]+)"\)', catalog.read_text(),
    )))
    feature_batches = [feature_ids[i:i + 100] for i in range(0, len(feature_ids), 100)]
    queries = [
        request("getMultipleAccounts", [keys, {"encoding": "base64", "commitment": "finalized"}], "state"),
        request("simulateTransaction", [wire["transaction"][0], {
            "encoding": "base64", "commitment": "finalized",
            "replaceRecentBlockhash": True, "sigVerify": False,
            "innerInstructions": True, "innerInstructionsEncoding": "json",
            "accounts": {"encoding": "base64", "addresses": message_keys},
        }], "simulation"),
    ]
    queries.extend(request("getMultipleAccounts", [batch, {
        "encoding": "base64", "commitment": "finalized",
    }], f"features-{i}") for i, batch in enumerate(feature_batches))
    for _ in range(3):
        responses = rpc(args.rpc, queries)
        results = {response["id"]: response["result"] for response in responses}
        slots = {result["context"]["slot"] for result in results.values()}
        if len(slots) == 1:
            break
    else:
        raise RuntimeError("RPC requests selected different finalized banks; capture again")
    simulation = results["simulation"]["value"]
    assert simulation["err"] is None, f"reference simulation failed: {simulation['err']}"
    assert any(
        line.startswith(f"Program {args.program} invoke [") for line in simulation["logs"]
    ), "reference did not invoke the requested program"
    assert len(simulation["accounts"]) == len(message_keys)
    features = []
    slot = results["state"]["context"]["slot"]
    for i, batch in enumerate(feature_batches):
        for key, account in zip(batch, results[f"features-{i}"]["value"]):
            if account and account["owner"] == "Feature111111111111111111111111111111111111":
                data = base64.b64decode(account["data"][0])
                if data[0] == 1:
                    activation = struct.unpack_from("<Q", data, 1)[0]
                    if activation <= slot:
                        features.append({"address": key, "slot": activation})
    return keys, responses, features


def write_accounts(directory, prefix, keys, accounts):
    result = []
    for key, account in zip(keys, accounts):
        account = account or {"lamports": 0, "owner": SYSTEM_PROGRAM, "executable": False}
        data = base64.b64decode(account["data"][0]) if "data" in account else b""
        filename = f"{prefix}-{key}.bin"
        (directory / filename).write_bytes(data)
        result.append({
            "address": key,
            "lamports": account["lamports"],
            "owner": account["owner"], "executable": account["executable"],
            "data_file": filename,
        })
    return result


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("signature")
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--rpc", default="http://127.0.0.1:8899")
    parser.add_argument("--transaction-rpc", default="https://api.mainnet-beta.solana.com")
    parser.add_argument("--program", default=PROGRAM)
    args = parser.parse_args()
    args.output.mkdir(parents=True, exist_ok=False)
    transaction = rpc(args.transaction_rpc, request("getTransaction", [args.signature, {
        "encoding": "json", "commitment": "finalized", "maxSupportedTransactionVersion": 0,
    }]))["result"]
    wire = rpc(args.transaction_rpc, request("getTransaction", [args.signature, {
        "encoding": "base64", "commitment": "finalized", "maxSupportedTransactionVersion": 0,
    }]))["result"]
    assert transaction and wire, "transaction unavailable"
    assert transaction["meta"]["err"] is None, "original transaction failed"
    assert transaction["transaction"]["signatures"][0] == args.signature
    assert any(
        line.startswith(f"Program {args.program} invoke [")
        for line in transaction["meta"]["logMessages"]
    ), "original transaction did not invoke the requested program"
    keys, responses, features = capture(args, transaction, wire)
    results = {response["id"]: response["result"] for response in responses}
    state = results["state"]
    simulation = results["simulation"]["value"]
    message_keys = transaction_accounts(transaction)
    before = write_accounts(args.output, "pre", keys, state["value"])
    before[0]["lamports"] -= simulation["fee"]
    after = write_accounts(args.output, "post", message_keys, simulation["accounts"])
    fixture = {
        "signature": args.signature, "original_slot": transaction["slot"],
        "slot": state["context"]["slot"], "fee": simulation["fee"],
        "reference": "mainnet RPC simulation and account/feature snapshots from the same frozen finalized bank",
        "prestate_complete": True,
        "replacement_blockhash": simulation["replacementBlockhash"]["blockhash"],
        "accounts": before, "features": features,
        "expected": {
            "units": simulation["unitsConsumed"], "logs": simulation["logs"],
            "return_data": list(base64.b64decode(simulation["returnData"]["data"][0])) if simulation["returnData"] else [],
            "accounts": after,
        },
    }
    (args.output / "transaction.bin").write_bytes(base64.b64decode(wire["transaction"][0]))
    for name, value in (("transaction.json", transaction), ("reference.json", responses), ("fixture.json", fixture)):
        (args.output / name).write_text(json.dumps(value, indent=2))
    hashes = {path.name: hashlib.sha256(path.read_bytes()).hexdigest() for path in sorted(args.output.iterdir())}
    (args.output / "sha256.json").write_text(json.dumps(hashes, indent=2))
    print(json.dumps({"directory": str(args.output), "slot": fixture["slot"], "expected_units": simulation["unitsConsumed"], "accounts": len(before)}))


if __name__ == "__main__":
    main()
