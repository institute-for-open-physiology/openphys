#!/usr/bin/env python3
"""Resolve the iHealth product-name -> identify-key table from the SDK's libiHealth.so.

This documents where `BP5S_PRODUCT_KEY` in `src/bp5s/protocol.rs` comes from. The SDK is not
vendored here. To reproduce, outside the repository:

    git clone --depth 1 https://github.com/iHealthDeviceLabs/iHealth-React-Native-SDK.git rnsdk
    llvm-objdump -d --no-show-raw-insn --start-address=0x21b0 --stop-address=0x25dc \
        rnsdk/android/libs/x86_64/libiHealth.so > getkey_x64.txt
    python3 scripts/ihealth_resolve_keys.py rnsdk/android/libs/x86_64/libiHealth.so getkey_x64.txt

Addresses are for SDK 2.9.4.4 (`Java_com_ihealth_communication_ins_GenerateKap_getKey`): the
function is a chain of `strcmp(product, "<name>")` branches, each loading a 16-byte key.
"""

import argparse
import re
import struct


def sections(blob):
    shoff = struct.unpack_from("<Q", blob, 0x28)[0]
    shentsize, shnum, _ = struct.unpack_from("<HHH", blob, 0x3A)
    out = []
    for index in range(shnum):
        _name, _type, _flags, addr, offset, size = struct.unpack_from(
            "<IIQQQQ", blob, shoff + index * shentsize
        )
        out.append((addr, offset, size))
    return out


def resolve(so_bytes, disassembly_lines):
    secs = sections(so_bytes)

    def to_offset(vaddr):
        for addr, offset, size in secs:
            if addr and addr <= vaddr < addr + size:
                return vaddr - addr + offset
        raise ValueError(hex(vaddr))

    def cstr(vaddr):
        offset = to_offset(vaddr)
        return so_bytes[offset : so_bytes.index(b"\0", offset)].decode()

    compared = None
    branches = []
    key_loads = {}
    for index, line in enumerate(disassembly_lines):
        match = re.search(r"leaq\s+0x[0-9a-f]+\(%rip\), %rsi\s+# 0x([0-9a-f]+)", line)
        if match:
            compared = int(match.group(1), 16)
        match = re.search(r"je\s+0x([0-9a-f]+)", line)
        if match and compared:
            branches.append((cstr(compared), int(match.group(1), 16)))
            compared = None
        match = re.match(r"\s+([0-9a-f]+):\s+movq\s+\(%rbx\), %rax", line)
        if match and index + 1 < len(disassembly_lines):
            target = re.search(r"# 0x([0-9a-f]+)", disassembly_lines[index + 1])
            if target:
                key_loads[int(match.group(1), 16)] = int(target.group(1), 16)
    table = []
    for name, branch in branches:
        key_addr = key_loads.get(branch)
        key = so_bytes[to_offset(key_addr) : to_offset(key_addr) + 16] if key_addr else None
        table.append((name, key))
    return table


def main():
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("libihealth_so")
    parser.add_argument("getkey_disassembly")
    args = parser.parse_args()
    with open(args.libihealth_so, "rb") as handle:
        so_bytes = handle.read()
    with open(args.getkey_disassembly, encoding="utf-8") as handle:
        lines = handle.read().splitlines()
    for name, key in resolve(so_bytes, lines):
        print(f"{name:20s} {key.hex() if key else '?'}")


if __name__ == "__main__":
    main()
